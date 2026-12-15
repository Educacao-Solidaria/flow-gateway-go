package workflow

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachepipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachewriter"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/contextinject"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/fallback"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/postprocess"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ragadapter"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tooluse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/uifeedback"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/rag"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

// fakeLLM registra chamadas e o último request; falha para modelos em failModels.
type fakeLLM struct {
	mu         sync.Mutex
	calls      atomic.Int32
	last       *domain.ChatCompletionRequest
	failModels map[string]bool
}

func (f *fakeLLM) record(req *domain.ChatCompletionRequest) error {
	f.calls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.last = req
	if f.failModels[req.Model] {
		return gwerrors.ErrUpstreamTimeout
	}
	return nil
}

func (f *fakeLLM) lastReq() *domain.ChatCompletionRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.last
}

func (f *fakeLLM) CreateChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	if err := f.record(req); err != nil {
		return nil, err
	}
	return &domain.ChatCompletionResponse{ID: "llm", Model: req.Model, Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "resp:" + req.Model}, FinishReason: "stop"}}}, nil
}

func (f *fakeLLM) StreamChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	if err := f.record(req); err != nil {
		return nil, nil, err
	}
	ch, errs := make(chan domain.StreamChunk, 2), make(chan error)
	ch <- domain.StreamChunk{ID: "s", Model: req.Model, DeltaContent: "parte-1 "}
	ch <- domain.StreamChunk{ID: "s", Model: req.Model, DeltaContent: "parte-2", FinishReason: "stop", IsLast: true}
	close(ch)
	close(errs)
	return ch, errs, nil
}

// countingRAG conta buscas para provar que o hit de cache não consulta o RAG.
type countingRAG struct {
	*rag.InMemoryClient
	searches atomic.Int32
}

func (c *countingRAG) HybridSearch(ctx context.Context, q string, k int, a float32) (*rag.SearchResult, error) {
	c.searches.Add(1)
	return c.InMemoryClient.HybridSearch(ctx, q, k, a)
}

func userReq(content string) *domain.ChatCompletionRequest {
	return &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: content}}}
}

func drain(t *testing.T, ch <-chan domain.StreamChunk, errs <-chan error) string {
	var out string
	for c := range ch {
		out += c.DeltaContent
	}
	require.NoError(t, <-errs)
	return out
}

func TestNewValidation(t *testing.T) {
	_, err := New(Options{})
	require.Error(t, err)
	llm := &fakeLLM{}
	_, err = New(Options{LLM: llm, CachePre: []pipeline.PreHook{{Name: "pii", Fn: func(context.Context, *pipeline.CallContext) error { return nil }}}})
	require.Error(t, err, "CachePre sem Cache")
	_, err = New(Options{LLM: llm, Fallback: &fallback.Options{AttemptTimeout: -1}})
	require.Error(t, err)
	_, err = New(Options{LLM: llm, ToolUse: &tooluse.Options{}})
	require.Error(t, err, "tooluse sem executor")
	_, err = New(Options{LLM: llm, Cache: &cachepipeline.Options{}})
	require.Error(t, err, "cache sem Client/Adapter")
}

func TestUnifiedFlowHitVsMissRAGLLM(t *testing.T) {
	ctx := context.Background()
	log, _ := testutil.NewLogger(t)
	memRAG := &countingRAG{InMemoryClient: rag.NewInMemoryClient()}
	_, err := memRAG.IndexDocument(ctx, "matricula", "A matricula abre em fevereiro", "doc://matricula")
	require.NoError(t, err)
	inj, err := contextinject.New(contextinject.Options{})
	require.NoError(t, err)
	ad, err := ragadapter.New(memRAG, ragadapter.Options{NoBreaker: true, Injector: inj, Logger: log})
	require.NoError(t, err)

	memCache := cache.NewInMemoryClient()
	writer := cachewriter.New(memCache, cachewriter.Options{Workers: 1, QueueCapacity: 8}, log)
	wctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- writer.Run(wctx) }()
	t.Cleanup(func() { stop(); assert.NoError(t, <-done) })

	var mu sync.Mutex
	var traces []Trace
	llm := &fakeLLM{}
	w, err := New(Options{
		LLM: llm, RAG: ad, Logger: log,
		Cache:   &cachepipeline.Options{Client: memCache, Writer: writer, DefaultThreshold: 0.9, MaxTemperature: 1},
		OnTrace: func(_ context.Context, tr Trace) { mu.Lock(); traces = append(traces, tr); mu.Unlock() },
	})
	require.NoError(t, err)

	// 1. Miss -> RAG -> contexto injetado -> LLM; prompt original vira chave de cache.
	res, err := w.Run(ctx, userReq("quando abre a matricula"))
	require.NoError(t, err)
	assert.Equal(t, "resp:"+domain.ModelDeepSeekV3, res.Response.Choices[0].Message.Content)
	assert.Equal(t, Trace{Route: RouteRAGLLM, CacheStatus: CacheMiss, RAGHits: 1, Duration: res.Trace.Duration}, res.Trace)
	sent := llm.lastReq()
	require.Greater(t, len(sent.Messages), 1, "contexto RAG deve ser injetado")
	assert.Contains(t, sent.Messages[0].Content, "fevereiro")
	assert.True(t, llm.calls.Load() == 1 && memRAG.searches.Load() == 1)
	for deadline := time.Now().Add(5 * time.Second); writer.Stats().Stored < 1; time.Sleep(time.Millisecond) {
		require.True(t, time.Now().Before(deadline), "cachewriter não gravou")
	}

	// 2. Hit (sync e stream) devolve do cache sem RAG nem LLM.
	res, err = w.Run(ctx, userReq("quando abre a matricula"))
	require.NoError(t, err)
	assert.Equal(t, RouteCacheHit, res.Trace.Route)
	assert.Equal(t, CacheHit, res.Trace.CacheStatus)
	assert.Equal(t, "resp:"+domain.ModelDeepSeekV3, res.Response.Choices[0].Message.Content)
	ch, errs, err := w.StreamChatCompletion(ctx, userReq("quando abre a matricula"))
	require.NoError(t, err)
	assert.Equal(t, "resp:"+domain.ModelDeepSeekV3, drain(t, ch, errs))
	assert.Equal(t, int32(1), llm.calls.Load())
	assert.Equal(t, int32(1), memRAG.searches.Load())

	// 3. Cache-Control: no-cache via middleware -> BYPASS, RAG e LLM executados.
	h := w.HTTPMiddleware()(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		r2, rerr := w.Run(r.Context(), userReq("quando abre a matricula"))
		require.NoError(t, rerr)
		assert.Equal(t, Trace{Route: RouteRAGLLM, CacheStatus: CacheBypass, RAGHits: 1, Duration: r2.Trace.Duration}, r2.Trace)
		rw.WriteHeader(http.StatusNoContent)
	}))
	r := testutil.NewRequest(t, http.MethodPost, "/v1/chat/completions", nil)
	r.Header.Set(cachepipeline.HeaderCacheControl, "no-cache")
	require.Equal(t, http.StatusNoContent, testutil.Serve(h, r).Code)
	assert.Equal(t, int32(2), llm.calls.Load())

	// 4. Stream miss com WithSkipRAG -> rota llm, sem busca; Tee grava a resposta do stream.
	ch, errs, err = w.StreamChatCompletion(WithSkipRAG(ctx), userReq("outra pergunta"))
	require.NoError(t, err)
	assert.Equal(t, "parte-1 parte-2", drain(t, ch, errs))
	assert.Equal(t, int32(2), memRAG.searches.Load())
	assert.Len(t, llm.lastReq().Messages, 1)
	for deadline := time.Now().Add(5 * time.Second); writer.Stats().Stored < 2; time.Sleep(time.Millisecond) {
		require.True(t, time.Now().Before(deadline), "stream não gravado")
	}
	res, err = w.Run(ctx, userReq("outra pergunta"))
	require.NoError(t, err)
	assert.Equal(t, "parte-1 parte-2", res.Response.Choices[0].Message.Content)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, traces, 6)
	routes := []Route{RouteRAGLLM, RouteCacheHit, RouteCacheHit, RouteRAGLLM, RouteLLM, RouteCacheHit}
	for i, tr := range traces {
		assert.Equal(t, routes[i], tr.Route, "trace %d", i)
	}
	assert.True(t, traces[2].Stream && traces[4].Stream && !traces[0].Stream && traces[4].CacheStatus == CacheMiss)
}

func TestWithoutCacheFallbackAndToolUseChain(t *testing.T) {
	ctx := context.Background()
	llm := &fakeLLM{failModels: map[string]bool{"primario": true}}
	var tools atomic.Int32
	w, err := New(Options{
		LLM:      llm,
		Fallback: &fallback.Options{Chains: map[string][]string{"primario": {"reserva"}}},
		ToolUse:  &tooluse.Options{Executor: func(context.Context, domain.ToolCall) (string, error) { tools.Add(1); return "ok", nil }},
	})
	require.NoError(t, err)
	req := userReq("ola")
	req.Model = "primario"
	res, err := w.Run(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, "resp:reserva", res.Response.Choices[0].Message.Content)
	assert.Equal(t, Trace{Route: RouteLLM, CacheStatus: CacheDisabled, Duration: res.Trace.Duration}, res.Trace)
	assert.True(t, llm.calls.Load() == 2 && tools.Load() == 0, "fallback sem tool calls")

	h := w.HTTPMiddleware()(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusAccepted) }))
	assert.Equal(t, http.StatusAccepted, testutil.Serve(h, testutil.NewRequest(t, http.MethodGet, "/", nil)).Code)

	ch, errs, err := w.StreamChatCompletion(ctx, userReq("stream"))
	require.NoError(t, err)
	assert.Equal(t, "parte-1 parte-2", drain(t, ch, errs))

	_, err = w.CreateChatCompletion(ctx, nil)
	require.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	_, _, err = w.StreamChatCompletion(ctx, nil)
	require.Error(t, err)
}

func TestConcurrentRunsKeepIndependentTraces(t *testing.T) {
	llm := &fakeLLM{}
	ad, err := ragadapter.New(rag.NewInMemoryClient(), ragadapter.Options{NoBreaker: true})
	require.NoError(t, err)
	w, err := New(Options{LLM: llm, RAG: ad, Cache: &cachepipeline.Options{Client: cache.NewInMemoryClient(), StoreSyncOnMiss: true}})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			if i%2 == 0 {
				ctx = WithSkipRAG(ctx)
			}
			res, rerr := w.Run(ctx, userReq("pergunta concorrente"))
			assert.NoError(t, rerr)
			if res != nil && res.Trace.Route != RouteCacheHit {
				assert.Equal(t, i%2 == 0, res.Trace.Route == RouteLLM)
			}
		}()
	}
	wg.Wait()
}

type usageFakeLLM struct{ fakeLLM }

func (u *usageFakeLLM) StreamChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	ch, errs := make(chan domain.StreamChunk, 2), make(chan error, 1)
	ch <- domain.StreamChunk{ID: "u1", Model: req.Model, DeltaContent: "oi mundo", FinishReason: "stop", IsLast: true}
	ch <- domain.StreamChunk{ID: "u1", Model: req.Model, Usage: &domain.Usage{PromptTokens: 15, CompletionTokens: 8, TotalTokens: 23}, IsLast: true}
	close(ch)
	close(errs)
	return ch, errs, nil
}

func TestPostProcessMeasuresStreamTokensAndCacheHit(t *testing.T) {
	memCache := cache.NewInMemoryClient()
	writer := cachewriter.New(memCache, cachewriter.Options{Workers: 1, QueueCapacity: 4}, nil)
	wctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- writer.Run(wctx) }()
	t.Cleanup(func() { stop(); assert.NoError(t, <-done) })

	var mu sync.Mutex
	var got []postprocess.TokenReport
	w, err := New(Options{
		LLM: &usageFakeLLM{}, Cache: &cachepipeline.Options{Client: memCache, Writer: writer},
		PostProcess: &postprocess.Options{OnReport: func(_ context.Context, r postprocess.TokenReport) {
			mu.Lock()
			got = append(got, r)
			mu.Unlock()
		}},
	})
	require.NoError(t, err)
	req := &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Stream: true, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "olá"}}}
	ch, errs, err := w.StreamChatCompletion(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, "oi mundo", drain(t, ch, errs))
	for deadline := time.Now().Add(5 * time.Second); writer.Stats().Stored < 1; time.Sleep(time.Millisecond) {
		require.True(t, time.Now().Before(deadline), "cachewriter não gravou")
	}
	ch2, errs2, err := w.StreamChatCompletion(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, "oi mundo", drain(t, ch2, errs2))
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, 1)
	assert.True(t, got[0].Source == postprocess.SourceUpstream && got[0].TotalTokens == 23)
}

func TestWorkflowEmitsUIFeedbackEvents(t *testing.T) {
	memRAG := &countingRAG{InMemoryClient: rag.NewInMemoryClient()}
	_, err := memRAG.IndexDocument(context.Background(), "doc", "conteudo secreto rag", "uri")
	require.NoError(t, err)
	inj, err := contextinject.New(contextinject.Options{})
	require.NoError(t, err)
	ad, err := ragadapter.New(memRAG, ragadapter.Options{NoBreaker: true, Injector: inj})
	require.NoError(t, err)

	w, err := New(Options{LLM: &usageFakeLLM{}, RAG: ad})
	require.NoError(t, err)

	em := uifeedback.NewEmitter(16)
	ctx := uifeedback.WithEmitter(context.Background(), em)
	ch, errs, err := w.StreamChatCompletion(ctx, &domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekV3, Stream: true,
		Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "conteudo"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "oi mundo", drain(t, ch, errs))
	em.Close()

	var kinds []string
	for ev := range em.Events() {
		kinds = append(kinds, ev.Event)
	}
	assert.Contains(t, kinds, "progress")
	assert.Contains(t, kinds, "span")
	assert.Contains(t, kinds, "metadata")
}

func TestWorkflowTracerRecordsSanitizedSpans(t *testing.T) {
	exp := &tracing.InMemoryExporter{}
	tp, err := tracing.NewProvider(tracing.Config{ServiceName: "gw", BatchSize: 8, FlushInterval: 10 * time.Millisecond, Exporter: exp})
	require.NoError(t, err)
	memRAG := rag.NewInMemoryClient()
	_, err = memRAG.IndexDocument(context.Background(), "doc", "matricula", "uri")
	require.NoError(t, err)
	ad, err := ragadapter.New(memRAG, ragadapter.Options{NoBreaker: true})
	require.NoError(t, err)
	w, err := New(Options{
		LLM: &fakeLLM{}, RAG: ad, Tracer: tp,
		Cache:    &cachepipeline.Options{Client: cache.NewInMemoryClient(), StoreSyncOnMiss: true},
		Fallback: &fallback.Options{},
	})
	require.NoError(t, err)
	_, err = w.Run(context.Background(), userReq("matricula"))
	require.NoError(t, err)
	require.NoError(t, tp.Shutdown(context.Background()))
	spans := exp.Spans()
	require.Len(t, spans, 4)
	var names []string
	for _, s := range spans {
		names = append(names, s.Name)
		assert.Equal(t, spans[0].TraceID, s.TraceID)
	}
	assert.ElementsMatch(t, []string{"workflow.run", "cache.lookup", "rag.search", "openrouter.chat"}, names)
}
