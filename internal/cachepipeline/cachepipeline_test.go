package cachepipeline

import (
	"bytes"
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachewriter"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sanitizer"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

type stubEmbed map[string][]float32

func (s stubEmbed) Embed(_ context.Context, text string) ([]float32, error) {
	if v, ok := s[text]; ok {
		return v, nil
	}
	return []float32{0, 1}, nil
}

type countUpstream struct {
	calls  atomic.Int32
	lastIn atomic.Value
	chunks []string
}

func (u *countUpstream) CreateChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	u.calls.Add(1)
	u.lastIn.Store(req.Messages[0].Content)
	return &domain.ChatCompletionResponse{ID: "llm-1", Model: req.Model, Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "from-llm:" + req.Model}, FinishReason: "stop"}}}, nil
}

func (u *countUpstream) StreamChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	u.calls.Add(1)
	u.lastIn.Store(req.Messages[0].Content)
	ch, errs := make(chan domain.StreamChunk, len(u.chunks)), make(chan error, 1)
	for i, c := range u.chunks {
		fin := ""
		if i == len(u.chunks)-1 {
			fin = "stop"
		}
		ch <- domain.StreamChunk{ID: "llm-s1", Model: req.Model, DeltaContent: c, FinishReason: fin, IsLast: fin != ""}
	}
	close(ch)
	close(errs)
	return ch, errs, nil
}

func TestValidationAndThresholdResolution(t *testing.T) {
	mem := cache.NewInMemoryClient()
	for _, opt := range []Options{
		{}, {Client: mem, DefaultThreshold: 1.2}, {Client: mem, MinThreshold: 0.9, DefaultThreshold: 0.8},
		{Client: mem, MaxTemperature: -0.1}, {Client: mem, ModelThresholds: map[string]float32{"": 0.8}},
		{Client: mem, MinThreshold: 0.7, TenantThresholds: map[string]float32{"t1": 0.5}},
	} {
		_, err := New(nil, opt)
		require.Error(t, err)
	}
	p, err := New(nil, Options{
		Client: mem, DefaultThreshold: 0.85, MinThreshold: 0.60, MaxThreshold: 0.98,
		ModelThresholds: map[string]float32{domain.ModelDeepSeekR1: 0.95}, TenantThresholds: map[string]float32{"vip": 0.90},
		MaxTemperature: 0.7, SkipWithTools: true,
	})
	require.NoError(t, err)

	req := &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekR1, TenantID: "vip", Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "oi"}}}
	th, err := p.ResolveThreshold(context.Background(), req)
	require.True(t, err == nil && th == 0.90)
	req.TenantID = "std"
	th, err = p.ResolveThreshold(context.Background(), req)
	require.True(t, err == nil && th == 0.95)
	req.Model = domain.ModelDeepSeekV3
	th, err = p.ResolveThreshold(context.Background(), req)
	require.True(t, err == nil && th == 0.85)
	override, low := float32(0.75), float32(0.40)
	th, err = p.ResolveThreshold(WithControl(context.Background(), Control{Threshold: &override}), req)
	require.True(t, err == nil && th == 0.75)
	_, err = p.ResolveThreshold(WithControl(context.Background(), Control{Threshold: &low}), req)
	require.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	_, err = p.Execute(context.Background(), req)
	require.Error(t, err)
	_, _, err = p.StreamChatCompletion(context.Background(), req)
	require.Error(t, err)
	bl, bs, r := p.ShouldBypass(context.Background(), &domain.ChatCompletionRequest{Temperature: 0.9})
	assert.True(t, bl && bs && r == "temperature_above_max")
	bl, bs, r = p.ShouldBypass(context.Background(), &domain.ChatCompletionRequest{Tools: []domain.Tool{{Type: "function"}}})
	assert.True(t, bl && bs && r == "tools_present")
}

func TestPreLookupShortCircuitMiddlewareAndStreamingWriter(t *testing.T) {
	ctx := context.Background()
	log, _ := testutil.NewLogger(t)
	gwMetrics, mem := new(metrics.Gateway), cache.NewInMemoryClient()
	writer := cachewriter.New(mem, cachewriter.Options{Workers: 1, QueueCapacity: 16}, log)
	wctx, stopWriter := context.WithCancel(ctx)
	writerDone := make(chan error, 1)
	go func() { writerDone <- writer.Run(wctx) }()
	t.Cleanup(func() { stopWriter(); assert.NoError(t, <-writerDone) })

	san, err := sanitizer.New(sanitizer.Options{Logger: log})
	require.NoError(t, err)
	up := &countUpstream{chunks: []string{"ola ", "stream"}}
	emb := stubEmbed{"CPF [REDACTED:CPF]": []float32{1, 0}, "similar": []float32{0.92, 0.3919}, "distante-1": []float32{0.6, 0.8}, "distante-2": []float32{0.6, 0.8}}
	cp, err := New(up, Options{
		Client: mem, Writer: writer, Embedder: emb, DefaultThreshold: 0.88, MinThreshold: 0.50,
		StrictThreshold: true, StoreSyncOnMiss: true, Metrics: gwMetrics, Logger: log,
	}, pipeline.PreHook{Name: "pii", Fn: san.PreInterceptor()})
	require.NoError(t, err)

	// 1. Stream miss with PII -> sanitizer masks before cache/upstream, cachewriter stores masked prompt
	ch, errs, err := cp.StreamChatCompletion(ctx, &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Stream: true, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "CPF 123.456.789-09"}}})
	require.NoError(t, err)
	var out string
	for c := range ch {
		out += c.DeltaContent
	}
	require.NoError(t, <-errs)
	assert.True(t, out == "ola stream" && up.calls.Load() == 1 && up.lastIn.Load() == "CPF [REDACTED:CPF]")
	for deadline := time.Now().Add(5 * time.Second); writer.Stats().Stored < 1; time.Sleep(time.Millisecond) {
		require.True(t, time.Now().Before(deadline))
	}

	// 2. Semantic hit (0.92 >= 0.88) in sync & stream short-circuits WITHOUT calling upstream
	ccHit, err := cp.Execute(ctx, &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "similar"}}})
	require.True(t, err == nil && ccHit.CacheHit && ccHit.ShortCircuited() && ccHit.Metadata["cache_status"] == "HIT" && ccHit.Response.Choices[0].Message.Content == "ola stream")
	chHit, errHit, err := cp.StreamChatCompletion(ctx, &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Stream: true, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "similar"}}})
	require.NoError(t, err)
	assert.True(t, (<-chHit).DeltaContent == "ola stream" && <-errHit == nil && up.calls.Load() == 1)

	// 3. Below default threshold (0.6 < 0.88) with no-store misses; HTTP X-Cache-Threshold: 0.55 hits vector [1,0]
	h := cp.HTTPMiddleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp, cerr := cp.CreateChatCompletion(r.Context(), &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: r.URL.Query().Get("p")}}})
		require.NoError(t, cerr)
		_, _ = w.Write([]byte(resp.Choices[0].Message.Content))
	}))
	reqMiss := testutil.NewRequest(t, http.MethodPost, "/chat?p=distante-1", nil)
	reqMiss.Header.Set(HeaderCacheControl, "no-store")
	recMiss := testutil.Serve(h, reqMiss)
	require.True(t, recMiss.Code == http.StatusOK && recMiss.Body.String() == "from-llm:deepseek/deepseek-chat" && up.calls.Load() == 2)

	reqOv := testutil.NewRequest(t, http.MethodPost, "/chat?p=distante-2", nil)
	reqOv.Header.Set(HeaderCacheThreshold, "0.55")
	recHit := testutil.Serve(h, reqOv)
	require.True(t, recHit.Code == http.StatusOK && recHit.Body.String() == "ola stream" && up.calls.Load() == 2)

	// 4. Cache-Control: no-cache bypasses lookup; invalid/below-min X-Cache-Threshold returns 400
	reqNoCache := testutil.NewRequest(t, http.MethodPost, "/chat?p=similar", nil)
	reqNoCache.Header.Set(HeaderCacheControl, "no-cache, no-store")
	recBypass := testutil.Serve(h, reqNoCache)
	require.True(t, recBypass.Code == http.StatusOK && recBypass.Body.String() == "from-llm:deepseek/deepseek-chat" && up.calls.Load() == 3)
	for _, bad := range []string{"abc", "0.30", "1.5"} {
		rBad := testutil.NewRequest(t, http.MethodPost, "/chat?p=similar", nil)
		rBad.Header.Set(HeaderCacheThreshold, bad)
		assert.Equal(t, http.StatusBadRequest, testutil.Serve(h, rBad).Code)
	}
	var mbuf bytes.Buffer
	require.NoError(t, gwMetrics.WriteText(&mbuf))
	assert.Contains(t, mbuf.String(), `flow_gateway_cache_lookups_total{result="hit"} 3`)
	assert.Contains(t, mbuf.String(), `flow_gateway_cache_lookups_total{result="miss"} 2`)
}

func TestCacheLookupRecordsDetailedSpan(t *testing.T) {
	exp := &tracing.InMemoryExporter{}
	tp, err := tracing.NewProvider(tracing.Config{BatchSize: 4, FlushInterval: 10 * time.Millisecond, Exporter: exp})
	require.NoError(t, err)
	mem := cache.NewInMemoryClient()
	require.NoError(t, mem.Store(context.Background(), "oi", "ola", []float32{1, 0}, 60))
	cp, err := New(&countUpstream{}, Options{Client: mem, Embedder: stubEmbed{"oi": {1, 0}}, Tracer: tp})
	require.NoError(t, err)
	_, err = cp.CreateChatCompletion(context.Background(), &domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "oi"}},
	})
	require.NoError(t, err)
	require.NoError(t, tp.Shutdown(context.Background()))
	spans := exp.Spans()
	require.Len(t, spans, 1)
	assert.True(t, spans[0].Name == "cache.lookup" && spans[0].Attributes["cache.hit"] == "true" && spans[0].Attributes["cache.embedding_dim"] == "2")
}
