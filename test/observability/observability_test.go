package observability_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachepipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/evallog"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/fallback"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/httpclient"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/logger"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/otlpgrpc"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/postprocess"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ragadapter"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/slaalerts"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/telemetrybridge"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/uifeedback"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/workflow"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/rag"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type streamLLM struct{}

func (streamLLM) CreateChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	return &domain.ChatCompletionResponse{
		ID: "r1", Model: req.Model,
		Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "ok"}, FinishReason: "stop"}},
		Usage:   &domain.Usage{PromptTokens: 12, CompletionTokens: 18, TotalTokens: 30},
	}, nil
}

func (streamLLM) StreamChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	ch, errs := make(chan domain.StreamChunk, 2), make(chan error, 1)
	ch <- domain.StreamChunk{ID: "s1", Model: req.Model, DeltaContent: "resposta segura", FinishReason: "stop", IsLast: true}
	ch <- domain.StreamChunk{ID: "s1", Model: req.Model, Usage: &domain.Usage{PromptTokens: 12, CompletionTokens: 18, TotalTokens: 30}, IsLast: true}
	close(ch)
	close(errs)
	return ch, errs, nil
}

func TestPhase4ObservabilityStackEndToEnd(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	// 1. Mock OTLP/gRPC collector.
	var otlpMu sync.Mutex
	var otlpPayloads [][]byte
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if payload, err := otlpgrpc.UnframeGRPC(body); err == nil {
			otlpMu.Lock()
			otlpPayloads = append(otlpPayloads, payload)
			otlpMu.Unlock()
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Grpc-Status", "0")
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	otlpExp, err := otlpgrpc.New(otlpgrpc.Options{Endpoint: otlpSrv.URL, ServiceName: "flow-gateway", ServiceVersion: "1.0.0"})
	require.NoError(t, err)
	bridge := telemetrybridge.New(telemetrybridge.Options{SubscriberBuffer: 16, Next: otlpExp})
	tp, err := tracing.NewProvider(tracing.Config{ServiceName: "flow-gateway", BatchSize: 4, FlushInterval: 10 * time.Millisecond, Exporter: bridge})
	require.NoError(t, err)

	gwMetrics := &metrics.Gateway{}
	var evalBuf bytes.Buffer
	evalRec, err := evallog.New(evallog.Options{Writer: &evalBuf})
	require.NoError(t, err)

	memRAG := rag.NewInMemoryClient()
	_, err = memRAG.IndexDocument(context.Background(), "doc", "matricula escolar", "uri")
	require.NoError(t, err)
	ad, err := ragadapter.New(memRAG, ragadapter.Options{NoBreaker: true})
	require.NoError(t, err)

	var tokenReports []postprocess.TokenReport
	var repMu sync.Mutex
	wf, err := workflow.New(workflow.Options{
		LLM:      streamLLM{},
		RAG:      ad,
		Cache:    &cachepipeline.Options{Client: cache.NewInMemoryClient(), Metrics: gwMetrics},
		Fallback: &fallback.Options{Metrics: gwMetrics},
		PostProcess: &postprocess.Options{OnReport: func(_ context.Context, r postprocess.TokenReport) {
			repMu.Lock()
			tokenReports = append(tokenReports, r)
			repMu.Unlock()
		}},
		Tracer: tp,
	})
	require.NoError(t, err)

	sc := tracing.New()
	spanCh, unsub := bridge.Subscribe(sc.TraceID.String())
	defer unsub()

	secretPrompt := "CPF 123.456.789-00 sk-secret-key matricula"
	em := uifeedback.NewEmitter(16)
	ctx := uifeedback.WithEmitter(logger.WithTraceID(tracing.WithContext(context.Background(), sc), "req-e2e-1"), em)

	ch, errs, err := wf.StreamChatCompletion(ctx, &domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekV3, Stream: true,
		Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: secretPrompt}},
	})
	require.NoError(t, err)
	for range ch {
	}
	require.NoError(t, <-errs)
	em.Close()

	require.True(t, evalRec.Record(ctx, evallog.Record{
		Model: domain.ModelDeepSeekV3, Route: "rag_llm", RAGChunks: 1,
		TotalLatencyMs: 25, PromptTokens: 12, CompletionTokens: 18,
		PromptHash: evallog.PromptFingerprint(secretPrompt),
		Feedback:   &evallog.Feedback{Rating: "positive", Reason: "Bearer sk-secret-key", Scores: &evallog.EvalScores{Faithfulness: 0.95}},
	}))
	require.NoError(t, evalRec.Close(context.Background()))
	require.NoError(t, tp.Shutdown(context.Background()))

	// Verifica spans no telemetrybridge sem vazamento de PII/segredos.
	var spanNames []string
	for len(spanCh) > 0 {
		ev := <-spanCh
		spanNames = append(spanNames, ev.Name)
		raw, _ := json.Marshal(ev)
		assert.NotContains(t, string(raw), "123.456.789-00")
		assert.NotContains(t, string(raw), "sk-secret-key")
	}
	assert.Contains(t, spanNames, "workflow.stream")
	assert.Contains(t, spanNames, "cache.lookup")
	assert.Contains(t, spanNames, "rag.search")
	assert.Contains(t, spanNames, "openrouter.chat")

	// Verifica payload OTLP/gRPC protobuf.
	otlpMu.Lock()
	joinedOTLP := string(bytes.Join(otlpPayloads, nil))
	otlpMu.Unlock()
	assert.Contains(t, joinedOTLP, "workflow.stream")
	assert.Contains(t, joinedOTLP, "openrouter.chat")
	assert.NotContains(t, joinedOTLP, "123.456.789-00")
	assert.NotContains(t, joinedOTLP, "sk-secret-key")

	// Verifica Prometheus metrics, PostProcess e EvalLog.
	var mbuf bytes.Buffer
	require.NoError(t, gwMetrics.WriteText(&mbuf))
	assert.Contains(t, mbuf.String(), `flow_gateway_llm_tokens_total{model="deepseek/deepseek-chat",direction="input"} 12`)
	assert.Contains(t, mbuf.String(), `flow_gateway_llm_tokens_total{model="deepseek/deepseek-chat",direction="output"} 18`)
	assert.Contains(t, mbuf.String(), `flow_gateway_cache_lookups_total{result="miss"} 1`)

	assert.Contains(t, evalBuf.String(), `"trace_id":"`+sc.TraceID.String()+`"`)
	assert.NotContains(t, evalBuf.String(), "123.456.789-00")
	assert.NotContains(t, evalBuf.String(), "sk-secret-key")

	repMu.Lock()
	require.Len(t, tokenReports, 1)
	assert.Equal(t, 30, tokenReports[0].TotalTokens)
	repMu.Unlock()

	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseGoroutines+4 }, 2*time.Second, 20*time.Millisecond)
}

func TestPhase4SLAAndMCPHTTPPropagation(t *testing.T) {
	// 1. SLA alerts: TTFT > 800ms e error_rate > 1%.
	now := time.Unix(1_700_000_000, 0)
	var alerts []slaalerts.Alert
	det, err := slaalerts.New(slaalerts.Options{
		MinSamples: 10, Cooldown: time.Second, Now: func() time.Time { return now },
		OnAlert: func(a slaalerts.Alert) { alerts = append(alerts, a) },
	})
	require.NoError(t, err)
	for range 10 {
		det.ObserveTTFT(domain.ModelDeepSeekV3, 950*time.Millisecond)
	}
	for range 9 {
		det.LLMRequest(domain.ModelDeepSeekV3, nil)
	}
	det.LLMRequest(domain.ModelDeepSeekV3, context.Canceled) // não conta como erro
	det.LLMRequest(domain.ModelDeepSeekV3, errors.New("502"))
	require.Len(t, alerts, 2)
	assert.Equal(t, slaalerts.ViolationTTFT, alerts[0].Kind)
	assert.Equal(t, slaalerts.ViolationErrorRate, alerts[1].Kind)

	// 2. Propagação HTTP + MCP JSON-RPC.
	var seenHTTP string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHTTP = r.Header.Get(tracing.TraceparentHeader)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	d, err := mcp.NewDispatcher(pkgmcp.NewInMemoryRegistry(), mcp.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	cli := &http.Client{Transport: httpclient.WrapTransport(http.DefaultTransport)}
	require.NoError(t, d.RegisterMethod("x/ping_http", func(ctx context.Context, _ json.RawMessage) (any, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		resp, derr := cli.Do(req)
		require.NoError(t, derr)
		_ = resp.Body.Close()
		return map[string]bool{"ok": true}, nil
	}))

	sc := tracing.New()
	params, err := tracing.InjectMCPParams(tracing.WithContext(context.Background(), sc), nil, "req-prop-1")
	require.NoError(t, err)
	id := jsonrpc.NewIntID(1)
	resp := d.Dispatch(context.Background(), nil, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &id, Method: "x/ping_http", Params: params})
	require.Nil(t, resp.Error)
	assert.Contains(t, seenHTTP, sc.TraceID.String())
}
