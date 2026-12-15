package fallback

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/adaptivetimeout"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/auth"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/router"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

type fakeClient struct {
	mu     sync.Mutex
	calls  []string
	create func(context.Context, string) (*domain.ChatCompletionResponse, error)
	stream func(context.Context, string) (<-chan domain.StreamChunk, <-chan error, error)
}

func (f *fakeClient) CreateChatCompletion(ctx context.Context, r *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	f.mu.Lock()
	f.calls = append(f.calls, r.Model)
	f.mu.Unlock()
	return f.create(ctx, r.Model)
}
func (f *fakeClient) StreamChatCompletion(ctx context.Context, r *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	f.mu.Lock()
	f.calls = append(f.calls, r.Model)
	f.mu.Unlock()
	return f.stream(ctx, r.Model)
}
func reqOf(m string) *domain.ChatCompletionRequest {
	return &domain.ChatCompletionRequest{Model: m, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "oi"}}}
}
func streamOf(err error, chunks ...domain.StreamChunk) (<-chan domain.StreamChunk, <-chan error, error) {
	ch, er := make(chan domain.StreamChunk, len(chunks)), make(chan error, 1)
	for _, c := range chunks {
		ch <- c
	}
	if err != nil {
		er <- err
	}
	close(ch)
	close(er)
	return ch, er, nil
}

func TestNewAndResolveModels(t *testing.T) {
	_, e1 := New(nil, Options{})
	_, e2 := New(&fakeClient{}, Options{AttemptTimeout: -1})
	_, e3 := New(&fakeClient{}, Options{Chains: map[string][]string{"": {"a"}}})
	rt, rerr := router.New(router.Options{Policy: router.PolicyCost})
	c, cerr := New(&fakeClient{}, Options{Router: rt})
	require.True(t, e1 != nil && e2 != nil && e3 != nil && rerr == nil && cerr == nil)
	_, nerr := c.ResolveModels(context.Background(), nil)
	got, gerr := c.ResolveModels(context.Background(), reqOf(domain.ModelDeepSeekV3))
	auto, auerr := c.ResolveModels(context.Background(), reqOf(router.ModelAuto))
	tCtx := auth.WithIdentity(context.Background(), auth.Identity{TenantID: "t1", AllowedModels: []string{domain.ModelDeepSeekV3, domain.ModelClaude35}})
	f, ferr := c.ResolveModels(tCtx, reqOf(domain.ModelDeepSeekV3))
	_, fob := c.ResolveModels(tCtx, reqOf(domain.ModelQwen25))
	assert.True(t, errors.Is(nerr, gwerrors.ErrInvalidPayload) && gerr == nil && auerr == nil && ferr == nil &&
		slices.Equal(got, []string{domain.ModelDeepSeekV3, domain.ModelQwen25, domain.ModelClaude35}) &&
		slices.Equal(auto, []string{domain.ModelLlama33, domain.ModelQwen25, domain.ModelDeepSeekV3, domain.ModelDeepSeekR1, domain.ModelClaude35}) &&
		slices.Equal(f, []string{domain.ModelDeepSeekV3, domain.ModelClaude35}) && errors.Is(fob, auth.ErrModelForbidden))
}

func TestCreateCascadeErrorsAndMetrics(t *testing.T) {
	var events int
	up := &fakeClient{create: func(_ context.Context, m string) (*domain.ChatCompletionResponse, error) {
		switch m {
		case domain.ModelDeepSeekV3:
			return nil, gwerrors.New("503", "down", http.StatusServiceUnavailable, -32603)
		case domain.ModelQwen25:
			return nil, gwerrors.NewRateLimitError(nil)
		case "not-found":
			return nil, gwerrors.NewModelNotFoundError("x")
		default:
			return &domain.ChatCompletionResponse{ID: "r1", Usage: &domain.Usage{PromptTokens: 7, CompletionTokens: 3}}, nil
		}
	}}
	log, _ := testutil.NewLogger(t)
	m := new(metrics.Gateway)
	c, cerr := New(up, Options{Metrics: m, Logger: log, OnFallback: func(context.Context, Event) { events++ }})
	resp, err := c.CreateChatCompletion(context.Background(), reqOf(domain.ModelDeepSeekV3))
	_, nfErr := c.CreateChatCompletion(context.Background(), reqOf("not-found"))
	var buf bytes.Buffer
	require.True(t, cerr == nil && err == nil && resp.Model == domain.ModelClaude35 && events == 2 && errors.Is(nfErr, gwerrors.ErrModelNotFound) &&
		slices.Equal(up.calls, []string{domain.ModelDeepSeekV3, domain.ModelQwen25, domain.ModelClaude35, "not-found"}) && m.WriteText(&buf) == nil)
	assert.True(t, !ShouldFallback(gwerrors.New("BAD", "x", http.StatusBadRequest, -32602)) && !ShouldFallback(errors.New("boom")) &&
		ShouldFallback(gwerrors.NewRateLimitError(nil)) && ShouldFallback(&net.DNSError{IsTimeout: true}) &&
		bytes.Contains(buf.Bytes(), []byte(`flow_gateway_llm_requests_total{model="anthropic/claude-3.5-sonnet",outcome="ok"} 1`)) &&
		bytes.Contains(buf.Bytes(), []byte(`flow_gateway_llm_requests_total{model="other",outcome="error"} 1`)))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = c.CreateChatCompletion(ctx, reqOf(domain.ModelDeepSeekV3))
	require.ErrorIs(t, err, context.Canceled)
}

func TestStreamCascadePreFirstChunkTimeoutAndMidStream(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })
	up := &fakeClient{stream: func(ctx context.Context, m string) (<-chan domain.StreamChunk, <-chan error, error) {
		switch m {
		case domain.ModelDeepSeekV3:
			<-ctx.Done()
			return nil, nil, ctx.Err()
		case domain.ModelQwen25:
			return streamOf(gwerrors.NewRateLimitError(nil))
		case "mid":
			return streamOf(gwerrors.New("MID", "drop", http.StatusBadGateway, -32603), domain.StreamChunk{Model: m, DeltaContent: "parcial"})
		case "hang":
			ch, er := make(chan domain.StreamChunk, 1), make(chan error, 1)
			ch <- domain.StreamChunk{Model: m, DeltaContent: "1"}
			go func() { defer close(ch); defer close(er); <-ctx.Done(); er <- ctx.Err() }()
			return ch, er, nil
		default:
			return streamOf(nil, domain.StreamChunk{DeltaContent: "olá "}, domain.StreamChunk{DeltaContent: "claude", IsLast: true})
		}
	}}
	log, _ := testutil.NewLogger(t)
	at, aerr := adaptivetimeout.New(adaptivetimeout.Options{Default: 5 * time.Millisecond, Min: time.Millisecond, Max: time.Second, Factor: 1.5, MinSamples: 2})
	c, cerr := New(up, Options{Timeouts: at, Metrics: new(metrics.Gateway), Logger: log})
	pipe, perr := pipeline.New(c, pipeline.Options{})
	ch, errs, err := pipe.StreamChatCompletion(context.Background(), reqOf(domain.ModelDeepSeekV3))
	require.True(t, aerr == nil && cerr == nil && perr == nil && err == nil && (<-ch).DeltaContent == "olá " && (<-ch).Model == domain.ModelClaude35 && (<-ch).DeltaContent == "" && <-errs == nil)
	ch2, errs2, err := c.StreamChatCompletion(context.Background(), reqOf("mid"))
	assert.True(t, err == nil && (<-ch2).DeltaContent == "parcial" && (<-ch2).DeltaContent == "" && <-errs2 != nil && len(up.calls) == 4)
	sctx, cancel := context.WithCancel(context.Background())
	ch3, errs3, err := c.StreamChatCompletion(sctx, reqOf("hang"))
	require.True(t, err == nil && (<-ch3).DeltaContent == "1")
	cancel()
	assert.True(t, (<-ch3).DeltaContent == "" && errors.Is(<-errs3, context.Canceled))
}

func TestCircuitBreakerAndConcurrency(t *testing.T) {
	breakers, berr := circuitbreaker.NewModels(circuitbreaker.Settings{FailureThreshold: 1, OpenTimeout: time.Minute, HalfOpenProbes: 1})
	up := &fakeClient{create: func(_ context.Context, m string) (*domain.ChatCompletionResponse, error) {
		if m == domain.ModelDeepSeekV3 {
			return nil, gwerrors.New("DOWN", "502", http.StatusBadGateway, -32603)
		}
		return &domain.ChatCompletionResponse{Model: m}, nil
	}}
	var events atomic.Int32
	log, _ := testutil.NewLogger(t)
	c, cerr := New(up, Options{Gate: breakers, Logger: log, OnFallback: func(context.Context, Event) { events.Add(1) }})
	resp, err := c.CreateChatCompletion(context.Background(), reqOf(domain.ModelDeepSeekV3))
	require.True(t, berr == nil && cerr == nil && err == nil && resp.Model == domain.ModelQwen25 && breakers.Breaker(domain.ModelDeepSeekV3).State() == circuitbreaker.Open)
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, rerr := c.CreateChatCompletion(context.Background(), reqOf(domain.ModelDeepSeekV3))
			assert.True(t, rerr == nil && r.Model == domain.ModelQwen25)
		}()
	}
	wg.Wait()
	assert.True(t, events.Load() == 13 && len(up.calls) == 14)
}

func TestStreamRecordsExactLLMTokens(t *testing.T) {
	gw := &metrics.Gateway{}
	up := &fakeClient{stream: func(_ context.Context, m string) (<-chan domain.StreamChunk, <-chan error, error) {
		ch, errs := make(chan domain.StreamChunk, 2), make(chan error, 1)
		ch <- domain.StreamChunk{ID: "1", Model: m, DeltaContent: "oi", FinishReason: "stop", IsLast: true}
		ch <- domain.StreamChunk{ID: "1", Model: m, Usage: &domain.Usage{PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18}, IsLast: true}
		close(ch)
		if m == "mid-err" {
			errs <- gwerrors.ErrUpstreamTimeout
		}
		close(errs)
		return ch, errs, nil
	}}
	c, err := New(up, Options{Metrics: gw})
	require.NoError(t, err)
	for _, m := range []string{domain.ModelDeepSeekV3, "mid-err"} {
		ch, errs, serr := c.StreamChatCompletion(context.Background(), reqOf(m))
		require.NoError(t, serr)
		for range ch {
		}
		<-errs
	}
	var buf bytes.Buffer
	require.NoError(t, gw.WriteText(&buf))
	assert.Contains(t, buf.String(), `flow_gateway_llm_tokens_total{model="deepseek/deepseek-chat",direction="input"} 11`)
	assert.Contains(t, buf.String(), `flow_gateway_llm_tokens_total{model="deepseek/deepseek-chat",direction="output"} 7`)
	assert.Contains(t, buf.String(), `flow_gateway_llm_tokens_total{model="mid-err",direction="input"} 0`)
}

func TestFallbackRecordsOpenRouterSpans(t *testing.T) {
	exp := &tracing.InMemoryExporter{}
	tp, err := tracing.NewProvider(tracing.Config{BatchSize: 4, FlushInterval: 10 * time.Millisecond, Exporter: exp})
	require.NoError(t, err)
	up := &fakeClient{stream: func(_ context.Context, m string) (<-chan domain.StreamChunk, <-chan error, error) {
		ch, errs := make(chan domain.StreamChunk, 2), make(chan error, 1)
		ch <- domain.StreamChunk{ID: "1", Model: m, DeltaContent: "oi", FinishReason: "stop", IsLast: true}
		ch <- domain.StreamChunk{ID: "1", Model: m, Usage: &domain.Usage{PromptTokens: 4, CompletionTokens: 6, TotalTokens: 10}, IsLast: true}
		close(ch)
		close(errs)
		return ch, errs, nil
	}}
	c, err := New(up, Options{Tracer: tp})
	require.NoError(t, err)
	ch, errs, err := c.StreamChatCompletion(context.Background(), reqOf(domain.ModelDeepSeekV3))
	require.NoError(t, err)
	for range ch {
	}
	require.NoError(t, <-errs)
	require.NoError(t, tp.Shutdown(context.Background()))
	spans := exp.Spans()
	require.Len(t, spans, 1)
	assert.True(t, spans[0].Name == "openrouter.chat" && spans[0].Attributes["llm.served_model"] == domain.ModelDeepSeekV3 && spans[0].Attributes["llm.total_tokens"] == "10")
}
