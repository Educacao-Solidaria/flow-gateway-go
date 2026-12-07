package cacheadapter

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ipc"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil/gatewaytest"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/udscache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

type faultCache struct {
	cache.Client
	err atomic.Pointer[error]
}

func (f *faultCache) Lookup(ctx context.Context, p string, e []float32, th float32) (*cache.LookupResult, error) {
	if ep := f.err.Load(); ep != nil && *ep != nil {
		return nil, *ep
	}
	return f.Client.Lookup(ctx, p, e, th)
}
func (f *faultCache) Store(ctx context.Context, p, r string, e []float32, ttl int) error {
	if ep := f.err.Load(); ep != nil && *ep != nil {
		return *ep
	}
	return f.Client.Store(ctx, p, r, e, ttl)
}

type embedFunc func(context.Context, string) ([]float32, error)

func (f embedFunc) Embed(ctx context.Context, text string) ([]float32, error) { return f(ctx, text) }

func TestNewAndPayloadConversion(t *testing.T) {
	mem := cache.NewInMemoryClient()
	for _, tc := range []struct {
		cli  cache.Client
		opts Options
	}{{nil, Options{}}, {mem, Options{DefaultThreshold: -0.1}}, {mem, Options{DefaultThreshold: 1.1}}, {mem, Options{DefaultThreshold: float32(math.NaN())}}, {mem, Options{DefaultTTL: -time.Second}}, {mem, Options{LookupTimeout: -time.Millisecond}}, {mem, Options{ExpectedDim: -1}}} {
		_, err := New(tc.cli, tc.opts)
		require.Error(t, err)
	}
	_, err := NewUDS("   ", -1, Options{})
	require.Error(t, err)

	a, err := New(mem, Options{DefaultTTL: 1500 * time.Millisecond, ExpectedDim: 2, ScopeByTenant: true, Embedder: embedFunc(func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil })})
	require.True(t, err == nil && a.Close() == nil)
	for _, r := range []*domain.ChatCompletionRequest{nil, {Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "   "}}}} {
		_, err = ExtractPrompt(r, false)
		require.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	}
	req := &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, TenantID: "t1", Messages: []domain.ChatMessage{{Role: domain.RoleSystem, Content: "sys"}, {Role: domain.RoleUser, Content: "oi"}, {Role: domain.RoleAssistant, Content: "ola"}}}
	p, err := ExtractPrompt(req, true)
	require.True(t, err == nil && p == "[tenant:t1] oi")
	_, missResp, err := a.LookupChat(context.Background(), req, nil, 0)
	require.True(t, err == nil && missResp == nil)
	require.ErrorIs(t, a.StoreChat(context.Background(), req, nil, nil), gwerrors.ErrInvalidPayload)
	require.NoError(t, a.StoreChat(context.Background(), req, &domain.ChatCompletionResponse{Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "cached!"}}}}, nil))
	res, hitResp, err := a.LookupChat(context.Background(), req, nil, 0)
	require.True(t, err == nil && res.Hit && hitResp != nil && hitResp.Choices[0].Message.Content == "cached!")
	stCh, stErr := ToStream(domain.ModelDeepSeekV3, res)
	missCh, _ := ToStream(domain.ModelDeepSeekV3, nil)
	_, open := <-missCh
	assert.True(t, (<-stCh).DeltaContent == "cached!" && <-stErr == nil && !open)
}

func TestBreakerMetricsDegradeAndPipeline(t *testing.T) {
	ctx := context.Background()
	log, logBuf := testutil.NewLogger(t)
	gwMetrics := new(metrics.Gateway)
	br, err := circuitbreaker.New("cache-test", circuitbreaker.Settings{FailureThreshold: 2, OpenTimeout: time.Minute, HalfOpenProbes: 1})
	require.NoError(t, err)
	fc := &faultCache{Client: cache.NewInMemoryClient()}
	a, err := New(fc, Options{ExpectedDim: 2, DegradeOnError: true, Breaker: br, Metrics: gwMetrics, Logger: log})
	require.NoError(t, err)
	for _, badEmb := range [][]float32{{1, 2, 3}, {float32(math.NaN()), 0}} {
		_, err = a.Lookup(ctx, "segredo-p", badEmb, 0.9)
		require.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	}
	for _, tc := range []struct {
		err   error
		state circuitbreaker.State
	}{
		{&udscache.ServerError{Code: ipc.CodeBadRequest, Message: "dim"}, circuitbreaker.Closed},
		{&udscache.ServerError{Code: ipc.CodeOverloaded, Message: "busy"}, circuitbreaker.Closed},
		{&udscache.ServerError{Code: ipc.CodeOverloaded, Message: "busy"}, circuitbreaker.Open},
		{errors.New("skipped"), circuitbreaker.Open},
	} {
		fc.err.Store(&tc.err)
		res, lerr := a.Lookup(ctx, "segredo-p", []float32{1, 2}, 0.9)
		require.True(t, lerr == nil && !res.Hit && a.Breaker().State() == tc.state)
	}
	assert.True(t, a.FallbackMisses() == 4 && errors.Is(a.Probe("sc").Check(ctx), gwerrors.ErrCircuitOpen))
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = a.Lookup(cctx, "segredo-p", nil, 0.9)
	require.ErrorIs(t, err, context.Canceled)
	assert.Error(t, a.Store(ctx, "segredo-p", "r", []float32{1, 2}, 0))

	pa, err := New(cache.NewInMemoryClient(), Options{DegradeOnError: true, Metrics: gwMetrics, Logger: log})
	require.NoError(t, err)
	req := &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "explicar"}}}
	ccDirect := &pipeline.CallContext{Request: req}
	require.NoError(t, pa.PreInterceptor()(ctx, ccDirect))
	assert.Equal(t, false, ccDirect.Metadata["cache_hit"])
	pipe, err := pipeline.New(openrouter.NewMockClient("from-llm"), pipeline.Options{Pre: []pipeline.PreHook{{Name: "cache", Fn: pa.PreInterceptor()}}, Post: []pipeline.PostHook{{Name: "cache", Fn: pa.PostInterceptor()}}, Logger: log})
	require.NoError(t, err)
	cc1, err := pipe.Execute(ctx, req)
	require.NoError(t, err)
	cc2, err := pipe.Execute(ctx, req)
	require.True(t, err == nil && !cc1.CacheHit && cc2.CacheHit && cc2.ShortCircuited() && cc2.Response.Choices[0].Message.Content == "from-llm")

	var buf bytes.Buffer
	require.NoError(t, gwMetrics.WriteText(&buf))
	assert.True(t, strings.Contains(buf.String(), `flow_gateway_cache_lookups_total{result="hit"} 1`) && strings.Contains(buf.String(), `flow_gateway_cache_lookups_total{result="miss"} 2`) && strings.Contains(buf.String(), `flow_gateway_cache_lookups_total{result="error"} 5`) && !strings.Contains(logBuf.String(), "segredo-p") && !strings.Contains(pa.Probe("").Name(), " "))
}

func TestUDSRoundTripAndConcurrency(t *testing.T) {
	dir, err := os.MkdirTemp("", "ca")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	mem := cache.NewInMemoryClient()
	go gatewaytest.ServeCache(ln, mem)
	a, err := NewUDS(sock, -1, Options{DefaultTTL: 5 * time.Second, NoBreaker: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, a.Close()) }()
	ctx := context.Background()
	require.NoError(t, a.Store(ctx, "hello", "world", []float32{1, 0}, 0))
	var wg sync.WaitGroup
	wg.Add(8)
	for range 8 {
		go func() {
			defer wg.Done()
			res, lerr := a.Lookup(ctx, "hello", []float32{1, 0}, 0.9)
			assert.True(t, lerr == nil && res != nil && res.Hit && res.CachedResponse == "world")
		}()
	}
	wg.Wait()
	st, err := mem.Stats(ctx)
	require.True(t, err == nil && st.HitCount == 8)
}
