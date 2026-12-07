package mcpresources

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/health"
	internalmcp "github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type failingStatsCache struct{ err error }

func (f failingStatsCache) Lookup(context.Context, string, []float32, float32) (*cache.LookupResult, error) {
	return nil, nil
}
func (f failingStatsCache) Store(context.Context, string, string, []float32, int) error { return nil }
func (f failingStatsCache) Stats(context.Context) (*cache.StatsResult, error)           { return nil, f.err }
func (f failingStatsCache) Close() error                                                { return nil }

func TestRegisterAndDispatcherIntegration(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	require.Error(t, Register(nil, Options{}))

	memCache := cache.NewInMemoryClient()
	require.NoError(t, memCache.Store(ctx, "p1", "r1", []float32{1, 0}, 0))
	_, err := memCache.Lookup(ctx, "p1", nil, 0.9)
	require.NoError(t, err)

	gwMetrics := new(metrics.Gateway)
	gwMetrics.CacheLookup(true, nil)
	gwMetrics.LLMRequest("deepseek/deepseek-chat", nil)
	gwMetrics.LLMTokens("deepseek/deepseek-chat", 10, 20)

	breaker, err := circuitbreaker.New("openrouter", circuitbreaker.Settings{
		FailureThreshold: 1, OpenTimeout: time.Minute, HalfOpenProbes: 1,
	})
	require.NoError(t, err)

	reg := pkgmcp.NewInMemoryRegistry()
	require.NoError(t, Register(reg, Options{
		Probes: []health.Probe{
			health.NewProbe("semantic-cache", func(context.Context) error { return nil }),
			health.NewProbe("brain-router", func(context.Context) error { return nil }),
		},
		Breakers:     map[string]*circuitbreaker.Breaker{"openrouter": breaker},
		Metrics:      gwMetrics,
		Cache:        memCache,
		ProbeTimeout: 200 * time.Millisecond,
		Logger:       discard,
	}))
	// Registro duplicado retorna erro
	require.Error(t, Register(reg, Options{Metrics: gwMetrics, Cache: memCache, Logger: discard}))

	disp, err := internalmcp.NewDispatcher(reg, internalmcp.Options{Logger: discard})
	require.NoError(t, err)

	// 1. resources/list ordena os 3 recursos
	listOut, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":1,"method":"resources/list"}`))
	require.NoError(t, err)
	require.True(t, ok)
	assert.Contains(t, string(listOut), URIMeshStatus)
	assert.Contains(t, string(listOut), URIGatewayMetrics)
	assert.Contains(t, string(listOut), URICacheStats)

	// 2. resources/read em mesh://status
	meshOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":2,"method":"resources/read","params":{"uri":"mesh://status"}}`))
	require.NoError(t, err)
	var meshResp struct {
		Result struct {
			Contents []struct {
				URI      string `json:"uri"`
				MimeType string `json:"mimeType"`
				Text     string `json:"text"`
			} `json:"contents"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal(meshOut, &meshResp))
	require.Len(t, meshResp.Result.Contents, 1)
	assert.Equal(t, "application/json", meshResp.Result.Contents[0].MimeType)

	var report MeshStatusReport
	require.NoError(t, json.Unmarshal([]byte(meshResp.Result.Contents[0].Text), &report))
	assert.Equal(t, health.StatusOK, report.Status)
	assert.Equal(t, health.StatusOK, report.Services["semantic-cache"].Status)
	assert.Equal(t, health.StatusOK, report.Services["brain-router"].Status)
	assert.Equal(t, "closed", report.Breakers["openrouter"])
	require.NotNil(t, report.Cache)
	assert.Equal(t, uint64(1), report.Cache.HitCount)

	// 3. resources/read em metrics://gateway/prometheus
	promOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":3,"method":"resources/read","params":{"uri":"metrics://gateway/prometheus"}}`))
	require.NoError(t, err)
	assert.Contains(t, string(promOut), "flow_gateway_cache_lookups_total")
	assert.Contains(t, string(promOut), "flow_gateway_llm_tokens_total")

	// 4. resources/read em metrics://cache/stats
	cacheOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"metrics://cache/stats"}}`))
	require.NoError(t, err)
	var cacheResp struct {
		Result struct {
			Contents []struct{ Text string } `json:"contents"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal(cacheOut, &cacheResp))
	require.Len(t, cacheResp.Result.Contents, 1)
	var stats cache.StatsResult
	require.NoError(t, json.Unmarshal([]byte(cacheResp.Result.Contents[0].Text), &stats))
	assert.Equal(t, uint64(1), stats.HitCount)
}

func TestMeshStatus_DegradationTimeoutsErrorsAndRace(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	breaker, err := circuitbreaker.New("openrouter", circuitbreaker.Settings{
		FailureThreshold: 1, OpenTimeout: time.Minute, HalfOpenProbes: 1,
	})
	require.NoError(t, err)
	done, err := breaker.Allow()
	require.NoError(t, err)
	done(errors.New("upstream 503 com segredo sk-secret-123"))

	res := NewMeshStatusResource(Options{
		Probes: []health.Probe{
			health.NewProbe("failing-node", func(context.Context) error { return errors.New("dial tcp 10.0.0.1:5432 secret-leak") }),
			health.NewProbe("slow-node", func(pctx context.Context) error {
				<-pctx.Done()
				return pctx.Err()
			}),
		},
		Breakers:     map[string]*circuitbreaker.Breaker{"openrouter": breaker},
		Cache:        failingStatsCache{err: errors.New("uds down")},
		ProbeTimeout: 30 * time.Millisecond,
		Logger:       discard,
	})

	raw, err := res.Read(ctx)
	require.NoError(t, err)
	// Nunca vaza mensagem de erro crua / segredos na resposta JSON
	assert.NotContains(t, string(raw), "secret-leak")
	assert.NotContains(t, string(raw), "10.0.0.1")

	var report MeshStatusReport
	require.NoError(t, json.Unmarshal(raw, &report))
	assert.Equal(t, "degraded", report.Status)
	assert.Equal(t, health.StatusFail, report.Services["failing-node"].Status)
	assert.Equal(t, health.StatusTimeout, report.Services["slow-node"].Status)
	assert.Equal(t, "open", report.Breakers["openrouter"])
	assert.Nil(t, report.Cache)

	// Cancelamento de contexto e nil guards
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = res.Read(cctx)
	assert.ErrorIs(t, err, context.Canceled)
	_, err = NewGatewayMetricsResource(nil).Read(ctx)
	require.Error(t, err)
	_, err = NewCacheStatsResource(nil).Read(ctx)
	require.Error(t, err)
	_, err = NewCacheStatsResource(failingStatsCache{err: errors.New("boom")}).Read(ctx)
	require.Error(t, err)

	// Leituras concorrentes com -race
	var wg sync.WaitGroup
	wg.Add(12)
	for range 12 {
		go func() {
			defer wg.Done()
			b, rerr := res.Read(ctx)
			assert.NoError(t, rerr)
			assert.Contains(t, string(b), `"degraded"`)
		}()
	}
	wg.Wait()
}
