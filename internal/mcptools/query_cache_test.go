package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	internalmcp "github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type stubEmbedder struct {
	vec []float32
	err error
}

func (e stubEmbedder) Embed(context.Context, string) ([]float32, error) { return e.vec, e.err }

type stubCacheClient struct {
	res *cache.LookupResult
	err error
}

func (s *stubCacheClient) Lookup(context.Context, string, []float32, float32) (*cache.LookupResult, error) {
	return s.res, s.err
}
func (s *stubCacheClient) Store(context.Context, string, string, []float32, int) error { return nil }
func (s *stubCacheClient) Stats(context.Context) (*cache.StatsResult, error)           { return nil, nil }
func (s *stubCacheClient) Close() error                                                { return nil }

func TestNewQueryCacheTool_Validation(t *testing.T) {
	_, err := NewQueryCacheTool(nil, QueryCacheOptions{})
	require.Error(t, err)
	_, err = NewQueryCacheTool(cache.NewInMemoryClient(), QueryCacheOptions{DefaultThreshold: -0.1})
	require.Error(t, err)
	_, err = NewQueryCacheTool(cache.NewInMemoryClient(), QueryCacheOptions{DefaultThreshold: 1.5})
	require.Error(t, err)
	_, err = NewQueryCacheTool(cache.NewInMemoryClient(), QueryCacheOptions{DefaultThreshold: float32(math.NaN())})
	require.Error(t, err)

	tool, err := NewQueryCacheTool(cache.NewInMemoryClient(), QueryCacheOptions{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	assert.Equal(t, ToolQueryCache, tool.Name())
	assert.Equal(t, DefaultCacheThreshold, tool.opts.DefaultThreshold)
	assert.NotEmpty(t, tool.Description())
}

func TestQueryCacheTool_HitsMissAndDispatcherIntegration(t *testing.T) {
	ctx := context.Background()
	mem := cache.NewInMemoryClient()
	require.NoError(t, mem.Store(ctx, "capital do brasil", "Brasília", []float32{1.0, 0.0}, 0))

	tool, err := NewQueryCacheTool(mem, QueryCacheOptions{
		Embedder: stubEmbedder{vec: []float32{0.999, 0.01}},
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)

	reg := pkgmcp.NewInMemoryRegistry()
	require.NoError(t, reg.RegisterTool(tool))
	disp, err := internalmcp.NewDispatcher(reg, internalmcp.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)

	// 1. tools/list expõe query_cache e schema é válido para internal/validator
	listBytes, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	require.NoError(t, err)
	require.True(t, ok)
	assert.Contains(t, string(listBytes), `"name":"query_cache"`)

	// 2. Hit semântico via Embedder + threshold explícito
	hitBytes, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"query_cache","arguments":{"prompt":"qual a capital brasil","threshold":0.95}}}`))
	require.NoError(t, err)
	require.True(t, ok)
	var hitResp struct {
		Result struct {
			StructuredContent QueryCacheOutput `json:"structuredContent"`
		} `json:"result"`
		Error *jsonrpc.Error `json:"error"`
	}
	require.NoError(t, json.Unmarshal(hitBytes, &hitResp))
	require.Nil(t, hitResp.Error)
	assert.True(t, hitResp.Result.StructuredContent.Hit)
	assert.Equal(t, "Brasília", hitResp.Result.StructuredContent.CachedResponse)
	assert.InDelta(t, 0.95, hitResp.Result.StructuredContent.Threshold, 0.001)

	// 3. Miss com embedding ortogonal explícito
	missBytes, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"query_cache","arguments":{"prompt":"outro assunto","embedding":[0.0,1.0]}}}`))
	require.NoError(t, err)
	var missResp struct {
		Result struct {
			StructuredContent QueryCacheOutput `json:"structuredContent"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal(missBytes, &missResp))
	assert.False(t, missResp.Result.StructuredContent.Hit)
	assert.Empty(t, missResp.Result.StructuredContent.CachedResponse)

	// 4. Argumentos inválidos via validator e Execute direto
	for _, raw := range []string{
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"query_cache","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"query_cache","arguments":{"prompt":"ok","extra":1}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"query_cache","arguments":{"prompt":"ok","threshold":1.2}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"query_cache","arguments":{"prompt":"   "}}}`,
	} {
		out, _, err := disp.DispatchBytes(ctx, nil, []byte(raw))
		require.NoError(t, err, raw)
		assert.Contains(t, string(out), `"code":-32602`, raw)
	}
	_, err = tool.Execute(ctx, json.RawMessage(`{"prompt":"ok","embedding":[1e40]}`))
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	// 5. Concorrência com -race
	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			out, execErr := tool.Execute(ctx, json.RawMessage(`{"prompt":"capital do brasil"}`))
			assert.NoError(t, execErr)
			assert.True(t, out.(QueryCacheOutput).Hit)
		}()
	}
	wg.Wait()
}

func TestQueryCacheTool_ErrorsAndDegradation(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Timeout retorna ErrUpstreamTimeout (-32008) mesmo com DegradeOnError
	timeoutTool, err := NewQueryCacheTool(&stubCacheClient{err: context.DeadlineExceeded}, QueryCacheOptions{DegradeOnError: true, Logger: discard})
	require.NoError(t, err)
	_, err = timeoutTool.Execute(ctx, json.RawMessage(`{"prompt":"oi"}`))
	assert.ErrorIs(t, err, gwerrors.ErrUpstreamTimeout)

	// Cancelamento propaga sem mascarar
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = timeoutTool.Execute(cctx, json.RawMessage(`{"prompt":"oi"}`))
	assert.ErrorIs(t, err, context.Canceled)

	// Erro transitório do backend degrada para miss quando DegradeOnError=true e falha quando false
	backendErr := errors.New("socket indisponível")
	degradedTool, err := NewQueryCacheTool(&stubCacheClient{err: backendErr}, QueryCacheOptions{DegradeOnError: true, Logger: discard})
	require.NoError(t, err)
	out, err := degradedTool.Execute(ctx, json.RawMessage(`{"prompt":"oi"}`))
	require.NoError(t, err)
	res := out.(QueryCacheOutput)
	assert.False(t, res.Hit)
	assert.True(t, res.Degraded)

	strictTool, err := NewQueryCacheTool(&stubCacheClient{err: backendErr}, QueryCacheOptions{Logger: discard})
	require.NoError(t, err)
	_, err = strictTool.Execute(ctx, json.RawMessage(`{"prompt":"oi"}`))
	assert.ErrorIs(t, err, backendErr)

	// Falha no embedder propaga ou degrada conforme configuração
	embErr := errors.New("embedder offline")
	embTool, err := NewQueryCacheTool(&stubCacheClient{}, QueryCacheOptions{Embedder: stubEmbedder{err: embErr}, Logger: discard})
	require.NoError(t, err)
	_, err = embTool.Execute(ctx, json.RawMessage(`{"prompt":"oi"}`))
	assert.ErrorIs(t, err, embErr)

	// Client retornando (nil, nil) é tratado com segurança
	nilResTool, err := NewQueryCacheTool(&stubCacheClient{}, QueryCacheOptions{Logger: discard})
	require.NoError(t, err)
	out, err = nilResTool.Execute(ctx, json.RawMessage(`{"prompt":"oi"}`))
	require.NoError(t, err)
	assert.False(t, out.(QueryCacheOutput).Hit)
	assert.GreaterOrEqual(t, out.(QueryCacheOutput).LatencyMicros, int64(0))
}
