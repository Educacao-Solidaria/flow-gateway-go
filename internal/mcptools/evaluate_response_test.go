package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	internalmcp "github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpws"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/workerpool"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/pool"
)

type stubEvalClient struct {
	mu      sync.Mutex
	calls   []EvalRequest
	res     *EvalResult
	err     error
	started chan struct{}
	wait    <-chan struct{}
}

func (s *stubEvalClient) Evaluate(ctx context.Context, req EvalRequest) (*EvalResult, error) {
	if s.started != nil {
		select {
		case s.started <- struct{}{}:
		default:
		}
	}
	if s.wait != nil {
		select {
		case <-s.wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	s.calls = append(s.calls, req)
	s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	return s.res, nil
}

func TestNewEvaluateResponseTool_Validation(t *testing.T) {
	_, err := NewEvaluateResponseTool(nil, EvaluateResponseOptions{})
	require.Error(t, err)
	_, err = NewEvaluateResponseTool(&stubEvalClient{}, EvaluateResponseOptions{Timeout: -time.Second})
	require.Error(t, err)

	tool, err := NewEvaluateResponseTool(&stubEvalClient{}, EvaluateResponseOptions{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	defer tool.Close()
	assert.Equal(t, ToolEvaluateResponse, tool.Name())
	assert.NotEmpty(t, tool.Description())
}

func TestEvaluateResponseTool_AsyncWSAndSyncIntegration(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := &stubEvalClient{
		res: &EvalResult{
			Metrics:      []EvalMetric{{Name: "faithfulness", Score: 0.96, Passed: true}},
			OverallScore: 0.96,
			PassedAll:    true,
		},
	}
	wp := workerpool.New(pool.Config{Workers: 2, QueueCapacity: 8}, discard)
	t.Cleanup(wp.Stop)

	tool, err := NewEvaluateResponseTool(client, EvaluateResponseOptions{Pool: wp, Logger: discard})
	require.NoError(t, err)

	reg := pkgmcp.NewInMemoryRegistry()
	require.NoError(t, reg.RegisterTool(tool))
	disp, err := internalmcp.NewDispatcher(reg, internalmcp.Options{Logger: discard})
	require.NoError(t, err)

	listOut, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	require.NoError(t, err)
	require.True(t, ok)
	assert.Contains(t, string(listOut), `"name":"evaluate_response"`)

	syncOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"evaluate_response","arguments":{"query":"q","response":"r","contexts":["c1"],"async":false}}}`))
	require.NoError(t, err)
	var syncResp struct {
		Result struct {
			StructuredContent EvaluateResponseOutput `json:"structuredContent"`
		} `json:"result"`
		Error *jsonrpc.Error `json:"error"`
	}
	require.NoError(t, json.Unmarshal(syncOut, &syncResp))
	require.Nil(t, syncResp.Error)
	assert.Equal(t, "completed", syncResp.Result.StructuredContent.Status)
	require.NotNil(t, syncResp.Result.StructuredContent.Result)
	assert.True(t, syncResp.Result.StructuredContent.Result.PassedAll)

	for _, raw := range []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"evaluate_response","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"evaluate_response","arguments":{"query":"q","response":"r","contexts":[]}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"evaluate_response","arguments":{"query":"q","response":"r","contexts":["  "]}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"evaluate_response","arguments":{"query":"q","response":"r","contexts":["c"],"extra":1}}}`,
	} {
		out, _, derr := disp.DispatchBytes(ctx, nil, []byte(raw))
		require.NoError(t, derr, raw)
		assert.Contains(t, string(out), `"code":-32602`, raw)
	}

	ws := mcpws.New(disp, mcpws.Options{}, discard)
	srv := httptest.NewServer(ws)
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	c, resp, err := websocket.Dial(wctx, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{Subprotocols: []string{"mcp"}})
	require.NoError(t, err)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	t.Cleanup(func() { cancel(); _ = c.CloseNow(); srv.Close(); _ = ws.Shutdown(context.Background()) })

	require.NoError(t, c.Write(wctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"evaluate_response","arguments":{"query":"q","response":"r","contexts":["c1"],"ground_truth":"gt"}}}`)))
	_, m1, e1 := c.Read(wctx)
	_, m2, e2 := c.Read(wctx)
	require.NoError(t, errors.Join(e1, e2))
	joined := string(m1) + "\n" + string(m2)
	assert.Contains(t, joined, `"status":"queued"`)
	assert.Contains(t, joined, MethodNotificationEvalCompleted)
	assert.Contains(t, joined, `"passed_all":true`)
}

func TestEvaluateResponseTool_QueueFullFailuresAndConcurrency(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	started := make(chan struct{}, 1)
	blocker := make(chan struct{})
	fullPool := workerpool.New(pool.Config{Workers: 1, QueueCapacity: 1}, discard)
	t.Cleanup(func() { close(blocker); fullPool.Stop() })
	blockingTool, err := NewEvaluateResponseTool(&stubEvalClient{started: started, wait: blocker}, EvaluateResponseOptions{Pool: fullPool, Logger: discard})
	require.NoError(t, err)
	arg := json.RawMessage(`{"query":"q","response":"r","contexts":["c"]}`)
	_, err = blockingTool.Execute(ctx, arg) // ocupa o worker
	require.NoError(t, err)
	<-started
	_, err = blockingTool.Execute(ctx, arg) // ocupa a fila de capacidade 1
	require.NoError(t, err)
	_, err = blockingTool.Execute(ctx, arg) // estoura a fila
	assert.ErrorIs(t, err, gwerrors.ErrRateLimited)

	// 2. Timeout / cancelamento / erro em modo síncrono
	tTool, err := NewEvaluateResponseTool(&stubEvalClient{err: context.DeadlineExceeded}, EvaluateResponseOptions{Logger: discard})
	require.NoError(t, err)
	defer tTool.Close()
	syncArg := json.RawMessage(`{"query":"q","response":"r","contexts":["c"],"async":false}`)
	_, err = tTool.Execute(ctx, syncArg)
	assert.ErrorIs(t, err, gwerrors.ErrUpstreamTimeout)

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = tTool.Execute(cctx, syncArg)
	assert.ErrorIs(t, err, context.Canceled)

	// 3. Concorrência com -race (async e sync compartilhando mesmo *EvalResult sem mutação)
	sharedRes := &EvalResult{OverallScore: 0.9, PassedAll: true}
	okTool, err := NewEvaluateResponseTool(&stubEvalClient{res: sharedRes}, EvaluateResponseOptions{Logger: discard})
	require.NoError(t, err)
	defer okTool.Close()
	var wg sync.WaitGroup
	wg.Add(16)
	for i := range 16 {
		go func(idx int) {
			defer wg.Done()
			payload := arg
			if idx%2 == 0 {
				payload = syncArg
			}
			out, e := okTool.Execute(ctx, payload)
			assert.NoError(t, e)
			res := out.(EvaluateResponseOutput)
			assert.True(t, res.Accepted)
			if res.Result != nil {
				assert.Equal(t, res.EvaluationID, res.Result.EvaluationID)
			}
		}(i)
	}
	wg.Wait()
	assert.Empty(t, sharedRes.EvaluationID)
}
