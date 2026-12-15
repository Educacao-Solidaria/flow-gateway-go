package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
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

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/logger"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpws"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type stubItem struct {
	name, uri string
	schema    map[string]any
	fn        func(context.Context, json.RawMessage) (any, error)
	data      []byte
}

func (s *stubItem) Name() string                                                { return s.name }
func (s *stubItem) Description() string                                         { return s.name }
func (s *stubItem) InputSchema() map[string]any                                 { return s.schema }
func (s *stubItem) Execute(ctx context.Context, a json.RawMessage) (any, error) { return s.fn(ctx, a) }
func (s *stubItem) URI() string                                                 { return s.uri }
func (s *stubItem) MimeType() string                                            { return "application/octet-stream" }
func (s *stubItem) Read(context.Context) ([]byte, error)                        { return s.data, nil }
func (s *stubItem) Arguments() []pkgmcp.PromptArgument {
	return []pkgmcp.PromptArgument{{Name: "topic", Required: true}}
}
func (s *stubItem) Format(_ context.Context, a map[string]string) (string, error) {
	return "tema: " + a["topic"], nil
}
func TestParseAndDispatch(t *testing.T) {
	req, err := ParseMessage([]byte(`{"jsonrpc":"2.0","id":"r1","method":"tools/call","params":{"name":"zeta"}}`))
	require.NoError(t, err)
	assert.False(t, req.IsNotification())
	notif, err := ParseMessage([]byte(`{"jsonrpc":"2.0","id":null,"method":"notifications/initialized"}`))
	require.NoError(t, err)
	assert.True(t, notif.IsNotification())
	_, err = NewDispatcher(nil, Options{})
	require.Error(t, err)
	reg := pkgmcp.NewInMemoryRegistry()
	_ = reg.RegisterTool(&stubItem{
		name: "zeta", schema: map[string]any{"type": "object", "properties": map[string]any{"q": map[string]any{"type": "string"}}, "required": []string{"q"}},
		fn: func(ctx context.Context, args json.RawMessage) (any, error) {
			if p, ok := PeerFromContext(ctx); ok {
				_ = p.Notify(ctx, "notifications/progress", map[string]int{"progress": 50})
			}
			for k, e := range map[string]error{`"rate"`: gwerrors.NewRateLimitError(nil), `"fail"`: errors.New("falha tool")} {
				if strings.Contains(string(args), k) {
					return nil, e
				}
			}
			return map[string]string{"echo": "oi"}, nil
		},
	})
	_ = reg.RegisterTool(&stubItem{name: "alpha", schema: map[string]any{"type": "object", "oneOf": []any{}}})
	_ = reg.RegisterResource(&stubItem{name: "bin", uri: "status://bin", data: []byte{0xff, 0x00}})
	_ = reg.RegisterPrompt(&stubItem{name: "p1"})
	d, err := NewDispatcher(reg, Options{Instructions: "inst", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	require.NoError(t, d.RegisterMethod("boom", func(context.Context, json.RawMessage) (any, error) { panic("boom") }))

	ctx := context.Background()
	_, hasResp, err := d.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
	require.NoError(t, err)
	assert.False(t, hasResp)
	for _, tc := range []struct {
		req, sub string
		code     int
	}{
		{`{"jsonrpc":"2.0",`, `"id":null`, jsonrpc.CodeParseError},
		{`[{"jsonrpc":"2.0","id":1,"method":"ping"}]`, `"id":null`, jsonrpc.CodeInvalidRequest},
		{`{"jsonrpc":"2.0","id":true,"method":"ping"}`, `"id":null`, jsonrpc.CodeInvalidRequest},
		{`{"jsonrpc":"1.0","id":7,"method":"ping"}`, `"id":7`, jsonrpc.CodeInvalidRequest},
		{`{"jsonrpc":"2.0","id":9,"method":"ping","params":"bad"}`, `"id":9`, jsonrpc.CodeInvalidRequest},
		{`{"jsonrpc":"2.0","id":1,"method":"ping"}`, "{}", 0},
		{`{"jsonrpc":"2.0","id":2,"method":"initialize"}`, DefaultProtocolVersion, 0},
		{`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`, `"name":"alpha"`, 0},
		{`{"jsonrpc":"2.0","id":4,"method":"resources/list"}`, `"uri":"status://bin"`, 0},
		{`{"jsonrpc":"2.0","id":5,"method":"resources/read","params":{"uri":"status://bin"}}`, base64.StdEncoding.EncodeToString([]byte{0xff, 0x00}), 0},
		{`{"jsonrpc":"2.0","id":6,"method":"resources/read","params":{"uri":"nope"}}`, "", pkgmcp.CodeResourceNotFound},
		{`{"jsonrpc":"2.0","id":7,"method":"prompts/list"}`, `"name":"p1"`, 0},
		{`{"jsonrpc":"2.0","id":8,"method":"prompts/get","params":{"name":"p1","arguments":{"topic":"go"}}}`, "tema: go", 0},
		{`{"jsonrpc":"2.0","id":9,"method":"prompts/get","params":{"name":"p1"}}`, "", jsonrpc.CodeInvalidParams},
		{`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"zeta","arguments":{"q":"oi"}}}`, `"echo":"oi"`, 0},
		{`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"zeta","arguments":{}}}`, "", jsonrpc.CodeInvalidParams},
		{`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"alpha","arguments":{}}}`, "", jsonrpc.CodeInternalError},
		{`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"missing"}}`, "", pkgmcp.CodeToolNotFound},
		{`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"zeta","arguments":{"q":"fail"}}}`, "", pkgmcp.CodeToolExecFailed},
		{`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"zeta","arguments":{"q":"rate"}}}`, "", -32005},
		{`{"jsonrpc":"2.0","id":16,"method":"unknown"}`, "", jsonrpc.CodeMethodNotFound},
		{`{"jsonrpc":"2.0","id":17,"method":"boom"}`, "", jsonrpc.CodeInternalError},
	} {
		out, ok, err := d.DispatchBytes(ctx, nil, []byte(tc.req))
		require.NoError(t, err, tc.req)
		require.True(t, ok, tc.req)
		assert.Contains(t, string(out), tc.sub, tc.req)
		if tc.code == 0 {
			assert.NotContains(t, string(out), `"error"`, tc.req)
		} else {
			assert.Contains(t, string(out), fmt.Sprintf(`"code":%d`, tc.code), tc.req)
		}
	}

	me := msgErr(nil, -32600, "inv")
	assert.True(t, strings.Contains(me.Error(), "inv") && errors.As(me, new(*jsonrpc.Error)))
	assert.Equal(t, jsonrpc.CodeInvalidRequest, d.Dispatch(ctx, nil, nil).Error.Code)
	assert.Equal(t, jsonrpc.CodeInternalError, ErrorResponse(nil, errors.New("x")).Error.Code)
	assert.Equal(t, jsonrpc.CodeInvalidParams, ErrorResponse(nil, rpcErr(jsonrpc.CodeInvalidParams, "p")).Error.Code)
	ws := mcpws.New(d, mcpws.Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(ws)
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	c, resp, err := websocket.Dial(wctx, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{Subprotocols: []string{"mcp"}})
	require.NoError(t, err)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	t.Cleanup(func() { cancel(); _ = c.CloseNow(); srv.Close(); _ = ws.Shutdown(context.Background()) })
	require.NoError(t, c.Write(wctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"zeta","arguments":{"q":"ws"}}}`)))
	_, m1, e1 := c.Read(wctx)
	_, m2, e2 := c.Read(wctx)
	require.NoError(t, errors.Join(e1, e2))
	assert.Contains(t, string(m1)+string(m2), `"notifications/progress"`)
	assert.Contains(t, string(m1)+string(m2), `"echo":"oi"`)
	var wg sync.WaitGroup
	wg.Add(20)
	for i := range 20 {
		go func(n int) {
			defer wg.Done()
			id := jsonrpc.NewIntID(int64(n))
			assert.Nil(t, d.Dispatch(wctx, nil, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &id, Method: MethodPing}).Error)
		}(i)
	}
	wg.Wait()
}

func TestDispatchPropagatesMCPMetaTraceContext(t *testing.T) {
	d, err := NewDispatcher(pkgmcp.NewInMemoryRegistry(), Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)

	var seenSC tracing.SpanContext
	var seenReqID string
	require.NoError(t, d.RegisterMethod("x/trace", func(ctx context.Context, _ json.RawMessage) (any, error) {
		seenSC, _ = tracing.FromContext(ctx)
		seenReqID = logger.TraceID(ctx)
		return map[string]bool{"ok": true}, nil
	}))

	sc := tracing.New()
	sc.State = "gw=1"
	params, err := tracing.InjectMCPParams(tracing.WithContext(context.Background(), sc), json.RawMessage(`{"k":"v"}`), "req-mcp-1")
	require.NoError(t, err)

	id := jsonrpc.NewIntID(99)
	resp := d.Dispatch(context.Background(), nil, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &id, Method: "x/trace", Params: params})
	require.Nil(t, resp.Error)
	assert.Equal(t, sc.TraceID, seenSC.TraceID)
	assert.NotEqual(t, sc.SpanID, seenSC.SpanID)
	assert.Equal(t, "gw=1", seenSC.State)
	assert.Equal(t, "req-mcp-1", seenReqID)
}
