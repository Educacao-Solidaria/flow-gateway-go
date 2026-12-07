package mcp

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpws"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type testPeer struct{ id string }

func (testPeer) Notify(context.Context, string, any) error { return nil }

func TestNegotiateVersionAndCapabilities(t *testing.T) {
	v, err := NegotiateVersion("", nil, false)
	require.NoError(t, err)
	assert.Equal(t, DefaultProtocolVersion, v)

	v, err = NegotiateVersion(ProtocolVersion20241105, SupportedProtocolVersions, false)
	require.NoError(t, err)
	assert.Equal(t, ProtocolVersion20241105, v)

	v, err = NegotiateVersion("2099-01-01", SupportedProtocolVersions, false)
	require.NoError(t, err)
	assert.Equal(t, DefaultProtocolVersion, v)

	for _, bad := range []string{"", "2099-01-01"} {
		_, err = NegotiateVersion(bad, SupportedProtocolVersions, true)
		var re *jsonrpc.Error
		require.ErrorAs(t, err, &re)
		assert.Equal(t, jsonrpc.CodeInvalidParams, re.Code)
	}

	reg := pkgmcp.NewInMemoryRegistry()
	_ = reg.RegisterTool(&stubItem{name: "echo", schema: map[string]any{"type": "object"}})
	caps := ServerCapabilities{
		Tools:        &ListCapability{ListChanged: false},
		Resources:    &ResourcesCapability{Subscribe: true, ListChanged: true},
		Prompts:      &ListCapability{ListChanged: true},
		Logging:      map[string]any{},
		Experimental: map[string]any{"streaming": map[string]any{"sseMux": true}},
	}
	d, err := NewDispatcher(reg, Options{
		ProtocolVersion:       DefaultProtocolVersion,
		SupportedVersions:     []string{ProtocolVersion20241105},
		Capabilities:          &caps,
		ServerName:            "gateway-test",
		ServerVersion:         "1.2.3",
		Instructions:          "use tools/list",
		StrictProtocolVersion: true,
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)

	ctx := context.Background()
	out, ok, err := d.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{"roots":{"listChanged":true},"sampling":{}},"clientInfo":{"name":"agent-studio-ts","version":"0.1.0"}}}`))
	require.NoError(t, err)
	require.True(t, ok)

	var resp struct {
		Result InitializeResult `json:"result"`
		Error  *jsonrpc.Error   `json:"error"`
	}
	require.NoError(t, json.Unmarshal(out, &resp))
	require.Nil(t, resp.Error)
	assert.Equal(t, ProtocolVersion20241105, resp.Result.ProtocolVersion)
	assert.Equal(t, "gateway-test", resp.Result.ServerInfo.Name)
	assert.Equal(t, "1.2.3", resp.Result.ServerInfo.Version)
	assert.True(t, resp.Result.Capabilities.Resources.Subscribe)
	assert.NotNil(t, resp.Result.Capabilities.Experimental["streaming"])

	sess, exists := d.Session(nil)
	require.True(t, exists)
	assert.Equal(t, PhaseInitializing, sess.Phase)
	assert.Equal(t, "agent-studio-ts", sess.ClientInfo.Name)
	assert.True(t, sess.ClientCapabilities.Roots.ListChanged)
	// Cópia defensiva de Session não altera o estado interno
	sess.ClientInfo.Name = "mutated"
	sess2, _ := d.Session(nil)
	assert.Equal(t, "agent-studio-ts", sess2.ClientInfo.Name)

	// Rejeita protocolVersion vazio, inválido ou não suportado em modo estrito
	for _, payload := range []string{
		`{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":""}}`,
		`{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":123}}`,
		`{"jsonrpc":"2.0","id":4,"method":"initialize","params":{"protocolVersion":"2099-01-01"}}`,
		`{"jsonrpc":"2.0","id":5,"method":"initialize","params":{"clientInfo":{"name":"` + strings.Repeat("a", 257) + `","version":"1"}}}`,
	} {
		out, _, err := d.DispatchBytes(ctx, nil, []byte(payload))
		require.NoError(t, err)
		assert.Contains(t, string(out), `"code":-32602`, payload)
	}
}

func TestHandshakeLifecycleAndWebSocketCleanup(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })

	reg := pkgmcp.NewInMemoryRegistry()
	_ = reg.RegisterTool(&stubItem{
		name:   "t1",
		schema: map[string]any{"type": "object"},
		fn:     func(context.Context, json.RawMessage) (any, error) { return "ok", nil },
	})
	d, err := NewDispatcher(reg, Options{
		RequireHandshake: true,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)

	p1, p2 := &testPeer{id: "p1"}, &testPeer{id: "p2"}
	ctx := context.Background()

	// Ping é permitido antes do initialize; tools/list é recusado antes de notifications/initialized
	idPing := jsonrpc.NewIntID(1)
	assert.Nil(t, d.Dispatch(ctx, p1, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &idPing, Method: MethodPing}).Error)
	idList := jsonrpc.NewIntID(2)
	rPre := d.Dispatch(ctx, p1, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &idList, Method: MethodToolsList})
	require.NotNil(t, rPre.Error)
	assert.Equal(t, jsonrpc.CodeInvalidRequest, rPre.Error.Code)
	// Notificação fora de hora é ignorada silenciosamente
	assert.Nil(t, d.Dispatch(ctx, p1, &jsonrpc.Request{JSONRPC: jsonrpc.Version, Method: "notifications/progress"}))

	// p1 completa initialize -> notifications/initialized; p2 segue não inicializado
	_, ok, err := d.DispatchBytes(ctx, p1, []byte(`{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"studio","version":"0.1.0"}}}`))
	require.NoError(t, err)
	require.True(t, ok)
	rMid := d.Dispatch(ctx, p1, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &idList, Method: MethodToolsList})
	require.NotNil(t, rMid.Error)
	_, hasResp, err := d.DispatchBytes(ctx, p1, []byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
	require.NoError(t, err)
	assert.False(t, hasResp)

	s1, exists := d.Session(p1)
	require.True(t, exists)
	assert.Equal(t, PhaseInitialized, s1.Phase)
	assert.False(t, s1.InitializedAt.IsZero())
	assert.Nil(t, d.Dispatch(ctx, p1, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &idList, Method: MethodToolsList}).Error)
	// Re-initialize na mesma sessão já inicializada é recusado
	outDup, _, err := d.DispatchBytes(ctx, p1, []byte(`{"jsonrpc":"2.0","id":4,"method":"initialize"}`))
	require.NoError(t, err)
	assert.Contains(t, string(outDup), `"code":-32600`)
	// p2 permanece isolado e bloqueado até se inicializar
	assert.Equal(t, jsonrpc.CodeInvalidRequest, d.Dispatch(ctx, p2, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &idList, Method: MethodToolsList}).Error.Code)
	d.RemoveSession(p1)

	// Fluxo completo sobre mcpws + limpeza automática de sessão ao desconectar
	ws := mcpws.New(d, mcpws.Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(ws)
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	c, resp, err := websocket.Dial(wctx, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{Subprotocols: []string{"mcp"}})
	require.NoError(t, err)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	require.NoError(t, c.Write(wctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":10,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`)))
	_, msg, err := c.Read(wctx)
	require.NoError(t, err)
	assert.Contains(t, string(msg), `"protocolVersion":"2025-03-26"`)
	require.NoError(t, c.Write(wctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)))
	require.NoError(t, c.Write(wctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":11,"method":"tools/list"}`)))
	_, msg, err = c.Read(wctx)
	require.NoError(t, err)
	assert.Contains(t, string(msg), `"name":"t1"`)
	_ = c.Close(websocket.StatusNormalClosure, "bye")
	cancel()
	require.NoError(t, ws.Shutdown(context.Background()))
	srv.Close()
	d.sessions.mu.RLock()
	remaining := len(d.sessions.byID)
	d.sessions.mu.RUnlock()
	assert.Zero(t, remaining)
}
