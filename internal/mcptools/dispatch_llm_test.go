package mcptools

import (
	"context"
	"encoding/json"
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
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

type stubLLMClient struct {
	resp      *domain.ChatCompletionResponse
	err       error
	streamErr error
}

func (s *stubLLMClient) CreateChatCompletion(context.Context, *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	return s.resp, s.err
}

func (s *stubLLMClient) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	if s.err != nil {
		return nil, nil, s.err
	}
	ch := make(chan domain.StreamChunk, 1)
	ec := make(chan error, 1)
	ch <- domain.StreamChunk{ID: "c1", Model: req.Model, DeltaContent: "parcial", IsLast: true, FinishReason: "stop"}
	close(ch)
	if s.streamErr != nil {
		ec <- s.streamErr
	}
	close(ec)
	return ch, ec, nil
}

func TestNewDispatchLLMTool_Validation(t *testing.T) {
	_, err := NewDispatchLLMTool(nil, DispatchLLMOptions{})
	require.Error(t, err)
	_, err = NewDispatchLLMTool(openrouter.NewMockClient(""), DispatchLLMOptions{MaxTokensCap: -1})
	require.Error(t, err)
	_, err = NewDispatchLLMTool(openrouter.NewMockClient(""), DispatchLLMOptions{MaxTokensCap: MaxDispatchTokens + 1})
	require.Error(t, err)

	tool, err := NewDispatchLLMTool(openrouter.NewMockClient(""), DispatchLLMOptions{
		AllowedModels: []string{domain.ModelDeepSeekV3},
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	assert.Equal(t, ToolDispatchLLM, tool.Name())
	assert.NotEmpty(t, tool.Description())
}

func TestDispatchLLMTool_SyncStreamValidationAndWS(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	mock := openrouter.NewMockClient("ola mundo streaming")

	tool, err := NewDispatchLLMTool(mock, DispatchLLMOptions{
		AllowedModels: []string{domain.ModelDeepSeekV3, domain.ModelQwen25},
		MaxTokensCap:  4096,
		Logger:        discard,
	})
	require.NoError(t, err)

	reg := pkgmcp.NewInMemoryRegistry()
	require.NoError(t, reg.RegisterTool(tool))
	disp, err := internalmcp.NewDispatcher(reg, internalmcp.Options{Logger: discard})
	require.NoError(t, err)

	// 1. tools/list expõe dispatch_llm e schema compila no validator
	listOut, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	require.NoError(t, err)
	require.True(t, ok)
	assert.Contains(t, string(listOut), `"name":"dispatch_llm"`)

	// 2. Execução síncrona com tools OpenRouter
	syncOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"oi"}],"temperature":0.2,"max_tokens":128,"tools":[{"type":"function","function":{"name":"sum","parameters":{"type":"object"}}}]}}}`))
	require.NoError(t, err)
	var syncResp struct {
		Result struct {
			StructuredContent DispatchLLMOutput `json:"structuredContent"`
		} `json:"result"`
		Error *jsonrpc.Error `json:"error"`
	}
	require.NoError(t, json.Unmarshal(syncOut, &syncResp))
	require.Nil(t, syncResp.Error)
	assert.Equal(t, "ola mundo streaming", syncResp.Result.StructuredContent.Content)
	assert.Equal(t, "stop", syncResp.Result.StructuredContent.FinishReason)
	assert.False(t, syncResp.Result.StructuredContent.Streamed)

	// 3. Modelo fora da allowlist retorna -32004 (ModelNotFound)
	denyOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"modelo/desconhecido","messages":[{"role":"user","content":"oi"}]}}}`))
	require.NoError(t, err)
	assert.Contains(t, string(denyOut), `"code":-32004`)

	// 4. Validações de payload via validator e Execute direto
	for _, raw := range []string{
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"deepseek/deepseek-chat","messages":[],"extra":1}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"deepseek/deepseek-chat","messages":[{"role":"system","content":"ok"}],"temperature":2.5}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"deepseek/deepseek-chat","messages":[{"role":"tool","content":"ok"}]}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"   "}]}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"oi"}],"max_tokens":5000}}}`,
	} {
		out, _, err := disp.DispatchBytes(ctx, nil, []byte(raw))
		require.NoError(t, err, raw)
		assert.Contains(t, string(out), `"code":-32602`, raw)
	}
	_, err = tool.Execute(ctx, json.RawMessage(`{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"oi"}],"temperature":1e40}`))
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	// 5. Streaming via mcpws emite notifications/llm_chunk para o Peer + resposta final agregada
	ws := mcpws.New(disp, mcpws.Options{}, discard)
	srv := httptest.NewServer(ws)
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	c, resp, err := websocket.Dial(wctx, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{Subprotocols: []string{"mcp"}})
	require.NoError(t, err)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	t.Cleanup(func() { cancel(); _ = c.CloseNow(); srv.Close(); _ = ws.Shutdown(context.Background()) })
	require.NoError(t, c.Write(wctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"qwen/qwen-2.5-72b-instruct","messages":[{"role":"user","content":"stream"}],"stream":true}}}`)))
	var seenNotif, seenResp bool
	for range 4 {
		_, msg, rerr := c.Read(wctx)
		require.NoError(t, rerr)
		s := string(msg)
		if strings.Contains(s, MethodNotificationLLMChunk) {
			seenNotif = true
		}
		if strings.Contains(s, `"streamed":true`) && strings.Contains(s, `"chunks":3`) {
			seenResp = true
		}
	}
	assert.True(t, seenNotif)
	assert.True(t, seenResp)

	// 6. Concorrência com -race
	var wg sync.WaitGroup
	wg.Add(12)
	for range 12 {
		go func() {
			defer wg.Done()
			out, execErr := tool.Execute(ctx, json.RawMessage(`{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"oi"}]}`))
			assert.NoError(t, execErr)
			assert.Equal(t, "ola mundo streaming", out.(DispatchLLMOutput).Content)
		}()
	}
	wg.Wait()
}

func TestDispatchLLMTool_ErrorsAndStreamErrors(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	req := json.RawMessage(`{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"oi"}]}`)
	streamReq := json.RawMessage(`{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"oi"}],"stream":true}`)

	// Timeout -> ErrUpstreamTimeout (-32008)
	tTool, err := NewDispatchLLMTool(&stubLLMClient{err: context.DeadlineExceeded}, DispatchLLMOptions{Logger: discard})
	require.NoError(t, err)
	_, err = tTool.Execute(ctx, req)
	assert.ErrorIs(t, err, gwerrors.ErrUpstreamTimeout)

	// Cancelamento
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = tTool.Execute(cctx, req)
	assert.ErrorIs(t, err, context.Canceled)

	// Rate limit preservado para mapeamento -32005
	rlTool, err := NewDispatchLLMTool(&stubLLMClient{err: gwerrors.NewRateLimitError(nil)}, DispatchLLMOptions{Logger: discard})
	require.NoError(t, err)
	_, err = rlTool.Execute(ctx, req)
	assert.ErrorIs(t, err, gwerrors.ErrRateLimited)

	// Resposta upstream vazia/nil
	emptyTool, err := NewDispatchLLMTool(&stubLLMClient{}, DispatchLLMOptions{Logger: discard})
	require.NoError(t, err)
	_, err = emptyTool.Execute(ctx, req)
	require.Error(t, err)

	// Erro durante o canal de stream
	seTool, err := NewDispatchLLMTool(&stubLLMClient{streamErr: context.DeadlineExceeded}, DispatchLLMOptions{Logger: discard})
	require.NoError(t, err)
	_, err = seTool.Execute(ctx, streamReq)
	assert.ErrorIs(t, err, gwerrors.ErrUpstreamTimeout)
}
