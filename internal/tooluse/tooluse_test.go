package tooluse

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type fakeLLM struct {
	reqs   [][]domain.ChatMessage
	create func(context.Context, *domain.ChatCompletionRequest, int) (*domain.ChatCompletionResponse, error)
	stream func(context.Context, *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error)
}

func (f *fakeLLM) CreateChatCompletion(ctx context.Context, r *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	f.reqs = append(f.reqs, r.Messages)
	return f.create(ctx, r, len(f.reqs))
}
func (f *fakeLLM) StreamChatCompletion(ctx context.Context, r *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	return f.stream(ctx, r)
}

type mockTool struct {
	name string
	fn   func(context.Context, json.RawMessage) (any, error)
}

func (m mockTool) Name() string                                              { return m.name }
func (m mockTool) Description() string                                       { return m.name }
func (m mockTool) Execute(c context.Context, a json.RawMessage) (any, error) { return m.fn(c, a) }
func (m mockTool) InputSchema() map[string]any {
	return map[string]any{"type": "object", "required": []string{"q"}, "properties": map[string]any{"q": map[string]any{"type": "string"}}}
}
func reqMsg(m string) *domain.ChatCompletionRequest {
	return &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: m}}}
}

func TestAssemblerAndLimits(t *testing.T) {
	a, bad := NewAssembler(2, 32), NewAssembler(2, 64)
	e1, err1 := a.Feed([]domain.ToolCallDelta{{Index: 1, ID: "c2", Function: domain.FunctionCall{Name: "b"}}})
	e2, err2 := a.Feed([]domain.ToolCallDelta{{Index: 0, ID: "c1", Type: "function", Function: domain.FunctionCall{Name: "a", Arguments: `{"x":`}}, {Index: 0, Function: domain.FunctionCall{Arguments: `1}`}}})
	calls, err3 := a.Build()
	_, _ = bad.Feed([]domain.ToolCallDelta{{Index: 0, ID: "c1", Function: domain.FunctionCall{Name: "a", Arguments: `{"x":`}}})
	_, berr := bad.Build()
	_, cerr := bad.Feed([]domain.ToolCallDelta{{Index: 0, ID: "c9"}})
	require.True(t, err1 == nil && err2 == nil && err3 == nil && len(e1) == 1 && len(e2) == 2 && e2[1].ID == "c1" && calls[0].Function.Arguments == `{"x":1}` && calls[1].Function.Arguments == `{}` && errors.Is(berr, ErrInvalidToolCall) && errors.Is(cerr, ErrInvalidToolCall))
	for _, d := range [][]domain.ToolCallDelta{{{Index: -1}}, {{Index: 0, Type: "bad"}}, {{Index: 2, ID: "x"}}, {{Index: 0, ID: "c1", Function: domain.FunctionCall{Name: "a", Arguments: strings.Repeat("x", 40)}}}} {
		_, err := NewAssembler(2, 32).Feed(d)
		assert.Error(t, err)
	}
}

func TestCreateLoopMCPValidationRedactionAndGuards(t *testing.T) {
	reg := pkgmcp.NewInMemoryRegistry()
	_ = reg.RegisterTool(mockTool{"search", func(_ context.Context, a json.RawMessage) (any, error) {
		return map[string]string{"hit": string(a), "leak": "Authorization: Bearer sk-or-secret999 X-Api-Key=key_abcd1234"}, nil
	}})
	_ = reg.RegisterTool(mockTool{"fail", func(context.Context, json.RawMessage) (any, error) {
		return nil, errors.New("cookie=sess_secret123 sk-or-abc987")
	}})
	toolResp := func(calls ...domain.ToolCall) *domain.ChatCompletionResponse {
		return &domain.ChatCompletionResponse{Choices: []domain.Choice{{FinishReason: "tool_calls", Message: &domain.ChatMessage{Role: domain.RoleAssistant, ToolCalls: calls}}}}
	}
	llm := &fakeLLM{create: func(_ context.Context, r *domain.ChatCompletionRequest, n int) (*domain.ChatCompletionResponse, error) {
		if n == 1 {
			assert.Len(t, r.Tools, 2)
			return toolResp(domain.ToolCall{ID: "t1", Function: domain.FunctionCall{Name: "search", Arguments: `{"q":"go"}`}}, domain.ToolCall{ID: "t2", Function: domain.FunctionCall{Name: "fail", Arguments: `{"q":"err"}`}}), nil
		}
		return &domain.ChatCompletionResponse{Choices: []domain.Choice{{FinishReason: "stop", Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "ok"}}}}, nil
	}}
	c, cerr := New(llm, Options{Registry: reg, AutoDiscoverTools: true})
	resp, err := c.CreateChatCompletion(context.Background(), reqMsg("oi"))
	require.True(t, cerr == nil && err == nil && resp.Choices[0].Message.Content == "ok" && len(llm.reqs[1]) == 4 &&
		strings.Contains(llm.reqs[1][2].Content, "[REDACTED:TOKEN]") && !strings.Contains(llm.reqs[1][2].Content, "sk-or-secret999") && !strings.Contains(llm.reqs[1][2].Content, "key_abcd1234") &&
		strings.Contains(llm.reqs[1][3].Content, "[REDACTED:TOKEN]") && !strings.Contains(llm.reqs[1][3].Content, "sess_secret123"))
	guard := func(it, capMax int, calls ...domain.ToolCall) error {
		f := &fakeLLM{create: func(context.Context, *domain.ChatCompletionRequest, int) (*domain.ChatCompletionResponse, error) {
			return toolResp(calls...), nil
		}}
		gc, _ := New(f, Options{Registry: reg, AllowedTools: []string{"search"}, FailOnToolError: true, MaxIterations: it, MaxToolCalls: capMax})
		_, gerr := gc.CreateChatCompletion(context.Background(), reqMsg("g"))
		return gerr
	}
	t1 := domain.ToolCall{ID: "t1", Function: domain.FunctionCall{Name: "search", Arguments: `{"q":"1"}`}}
	assert.True(t, errors.Is(guard(4, 4, domain.ToolCall{ID: "t1", Function: domain.FunctionCall{Name: "evil", Arguments: `{}`}}), ErrToolNotAllowed) &&
		errors.Is(guard(4, 4, domain.ToolCall{ID: "t1", Function: domain.FunctionCall{Name: "search", Arguments: `{}`}}), gwerrors.ErrInvalidPayload) &&
		errors.Is(guard(1, 4, t1), ErrMaxIterations) && errors.Is(guard(4, 1, t1, t1), ErrToolQuotaExceeded))
}

func TestStreamLoopSSEAssemblyCancelAndRace(t *testing.T) {
	defer func(b int) { testutil.NoGoroutineLeak(t, b) }(runtime.NumGoroutine())
	var emitted, execCalls atomic.Int32
	llm := &fakeLLM{stream: func(ctx context.Context, r *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
		if len(r.Messages) == 1 {
			ch, errs := sse.Decode(ctx, io.NopCloser(strings.NewReader("data: "+`{"id":"s1","model":"m","choices":[{"delta":{"content":"Buscando ","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"calc","arguments":"{\"x\":"}}]}}]}`+"\n\ndata: "+`{"id":"s1","model":"m","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"2}"}}]}}]}`+"\n\ndata: "+`{"id":"s1","model":"m","choices":[{"delta":{},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")), 4096)
			return ch, errs, nil
		}
		ch := make(chan domain.StreamChunk, 1)
		ch <- domain.StreamChunk{ID: "s2", Model: "m", DeltaContent: "4", FinishReason: "stop", IsLast: true}
		close(ch)
		return ch, nil, nil
	}}
	log, _ := testutil.NewLogger(t)
	c, cerr := New(llm, Options{AllowedTools: []string{"calc"}, Logger: log, Executor: func(context.Context, domain.ToolCall) (string, error) { execCalls.Add(1); return `{"res":4}`, nil }, OnToolCall: func(context.Context, domain.StreamToolCall) { emitted.Add(1) }})
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, canErr := c.StreamChatCompletion(cctx, reqMsg("x"))
	require.True(t, cerr == nil && errors.Is(canErr, context.Canceled))
	var wg sync.WaitGroup
	wg.Add(8)
	for range 8 {
		go func() {
			defer wg.Done()
			sc, se, ser := c.StreamChatCompletion(context.Background(), reqMsg("r"))
			c1, c2, c3 := <-sc, <-sc, <-sc
			assert.True(t, ser == nil && c1.DeltaContent+c2.DeltaContent == "Buscando 4" && c2.IsLast && c3.DeltaContent == "" && <-se == nil)
		}()
	}
	wg.Wait()
	assert.True(t, execCalls.Load() == 8 && emitted.Load() == 16)
}
