package session

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func msg(role domain.Role, content string) domain.ChatMessage {
	return domain.ChatMessage{Role: role, Content: content}
}

func newManager(t *testing.T, opts Options) (*Manager, *clock) {
	t.Helper()
	c := &clock{t: time.Unix(1_700_000_000, 0)}
	opts.Now = c.now
	m, err := New(opts)
	require.NoError(t, err)
	return m, c
}

func TestNewValidatesAndDefaults(t *testing.T) {
	_, err := New(Options{MaxTokens: -1})
	require.Error(t, err)
	m, err := New(Options{})
	require.NoError(t, err)
	assert.Equal(t, Options{DefaultMaxMessages, DefaultMaxTokens, DefaultMaxSessions, DefaultTTL, nil}, Options{m.opts.MaxMessages, m.opts.MaxTokens, m.opts.MaxSessions, m.opts.TTL, nil})
}

func TestValidID(t *testing.T) {
	assert.True(t, ValidID("abc-123_X.y"))
	for _, id := range []string{"", "a b", "a\nb", strings.Repeat("x", maxIDLen+1), "\xff"} {
		assert.False(t, ValidID(id), "%q", id)
	}
}

func TestAppendHistoryAndSystemIgnored(t *testing.T) {
	m, _ := newManager(t, Options{})
	require.ErrorIs(t, m.Append("bad id", msg(domain.RoleUser, "x")), ErrInvalidID)
	require.NoError(t, m.Append("s1", msg(domain.RoleSystem, "sys"), msg(domain.RoleUser, "oi"), msg(domain.RoleAssistant, "olá")))
	h := m.History("s1")
	require.Len(t, h, 2)
	assert.Equal(t, domain.RoleUser, h[0].Role)
	h[0].Content = "mutado"
	assert.Equal(t, "oi", m.History("s1")[0].Content, "History deve devolver cópia")
	assert.Nil(t, m.History("nope"))
	assert.Equal(t, 1, len(m.sessions))
}

func TestTTLExpiry(t *testing.T) {
	m, c := newManager(t, Options{TTL: time.Minute})
	require.NoError(t, m.Append("a", msg(domain.RoleUser, "1")))
	require.NoError(t, m.Append("b", msg(domain.RoleUser, "2")))
	c.t = c.t.Add(30 * time.Second)
	require.NoError(t, m.Append("b", msg(domain.RoleUser, "3"))) // renova b
	c.t = c.t.Add(40 * time.Second)
	assert.Nil(t, m.History("a"), "a expirou")
	assert.Len(t, m.History("b"), 2)
}

func TestLRUEviction(t *testing.T) {
	m, c := newManager(t, Options{MaxSessions: 2})
	for _, id := range []string{"a", "b"} {
		require.NoError(t, m.Append(id, msg(domain.RoleUser, id)))
		c.t = c.t.Add(time.Second)
	}
	require.NoError(t, m.Append("a", msg(domain.RoleUser, "again"))) // a vira a mais recente
	c.t = c.t.Add(time.Second)
	require.NoError(t, m.Append("c", msg(domain.RoleUser, "c")))
	assert.Equal(t, 2, len(m.sessions))
	assert.Nil(t, m.History("b"))
	assert.NotNil(t, m.History("a"))
}

func TestEstimateTokens(t *testing.T) {
	assert.Equal(t, 0, EstimateTokens(nil))
	assert.Equal(t, 6, EstimateTokens([]domain.ChatMessage{msg(domain.RoleUser, "oi")}))
	assert.Equal(t, 105, EstimateTokens([]domain.ChatMessage{msg(domain.RoleUser, strings.Repeat("ã", 350))}))
	tool := domain.ToolCall{Function: domain.FunctionCall{Name: "f", Arguments: strings.Repeat("a", 69)}}
	assert.Equal(t, 25, EstimateTokens([]domain.ChatMessage{{Role: domain.RoleAssistant, ToolCalls: []domain.ToolCall{tool}}}))
}

func TestFitByMessagesKeepsSystemAndLast(t *testing.T) {
	in := []domain.ChatMessage{msg(domain.RoleSystem, "s"), msg(domain.RoleUser, "1"), msg(domain.RoleAssistant, "2"), msg(domain.RoleUser, "3")}
	out, dropped := Fit(in, 0, 3)
	assert.Equal(t, 1, dropped)
	assert.Equal(t, []string{"s", "2", "3"}, contents(out))
	out, dropped = Fit(in, 0, 1)
	assert.Equal(t, 2, dropped)
	assert.Equal(t, []string{"s", "3"}, contents(out), "última mensagem sempre preservada")
	_, dropped = Fit(in, 0, 0)
	assert.Zero(t, dropped)
}

func TestFitByTokensDropsOrphanTools(t *testing.T) {
	big := strings.Repeat("x", 700) // ~205 tokens
	in := []domain.ChatMessage{
		msg(domain.RoleUser, big),
		{Role: domain.RoleAssistant, ToolCalls: []domain.ToolCall{{ID: "c1", Function: domain.FunctionCall{Name: "f", Arguments: big}}}},
		{Role: domain.RoleTool, ToolCallID: "c1", Content: "r"},
		msg(domain.RoleUser, "fim"),
	}
	out, dropped := Fit(in, 50, 0)
	assert.Equal(t, 3, dropped, "tool sem o assistant correspondente sai junto")
	assert.Equal(t, []string{"fim"}, contents(out))
	assert.LessOrEqual(t, EstimateTokens(out), 50)
}

func TestAppendAppliesWindow(t *testing.T) {
	m, _ := newManager(t, Options{MaxMessages: 3})
	for i := range 5 {
		require.NoError(t, m.Append("s", msg(domain.RoleUser, fmt.Sprint(i))))
	}
	assert.Equal(t, []string{"2", "3", "4"}, contents(m.History("s")))
}

type echoClient struct {
	mu   sync.Mutex
	seen [][]domain.ChatMessage
	err  error
}

func (e *echoClient) CreateChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.seen = append(e.seen, req.Messages)
	if e.err != nil {
		return nil, e.err
	}
	last := req.Messages[len(req.Messages)-1].Content
	return &domain.ChatCompletionResponse{Choices: []domain.Choice{{Message: &domain.ChatMessage{Content: "re:" + last}}}}, nil
}

func (e *echoClient) StreamChatCompletion(context.Context, *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	return nil, nil, errors.New("não usado")
}

func newPipeline(t *testing.T, m *Manager, c *echoClient) *pipeline.Pipeline {
	t.Helper()
	p, err := pipeline.New(c, pipeline.Options{
		Pre:  []pipeline.PreHook{{Name: "session", Fn: m.PreInterceptor()}},
		Post: []pipeline.PostHook{{Name: "session", Fn: m.PostInterceptor()}},
	})
	require.NoError(t, err)
	return p
}

func TestPipelineConversationFlow(t *testing.T) {
	m, _ := newManager(t, Options{})
	c := &echoClient{}
	p := newPipeline(t, m, c)
	ctx := WithID(context.Background(), "conv-1")
	sys := msg(domain.RoleSystem, "seja breve")

	_, err := p.CreateChatCompletion(ctx, &domain.ChatCompletionRequest{Messages: []domain.ChatMessage{sys, msg(domain.RoleUser, "a")}})
	require.NoError(t, err)
	resp, err := p.CreateChatCompletion(ctx, &domain.ChatCompletionRequest{Messages: []domain.ChatMessage{sys, msg(domain.RoleUser, "b")}})
	require.NoError(t, err)
	assert.Equal(t, "re:b", resp.Choices[0].Message.Content)
	assert.Equal(t, []string{"seja breve", "a", "re:a", "b"}, contents(c.seen[1]))
	assert.Equal(t, []string{"a", "re:a", "b", "re:b"}, contents(m.History("conv-1")))
	assert.Equal(t, domain.RoleAssistant, m.History("conv-1")[1].Role)

	// sem sessão: no-op
	_, err = p.CreateChatCompletion(context.Background(), &domain.ChatCompletionRequest{Messages: []domain.ChatMessage{msg(domain.RoleUser, "x")}})
	require.NoError(t, err)
	assert.Equal(t, []string{"x"}, contents(c.seen[2]))
	assert.Equal(t, 1, len(m.sessions))
}

func TestPipelineFailureDoesNotAdvanceHistory(t *testing.T) {
	m, _ := newManager(t, Options{})
	c := &echoClient{err: errors.New("upstream")}
	p := newPipeline(t, m, c)
	_, err := p.CreateChatCompletion(WithID(context.Background(), "s"), &domain.ChatCompletionRequest{Messages: []domain.ChatMessage{msg(domain.RoleUser, "a")}})
	require.Error(t, err)
	assert.Nil(t, m.History("s"))
}

func TestPreInterceptorWindowAndErrors(t *testing.T) {
	m, _ := newManager(t, Options{MaxTokens: 20})
	require.NoError(t, m.Append("s", msg(domain.RoleUser, strings.Repeat("h", 35)), msg(domain.RoleAssistant, "ok")))
	pre := m.PreInterceptor()

	cc := pipeline.NewCallContext(&domain.ChatCompletionRequest{Messages: []domain.ChatMessage{msg(domain.RoleUser, "novo")}})
	cc.Metadata[MetaKey] = "s"
	require.NoError(t, pre(context.Background(), cc))
	assert.Equal(t, []string{"ok", "novo"}, contents(cc.Request.Messages))
	assert.Equal(t, 1, cc.Metadata["session_dropped"])

	cc = pipeline.NewCallContext(&domain.ChatCompletionRequest{Messages: []domain.ChatMessage{msg(domain.RoleUser, strings.Repeat("z", 200))}})
	err := pre(WithID(context.Background(), "s"), cc)
	var ge *gwerrors.GatewayError
	require.ErrorAs(t, err, &ge)
	assert.Equal(t, "CONTEXT_WINDOW_EXCEEDED", ge.Code)
	assert.Equal(t, http.StatusBadRequest, ge.HTTPStatus)

	cc = pipeline.NewCallContext(&domain.ChatCompletionRequest{})
	cc.Metadata[MetaKey] = "id inválido"
	require.ErrorIs(t, pre(context.Background(), cc), ErrInvalidID)
	require.NoError(t, pre(context.Background(), nil))
}

func contents(msgs []domain.ChatMessage) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = m.Content
	}
	return out
}
