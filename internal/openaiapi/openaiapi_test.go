package openaiapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachepipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/workflow"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

// fakeLLM devolve conteúdo fixo, tool_calls no stream e erros configuráveis.
type fakeLLM struct {
	calls               atomic.Int32
	createErr, startErr error
	midErr              error
}

func (f *fakeLLM) CreateChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	f.calls.Add(1)
	if f.createErr != nil {
		return nil, f.createErr
	}
	return &domain.ChatCompletionResponse{Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "ola " + req.Model}}}}, nil
}

func (f *fakeLLM) StreamChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	f.calls.Add(1)
	if f.startErr != nil {
		return nil, nil, f.startErr
	}
	ch, errs := make(chan domain.StreamChunk, 3), make(chan error, 1)
	ch <- domain.StreamChunk{Model: req.Model, DeltaContent: "ola "}
	ch <- domain.StreamChunk{Model: req.Model, ToolCalls: []domain.ToolCallDelta{{Index: 0, ID: "call_1", Type: "function", Function: domain.FunctionCall{Name: "busca", Arguments: `{"q":1}`}}}}
	ch <- domain.StreamChunk{Model: req.Model, DeltaContent: "mundo", FinishReason: "stop", IsLast: true}
	close(ch)
	if f.midErr != nil {
		errs <- f.midErr
	}
	close(errs)
	return ch, errs, nil
}

func newServer(t *testing.T, llm *fakeLLM) *httptest.Server {
	t.Helper()
	wf, err := workflow.New(workflow.Options{LLM: llm, Cache: &cachepipeline.Options{Client: cache.NewInMemoryClient(), StoreSyncOnMiss: true}})
	require.NoError(t, err)
	h, err := New(wf, Options{MaxBodyBytes: 4 << 10})
	require.NoError(t, err)
	mux := &muxRegistrar{ServeMux: http.NewServeMux()}
	Register(mux, h, wf.HTTPMiddleware())
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

type muxRegistrar struct{ *http.ServeMux }

func (m *muxRegistrar) Handle(method, pattern string, h http.Handler) {
	m.ServeMux.Handle(method+" "+pattern, h)
}

type reply struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

func post(t *testing.T, srv *httptest.Server, body string, hdr ...string) reply {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+Path, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(hdr); i += 2 {
		if hdr[i+1] != "" {
			req.Header.Set(hdr[i], hdr[i+1])
		}
	}
	resp, err := srv.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return reply{StatusCode: resp.StatusCode, Header: resp.Header, Body: b}
}

func decodeErr(t *testing.T, r reply) ErrorDetail {
	var eb ErrorBody
	require.NoError(t, json.Unmarshal(r.Body, &eb))
	return eb.Error
}

// sseData devolve os payloads das linhas "data:" na ordem recebida.
func sseData(r reply) (out []string) {
	for _, line := range strings.Split(string(r.Body), "\n") {
		if v, ok := strings.CutPrefix(line, "data: "); ok {
			out = append(out, v)
		}
	}
	return out
}

const chatBody = `{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"oi"}],"temperature":0.2,"user":"sdk-extra-field"}`

func TestNonStreamOpenAIShapeAndCacheHit(t *testing.T) {
	llm := &fakeLLM{}
	srv := newServer(t, llm)
	for range 2 {
		resp := post(t, srv, chatBody)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
		var out map[string]any
		require.NoError(t, json.Unmarshal(resp.Body, &out))
		assert.Equal(t, "chat.completion", out["object"])
		assert.Equal(t, "deepseek/deepseek-chat", out["model"])
		assert.NotEmpty(t, out["id"])
		assert.NotZero(t, out["created"])
		choice := out["choices"].([]any)[0].(map[string]any)
		assert.Equal(t, "stop", choice["finish_reason"])
		assert.Equal(t, "ola deepseek/deepseek-chat", choice["message"].(map[string]any)["content"])
	}
	assert.Equal(t, int32(1), llm.calls.Load(), "segunda chamada deve vir do cache")

	resp := post(t, srv, chatBody, cachepipeline.HeaderCacheThreshold, "7")
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "middleware do workflow aplicado")
}

func TestStreamChunksToolCallsAndDone(t *testing.T) {
	srv := newServer(t, &fakeLLM{})
	resp := post(t, srv, `{"model":"m","stream":true,"messages":[{"role":"user","content":"stream"}]}`)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	data := sseData(resp)
	require.Len(t, data, 4)
	assert.Equal(t, "[DONE]", data[3])
	var chunks [3]chunkJSON
	for i := range chunks {
		require.NoError(t, json.Unmarshal([]byte(data[i]), &chunks[i]))
		assert.True(t, chunks[i].Object == "chat.completion.chunk" && chunks[i].Model == "m" && chunks[i].ID == chunks[0].ID)
	}
	assert.Equal(t, domain.RoleAssistant, chunks[0].Choices[0].Delta.Role)
	assert.Equal(t, "ola ", *chunks[0].Choices[0].Delta.Content)
	assert.Nil(t, chunks[0].Choices[0].FinishReason)
	assert.Nil(t, chunks[1].Choices[0].Delta.Content)
	assert.Equal(t, "busca", chunks[1].Choices[0].Delta.ToolCalls[0].Function.Name)
	assert.Equal(t, `{"q":1}`, chunks[1].Choices[0].Delta.ToolCalls[0].Function.Arguments)
	assert.Equal(t, "stop", *chunks[2].Choices[0].FinishReason)
	assert.Contains(t, data[1], `"finish_reason":null`)
}

func TestValidationErrorsUseOpenAIEnvelope(t *testing.T) {
	srv := newServer(t, &fakeLLM{})
	cases := []struct {
		body, ct, param string
		status          int
	}{
		{body: `{`, status: http.StatusBadRequest},
		{body: `{"messages":[{"role":"user","content":"x"}]}`, param: "model", status: http.StatusBadRequest},
		{body: `{"model":"m","messages":[]}`, param: "messages", status: http.StatusBadRequest},
		{body: `{"model":"m","temperature":3,"messages":[{"role":"user","content":"x"}]}`, param: "temperature", status: http.StatusBadRequest},
		{body: `{"model":"m","messages":[{"role":"robot","content":"x"}]}`, param: "messages[0].role", status: http.StatusBadRequest},
		{body: chatBody, ct: "text/plain", status: http.StatusUnsupportedMediaType},
		{body: `{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("a", 5<<10) + `"}]}`, status: http.StatusRequestEntityTooLarge},
	}
	for _, tc := range cases {
		resp := post(t, srv, tc.body, "Content-Type", tc.ct)
		require.Equal(t, tc.status, resp.StatusCode, tc.body[:min(len(tc.body), 40)])
		d := decodeErr(t, resp)
		assert.Equal(t, "invalid_request_error", d.Type)
		assert.Equal(t, "invalid_request", d.Code)
		assert.NotEmpty(t, d.Message)
		if tc.param != "" {
			require.NotNil(t, d.Param)
			assert.Equal(t, tc.param, *d.Param)
		} else {
			assert.Nil(t, d.Param)
		}
	}
}

func TestUpstreamErrorsMapStatusAndHideInternals(t *testing.T) {
	llm := &fakeLLM{createErr: gwerrors.NewRateLimitError(nil), startErr: errors.New("dial unix /run/segredo.sock: refused")}
	srv := newServer(t, llm)
	resp := post(t, srv, chatBody)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	d := decodeErr(t, resp)
	assert.True(t, d.Type == "rate_limit_error" && d.Code == "rate_limit_exceeded", "%+v", d)

	resp = post(t, srv, `{"model":"m","stream":true,"messages":[{"role":"user","content":"x"}]}`)
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	d = decodeErr(t, resp)
	assert.Equal(t, ErrorDetail{Message: "erro interno no gateway", Type: "api_error"}, d)

	// Erro no meio do stream: evento de erro e sem [DONE].
	llm.startErr, llm.midErr = nil, gwerrors.ErrUpstreamTimeout
	data := sseData(post(t, srv, `{"model":"m","stream":true,"messages":[{"role":"user","content":"y"}]}`))
	require.Len(t, data, 4)
	assert.Contains(t, data[3], `"type":"api_error"`)
	assert.NotContains(t, data, "[DONE]")

	for status, typ := range map[int]string{401: "authentication_error", 403: "permission_error", 404: "not_found_error", 422: "invalid_request_error"} {
		assert.Equal(t, typ, typeForStatus(status))
	}
}

func TestNewValidation(t *testing.T) {
	_, err := New(nil, Options{})
	require.Error(t, err)
	_, err = New(&fakeLLM{}, Options{MaxBodyBytes: -1})
	require.Error(t, err)
	h, err := New(&fakeLLM{}, Options{})
	require.NoError(t, err)
	assert.Equal(t, int64(DefaultMaxBody), h.opts.MaxBodyBytes)
}

type usageStreamLLM struct{ fakeLLM }

func (u *usageStreamLLM) StreamChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	ch, errs := make(chan domain.StreamChunk, 2), make(chan error, 1)
	ch <- domain.StreamChunk{Model: req.Model, DeltaContent: "oi", FinishReason: "stop", IsLast: true}
	ch <- domain.StreamChunk{Model: req.Model, Usage: &domain.Usage{PromptTokens: 9, CompletionTokens: 4, TotalTokens: 13}, IsLast: true}
	close(ch)
	close(errs)
	return ch, errs, nil
}

func TestStreamForwardsUsageChunk(t *testing.T) {
	srv := newServer(t, &fakeLLM{})
	wf, err := workflow.New(workflow.Options{LLM: &usageStreamLLM{}})
	require.NoError(t, err)
	h, err := New(wf, Options{})
	require.NoError(t, err)
	mux := &muxRegistrar{ServeMux: http.NewServeMux()}
	Register(mux, h)
	srv.Close()
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	resp := post(t, srv, `{"model":"m","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"oi"}]}`)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	data := sseData(resp)
	require.Len(t, data, 3)
	assert.Equal(t, "[DONE]", data[2])
	var uChunk chunkJSON
	require.NoError(t, json.Unmarshal([]byte(data[1]), &uChunk))
	assert.Empty(t, uChunk.Choices)
	require.Equal(t, &domain.Usage{PromptTokens: 9, CompletionTokens: 4, TotalTokens: 13}, uChunk.Usage)
}
