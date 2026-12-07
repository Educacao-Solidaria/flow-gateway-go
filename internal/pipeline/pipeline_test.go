package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

func TestNewValidation(t *testing.T) {
	mock := openrouter.NewMockClient("ok")
	_, err := New(nil, Options{})
	require.Error(t, err)
	_, err = New(mock, Options{Pre: []PreHook{{Name: ""}}})
	require.Error(t, err)
	_, err = New(mock, Options{Middlewares: []Middleware{nil}})
	require.Error(t, err)
	_, err = New(mock, Options{Post: []PostHook{{Name: "p"}}})
	require.Error(t, err)

	p, err := New(mock, Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	require.Error(t, p.UsePre("", nil))
	require.Error(t, p.UseLLM(nil))
	require.Error(t, p.UsePost("", nil))
}

func TestPipeline_ChainOrderShortCircuitAndErrors(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	mock := openrouter.NewMockClient("resposta do modelo")

	var trace []string
	p, err := New(mock, Options{Logger: discard})
	require.NoError(t, err)
	require.NoError(t, p.UsePre("auth", func(_ context.Context, cc *CallContext) error {
		trace = append(trace, "pre:auth")
		cc.SetMeta("tenant", "t1")
		return nil
	}))
	require.NoError(t, p.UsePre("inject", func(_ context.Context, cc *CallContext) error {
		trace = append(trace, "pre:inject")
		cc.RetrievedContext = []string{"doc1"}
		cc.Request.Messages = append([]domain.ChatMessage{{Role: domain.RoleSystem, Content: "ctx:doc1"}}, cc.Request.Messages...)
		return nil
	}))
	require.NoError(t, p.UseLLM(func(next LLMHandler) LLMHandler {
		return func(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
			trace = append(trace, "llm:mw1")
			return next(ctx, req)
		}
	}))
	require.NoError(t, p.UsePost("audit", func(_ context.Context, cc *CallContext) error {
		trace = append(trace, "post:audit")
		v, ok := cc.GetMeta("tenant")
		assert.True(t, ok && v == "t1")
		return nil
	}))

	req := &domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "oi"}},
	}
	cc, err := p.Execute(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, []string{"pre:auth", "pre:inject", "llm:mw1", "post:audit"}, trace)
	assert.Len(t, req.Messages, 1)
	assert.Equal(t, "resposta do modelo", cc.Response.Choices[0].Message.Content)
	assert.Contains(t, cc.StageLatencies, StagePreProcess)
	assert.Contains(t, cc.StageLatencies, StageLLM)
	assert.Contains(t, cc.StageLatencies, StagePostProcess)
	assert.Equal(t, 1, mock.GetRequestCount())

	scPipe, err := New(mock, Options{
		Pre: []PreHook{
			{Name: "cache", Fn: func(_ context.Context, cc *CallContext) error {
				cc.CacheHit = true
				cc.ShortCircuit(&domain.ChatCompletionResponse{
					ID: "cached-1", Model: cc.Request.Model,
					Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "do cache"}, FinishReason: "stop"}},
				})
				return nil
			}},
			{Name: "never", Fn: func(context.Context, *CallContext) error { t.Fatal("não deve rodar"); return nil }},
		},
		Post:   []PostHook{{Name: "post", Fn: func(_ context.Context, cc *CallContext) error { cc.SetMeta("post_ran", true); return nil }}},
		Logger: discard,
	})
	require.NoError(t, err)
	scCC, err := scPipe.Execute(ctx, req)
	require.NoError(t, err)
	assert.True(t, scCC.ShortCircuited() && scCC.CacheHit)
	assert.Equal(t, "do cache", scCC.Response.Choices[0].Message.Content)
	ran, _ := scCC.GetMeta("post_ran")
	assert.Equal(t, true, ran)
	assert.Equal(t, 1, mock.GetRequestCount())

	blockErr := errors.New("bloqueado")
	errPipe, err := New(mock, Options{Pre: []PreHook{{Name: "guard", Fn: func(context.Context, *CallContext) error { return blockErr }}}, Logger: discard})
	require.NoError(t, err)
	_, err = errPipe.Execute(ctx, req)
	assert.ErrorIs(t, err, blockErr)
	_, err = p.CreateChatCompletion(ctx, nil)
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
}

func TestPipeline_StreamAndConcurrency(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	mock := openrouter.NewMockClient("um dois tres")

	var postContent string
	p, err := New(mock, Options{
		Post: []PostHook{{Name: "capture", Fn: func(_ context.Context, cc *CallContext) error {
			postContent = cc.Response.Choices[0].Message.Content
			return nil
		}}},
		Logger: discard,
	})
	require.NoError(t, err)

	req := &domain.ChatCompletionRequest{Model: domain.ModelQwen25, Stream: true, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "stream"}}}
	chunks, errs, err := p.StreamChatCompletion(ctx, req)
	require.NoError(t, err)
	var got []string
	for ch := range chunks {
		got = append(got, strings.TrimSpace(ch.DeltaContent))
	}
	for e := range errs {
		require.NoError(t, e)
	}
	assert.Equal(t, []string{"um", "dois", "tres"}, got)
	assert.Equal(t, "um dois tres", strings.TrimSpace(postContent))

	scPipe, err := New(mock, Options{
		Pre: []PreHook{{Name: "cache", Fn: func(_ context.Context, cc *CallContext) error {
			cc.ShortCircuit(&domain.ChatCompletionResponse{ID: "sc", Model: cc.Request.Model, Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "cached-stream"}}}})
			return nil
		}}},
		Logger: discard,
	})
	require.NoError(t, err)
	scChunks, scErrs, err := scPipe.StreamChatCompletion(ctx, req)
	require.NoError(t, err)
	ch := <-scChunks
	assert.True(t, ch.IsLast && ch.DeltaContent == "cached-stream")
	for range scChunks {
	}
	for e := range scErrs {
		require.NoError(t, e)
	}

	plainPipe, err := New(openrouter.NewMockClient("ok"), Options{Logger: discard})
	require.NoError(t, err)
	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			resp, cerr := plainPipe.CreateChatCompletion(ctx, req)
			assert.NoError(t, cerr)
			assert.Equal(t, "ok", resp.Choices[0].Message.Content)
		}()
	}
	wg.Wait()
}
