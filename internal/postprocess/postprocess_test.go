package postprocess

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

func TestMeasure_SourcesAndFallback(t *testing.T) {
	req := &domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekV3, Stream: true,
		Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "Explique fotossíntese em uma frase."}},
	}
	rep := Measure(req, &domain.ChatCompletionResponse{Model: domain.ModelDeepSeekV3, Usage: &domain.Usage{PromptTokens: 12, CompletionTokens: 19}}, false)
	assert.Equal(t, TokenReport{Model: domain.ModelDeepSeekV3, PromptTokens: 12, CompletionTokens: 19, TotalTokens: 31, Source: SourceUpstream, Stream: true}, rep)

	repCache := Measure(req, &domain.ChatCompletionResponse{Model: domain.ModelDeepSeekV3}, true)
	assert.True(t, repCache.Source == SourceCache && repCache.CacheHit && repCache.TotalTokens == 0)

	repEst := Measure(req, &domain.ChatCompletionResponse{
		Model:   domain.ModelDeepSeekV3,
		Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "Plantas convertem luz solar em energia química."}}},
	}, false)
	assert.True(t, repEst.Source == SourceEstimated && repEst.PromptTokens > 0 && repEst.CompletionTokens > 0 && repEst.TotalTokens == repEst.PromptTokens+repEst.CompletionTokens)
}

type streamUsageMock struct {
	openrouter.Client
	usage *domain.Usage
}

func (m *streamUsageMock) StreamChatCompletion(_ context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	ch, errs := make(chan domain.StreamChunk, 3), make(chan error, 1)
	ch <- domain.StreamChunk{ID: "s1", Model: req.Model, DeltaContent: "Olá "}
	ch <- domain.StreamChunk{ID: "s1", Model: req.Model, DeltaContent: "mundo", FinishReason: "stop", IsLast: true}
	if m.usage != nil {
		ch <- domain.StreamChunk{ID: "s1", Model: req.Model, Usage: m.usage, IsLast: true}
	}
	close(ch)
	close(errs)
	return ch, errs, nil
}

func TestPostInterceptor_PipelineStreamAndSync(t *testing.T) {
	gw := &metrics.Gateway{}
	var mu sync.Mutex
	var reports []TokenReport
	p, err := pipeline.New(&streamUsageMock{Client: openrouter.NewMockClient("resposta"), usage: &domain.Usage{PromptTokens: 17, CompletionTokens: 29, TotalTokens: 46}},
		pipeline.Options{Post: []pipeline.PostHook{{Name: "tokens", Fn: PostInterceptor(Options{
			Metrics: gw, FallbackEstimate: true,
			OnReport: func(_ context.Context, r TokenReport) { mu.Lock(); reports = append(reports, r); mu.Unlock() },
		})}}})
	require.NoError(t, err)

	req := &domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekV3, Stream: true, StreamOptions: &domain.StreamOptions{IncludeUsage: true},
		Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "oi"}},
	}
	ch, errs, err := p.StreamChatCompletion(context.Background(), req)
	require.NoError(t, err)
	var text strings.Builder
	for c := range ch {
		text.WriteString(c.DeltaContent)
	}
	require.NoError(t, <-errs)
	assert.Equal(t, "Olá mundo", text.String())

	mu.Lock()
	require.Len(t, reports, 1)
	assert.Equal(t, TokenReport{Model: domain.ModelDeepSeekV3, PromptTokens: 17, CompletionTokens: 29, TotalTokens: 46, Source: SourceUpstream, Stream: true}, reports[0])
	mu.Unlock()

	var buf bytes.Buffer
	require.NoError(t, gw.WriteText(&buf))
	assert.Contains(t, buf.String(), `flow_gateway_llm_tokens_total{model="deepseek/deepseek-chat",direction="input"} 17`)
	assert.Contains(t, buf.String(), `flow_gateway_llm_tokens_total{model="deepseek/deepseek-chat",direction="output"} 29`)
}

func TestTee_FallbackAndErrorSuppression(t *testing.T) {
	req := &domain.ChatCompletionRequest{Model: domain.ModelQwen25, Stream: true, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "teste"}}}
	var got TokenReport
	in, inErr := make(chan domain.StreamChunk, 1), make(chan error, 1)
	in <- domain.StreamChunk{ID: "1", Model: domain.ModelQwen25, DeltaContent: "resposta curta", FinishReason: "stop", IsLast: true}
	close(in)
	close(inErr)
	out, outErr := Tee(context.Background(), req, in, inErr, Options{Metrics: &metrics.Gateway{}, FallbackEstimate: true, OnReport: func(_ context.Context, r TokenReport) { got = r }})
	for range out {
	}
	require.NoError(t, <-outErr)
	assert.True(t, got.Source == SourceEstimated && got.Stream && got.TotalTokens > 0)

	called := false
	in2, inErr2 := make(chan domain.StreamChunk, 1), make(chan error, 1)
	in2 <- domain.StreamChunk{ID: "2", Model: domain.ModelQwen25, DeltaContent: "parcial"}
	close(in2)
	inErr2 <- errors.New("stream quebrado")
	close(inErr2)
	out2, outErr2 := Tee(context.Background(), req, in2, inErr2, Options{OnReport: func(_ context.Context, _ TokenReport) { called = true }})
	for range out2 {
	}
	require.Error(t, <-outErr2)
	assert.False(t, called)
}
