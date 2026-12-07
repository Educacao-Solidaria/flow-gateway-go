package router

import (
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/adaptivetimeout"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

func TestNewValidation(t *testing.T) {
	_, err := New(Options{Profiles: []ModelProfile{{ID: ""}}})
	require.Error(t, err)
	_, err = New(Options{Profiles: []ModelProfile{
		{ID: "m1", ContextWindow: 1024, BaseLatencyMs: 100},
		{ID: "m1", ContextWindow: 1024, BaseLatencyMs: 100},
	}})
	require.Error(t, err)
	_, err = New(Options{Policy: Policy("bogus")})
	require.Error(t, err)
	_, err = New(Options{Weights: &Weights{Cost: math.NaN()}})
	require.Error(t, err)

	e, err := New(Options{})
	require.NoError(t, err)
	assert.Equal(t, PolicyBalanced, e.policy)
}

func TestEngine_SelectByCostContextComplexityAndLatency(t *testing.T) {
	simple := &domain.ChatCompletionRequest{
		Model:    ModelAuto,
		Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "Olá, tudo bem?"}},
	}
	// 1. Prompt simples com PolicyCost em baseline -> escolhe Llama33 (menor custo/token)
	baseEng, err := New(Options{Policy: PolicyCost})
	require.NoError(t, err)
	decCost, err := baseEng.Select(simple, SelectOptions{})
	require.NoError(t, err)
	assert.Equal(t, domain.ModelLlama33, decCost.Model)
	assert.NotEmpty(t, decCost.Alternatives)

	// 2. Oráculo adaptativo torna Qwen25 o mais rápido -> PolicyLatency escolhe Qwen25
	at, err := adaptivetimeout.New(adaptivetimeout.Options{
		Default: 500 * time.Millisecond, Min: 50 * time.Millisecond, Max: 5 * time.Second, Factor: 1.5, MinSamples: 5,
	})
	require.NoError(t, err)
	for range 6 {
		at.Observe(domain.ModelLlama33, false, 3*time.Second)
		at.Observe(domain.ModelQwen25, false, 90*time.Millisecond)
		at.Observe(domain.ModelDeepSeekV3, false, 400*time.Millisecond)
	}
	e, err := New(Options{Latency: at})
	require.NoError(t, err)
	decLat, err := e.Select(simple, SelectOptions{Policy: PolicyLatency})
	require.NoError(t, err)
	assert.Equal(t, domain.ModelQwen25, decLat.Model)
	assert.Less(t, decLat.EffectiveLatency, 250*time.Millisecond)

	// 3. Prompt complexo + PolicyQuality -> escolhe DeepSeekR1 (reasoning)
	complexReq := &domain.ChatCompletionRequest{
		Model: ModelAuto,
		Messages: []domain.ChatMessage{
			{Role: domain.RoleUser, Content: "Analise a arquitetura passo a passo e refatore ```go\nfunc f(){}\n``` para otimize e debug"},
		},
	}
	decQual, err := e.Select(complexReq, SelectOptions{Policy: PolicyQuality})
	require.NoError(t, err)
	assert.Equal(t, domain.ModelDeepSeekR1, decQual.Model)
	assert.GreaterOrEqual(t, decQual.Complexity, 0.65)

	// 4. Janela > 65k tokens elimina DeepSeekV3/R1 (64k) e seleciona 128k
	largeReq := &domain.ChatCompletionRequest{
		Model:     ModelAuto,
		MaxTokens: 50000,
		Messages:  []domain.ChatMessage{{Role: domain.RoleUser, Content: strings.Repeat("palavra ", 20000)}},
	}
	decLarge, err := e.Select(largeReq, SelectOptions{})
	require.NoError(t, err)
	assert.Contains(t, []string{domain.ModelQwen25, domain.ModelLlama33}, decLarge.Model)
	assert.NotContains(t, decLarge.Alternatives, domain.ModelDeepSeekV3)
	assert.NotContains(t, decLarge.Alternatives, domain.ModelDeepSeekR1)

	// 5. Tools exige SupportsTools (exclui DeepSeekR1 mesmo em PolicyQuality)
	toolReq := &domain.ChatCompletionRequest{
		Model:    ModelAuto,
		Messages: complexReq.Messages,
		Tools:    []domain.Tool{{Type: "function", Function: domain.FunctionDefinition{Name: "query_cache", Parameters: map[string]any{"type": "object"}}}},
	}
	decTool, err := e.Select(toolReq, SelectOptions{Policy: PolicyQuality})
	require.NoError(t, err)
	assert.NotEqual(t, domain.ModelDeepSeekR1, decTool.Model)
	assert.NotContains(t, decTool.Alternatives, domain.ModelDeepSeekR1)
}

func TestEngine_CircuitBreakerExplicitModelAndErrors(t *testing.T) {
	breakers, err := circuitbreaker.NewModels(circuitbreaker.Settings{
		FailureThreshold: 1, OpenTimeout: time.Minute, HalfOpenProbes: 1,
	})
	require.NoError(t, err)
	rep, err := breakers.Allow(domain.ModelLlama33)
	require.NoError(t, err)
	rep(errors.New("upstream 503"))

	e, err := New(Options{Breakers: breakers, Policy: PolicyCost})
	require.NoError(t, err)
	req := &domain.ChatCompletionRequest{
		Model: ModelAuto, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "oi"}},
	}
	dec, err := e.Select(req, SelectOptions{})
	require.NoError(t, err)
	assert.NotEqual(t, domain.ModelLlama33, dec.Model)
	assert.NotContains(t, dec.Alternatives, domain.ModelLlama33)

	_, err = e.Select(&domain.ChatCompletionRequest{Model: domain.ModelLlama33, Messages: req.Messages}, SelectOptions{})
	assert.ErrorIs(t, err, gwerrors.ErrCircuitOpen)
	_, err = e.Select(&domain.ChatCompletionRequest{Model: "inexistente", Messages: req.Messages}, SelectOptions{})
	assert.ErrorIs(t, err, gwerrors.ErrModelNotFound)

	decExp, err := e.Select(&domain.ChatCompletionRequest{Model: domain.ModelQwen25, Messages: req.Messages}, SelectOptions{})
	require.NoError(t, err)
	assert.Equal(t, domain.ModelQwen25, decExp.Model)
	assert.Equal(t, "explicit", decExp.Reason)
	assert.NotContains(t, decExp.Alternatives, domain.ModelQwen25)

	_, err = e.Select(&domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekR1, Messages: req.Messages,
		Tools: []domain.Tool{{Type: "function", Function: domain.FunctionDefinition{Name: "x", Parameters: map[string]any{}}}},
	}, SelectOptions{})
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	_, err = e.Select(&domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, MaxTokens: 70000, Messages: req.Messages}, SelectOptions{})
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	_, err = e.Select(req, SelectOptions{MaxLatency: time.Millisecond})
	assert.ErrorIs(t, err, gwerrors.ErrModelNotFound)
	_, err = e.Select(nil, SelectOptions{})
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	_, err = e.Select(req, SelectOptions{MaxCostUSD: -1})
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			d, serr := e.Select(req, SelectOptions{})
			assert.NoError(t, serr)
			assert.NotEmpty(t, d.Model)
		}()
	}
	wg.Wait()
}
