// Package router implementa a engine de seleção inteligente de modelos LLM
// por custo estimado, janela de contexto, complexidade de prompt, suporte a
// tools, latência observada (adaptivetimeout) e estado de disjuntores.
package router

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
)

type Policy string

const (
	PolicyBalanced Policy = "balanced"
	PolicyCost     Policy = "cost"
	PolicyLatency  Policy = "latency"
	PolicyQuality  Policy = "quality"
	ModelAuto             = "auto"
)

type (
	Weights struct {
		Cost, Latency, Complexity float64
	}
	ModelProfile struct {
		ID, Tier                        string
		ContextWindow                   int
		InputCostPer1M, OutputCostPer1M float64
		BaseLatencyMs, MinComplexity    float64
		SupportsTools                   bool
	}
	LatencyOracle interface {
		Timeout(model string, stream bool) time.Duration
	}
	BreakerLookup interface {
		Breaker(model string) *circuitbreaker.Breaker
	}
	Options struct {
		Profiles []ModelProfile
		Policy   Policy
		Weights  *Weights
		Latency  LatencyOracle
		Breakers BreakerLookup
	}
	SelectOptions struct {
		Policy     Policy
		MaxCostUSD float64
		MaxLatency time.Duration
	}
	Decision struct {
		Model            string
		Alternatives     []string
		EstimatedTokens  int
		Complexity       float64
		EstimatedCostUSD float64
		EffectiveLatency time.Duration
		Reason           string
	}
	Engine struct {
		profiles []ModelProfile
		byID     map[string]ModelProfile
		policy   Policy
		weights  Weights
		latency  LatencyOracle
		breakers BreakerLookup
	}
	candidate struct {
		profile ModelProfile
		cost    float64
		lat     time.Duration
		score   float64
	}
)

// DefaultProfiles retorna o catálogo padrão DeepSeek/Qwen/Llama do ecossistema.
func DefaultProfiles() []ModelProfile {
	return []ModelProfile{
		{ID: domain.ModelDeepSeekV3, Tier: "fast", ContextWindow: 65536, InputCostPer1M: 0.27, OutputCostPer1M: 1.10, BaseLatencyMs: 450, SupportsTools: true},
		{ID: domain.ModelLlama33, Tier: "fast", ContextWindow: 131072, InputCostPer1M: 0.12, OutputCostPer1M: 0.30, BaseLatencyMs: 520, SupportsTools: true},
		{ID: domain.ModelQwen25, Tier: "balanced", ContextWindow: 131072, InputCostPer1M: 0.35, OutputCostPer1M: 0.40, BaseLatencyMs: 650, SupportsTools: true},
		{ID: domain.ModelDeepSeekR1, Tier: "reasoning", ContextWindow: 65536, InputCostPer1M: 0.55, OutputCostPer1M: 2.19, BaseLatencyMs: 1400, MinComplexity: 0.65},
	}
}

// New valida os perfis e cria o roteador inteligente.
func New(opts Options) (*Engine, error) {
	profiles := slices.Clone(opts.Profiles)
	if len(profiles) == 0 {
		profiles = DefaultProfiles()
	}
	byID := make(map[string]ModelProfile, len(profiles))
	for _, p := range profiles {
		if strings.TrimSpace(p.ID) == "" || p.ContextWindow <= 0 || p.BaseLatencyMs <= 0 ||
			p.InputCostPer1M < 0 || p.OutputCostPer1M < 0 || p.MinComplexity < 0 || p.MinComplexity > 1 {
			return nil, fmt.Errorf("router: perfil de modelo inválido (%q)", p.ID)
		}
		if _, dup := byID[p.ID]; dup {
			return nil, fmt.Errorf("router: modelo duplicado %q", p.ID)
		}
		byID[p.ID] = p
	}
	policy := cmp.Or(opts.Policy, PolicyBalanced)
	weights, err := policyWeights(policy)
	if err != nil {
		return nil, err
	}
	if opts.Weights != nil {
		if !validWeight(opts.Weights.Cost) || !validWeight(opts.Weights.Latency) || !validWeight(opts.Weights.Complexity) {
			return nil, errors.New("router: pesos devem ser finitos e não-negativos")
		}
		weights = *opts.Weights
	}
	return &Engine{profiles: profiles, byID: byID, policy: policy, weights: weights, latency: opts.Latency, breakers: opts.Breakers}, nil
}

// Select escolhe o melhor modelo elegível (ou valida o explicitamente pedido) e ordena alternativas.
func (e *Engine) Select(req *domain.ChatCompletionRequest, opts SelectOptions) (Decision, error) {
	if req == nil || len(req.Messages) == 0 || opts.MaxCostUSD < 0 || opts.MaxLatency < 0 {
		return Decision{}, gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", "requisição ou limites inválidos", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	}
	policy := cmp.Or(opts.Policy, e.policy)
	w := e.weights
	if opts.Policy != "" {
		var err error
		if w, err = policyWeights(policy); err != nil {
			return Decision{}, err
		}
	}

	inTokens, outTokens := estimateTokens(req)
	totalTokens := inTokens + outTokens
	complexity := estimateComplexity(req, inTokens)
	needTools := len(req.Tools) > 0

	var eligible []candidate
	var maxCost, maxLat float64
	for _, p := range e.profiles {
		if p.ContextWindow < totalTokens || (needTools && !p.SupportsTools) || e.isOpen(p.ID) {
			continue
		}
		cost := (float64(inTokens)*p.InputCostPer1M + float64(outTokens)*p.OutputCostPer1M) / 1_000_000.0
		lat := e.effectiveLatency(p, req.Stream)
		if (opts.MaxCostUSD > 0 && cost > opts.MaxCostUSD) || (opts.MaxLatency > 0 && lat > opts.MaxLatency) {
			continue
		}
		maxCost, maxLat = max(maxCost, cost), max(maxLat, float64(lat))
		eligible = append(eligible, candidate{profile: p, cost: cost, lat: lat})
	}

	requested := strings.TrimSpace(req.Model)
	if requested != "" && requested != ModelAuto {
		if err := e.validateExplicit(requested, totalTokens, needTools); err != nil {
			return Decision{}, err
		}
	}
	if len(eligible) == 0 {
		return Decision{}, gwerrors.Wrap(gwerrors.ErrModelNotFound, "NO_ELIGIBLE_MODEL",
			"nenhum modelo elegível atende às restrições de contexto, custo, latência e disponibilidade", http.StatusServiceUnavailable, -32004)
	}

	for i := range eligible {
		c := &eligible[i]
		c.score = w.Cost*safeRatio(c.cost, maxCost) + w.Latency*safeRatio(float64(c.lat), maxLat) + w.Complexity*tierPenalty(c.profile, complexity, policy)
	}
	slices.SortStableFunc(eligible, func(a, b candidate) int {
		if a.score != b.score {
			return cmp.Compare(a.score, b.score)
		}
		return strings.Compare(a.profile.ID, b.profile.ID)
	})

	chosen, reason := eligible[0], string(policy)
	alts := make([]string, 0, len(eligible))
	if requested != "" && requested != ModelAuto {
		reason = "explicit"
		p := e.byID[requested]
		chosen = candidate{
			profile: p,
			cost:    (float64(inTokens)*p.InputCostPer1M + float64(outTokens)*p.OutputCostPer1M) / 1_000_000.0,
			lat:     e.effectiveLatency(p, req.Stream),
		}
		for _, c := range eligible {
			if c.profile.ID != requested {
				alts = append(alts, c.profile.ID)
			}
		}
	} else {
		for _, c := range eligible[1:] {
			alts = append(alts, c.profile.ID)
		}
	}
	return Decision{
		Model: chosen.profile.ID, Alternatives: alts, EstimatedTokens: totalTokens,
		Complexity: complexity, EstimatedCostUSD: chosen.cost, EffectiveLatency: chosen.lat, Reason: reason,
	}, nil
}

func (e *Engine) validateExplicit(model string, totalTokens int, needTools bool) error {
	p, exists := e.byID[model]
	if !exists {
		return gwerrors.NewModelNotFoundError(model)
	}
	if e.isOpen(model) {
		return fmt.Errorf("%w: modelo %s", gwerrors.ErrCircuitOpen, model)
	}
	if p.ContextWindow < totalTokens {
		return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "CONTEXT_EXCEEDED",
			fmt.Sprintf("modelo %s suporta %d tokens (estimado %d)", model, p.ContextWindow, totalTokens), http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	}
	if needTools && !p.SupportsTools {
		return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "TOOLS_UNSUPPORTED",
			fmt.Sprintf("modelo %s não suporta function calling", model), http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	}
	return nil
}

func (e *Engine) isOpen(model string) bool {
	if e.breakers == nil {
		return false
	}
	b := e.breakers.Breaker(model)
	return b != nil && b.State() == circuitbreaker.Open
}

func (e *Engine) effectiveLatency(p ModelProfile, stream bool) time.Duration {
	if e.latency != nil {
		if d := e.latency.Timeout(p.ID, stream); d > 0 {
			return d
		}
	}
	return time.Duration(p.BaseLatencyMs * float64(time.Millisecond))
}

func estimateTokens(req *domain.ChatCompletionRequest) (int, int) {
	runes := 0
	for _, m := range req.Messages {
		runes += utf8.RuneCountInString(m.Content) + 16
	}
	if len(req.Tools) > 0 {
		if b, err := json.Marshal(req.Tools); err == nil {
			runes += utf8.RuneCount(b)
		}
	}
	outTokens := req.MaxTokens
	if outTokens <= 0 {
		outTokens = 256
	}
	return max(1, (runes*10+34)/35), outTokens
}

var complexKeywords = []string{"```", "prove", "demonstre", "arquitetura", "refatore", "otimize", "analise", "debug", "step by step", "passo a passo", "trade-off"}

func estimateComplexity(req *domain.ChatCompletionRequest, inTokens int) float64 {
	var score float64
	if inTokens > 2000 {
		score += 0.35
	} else if inTokens > 500 {
		score += 0.15
	}
	if len(req.Messages) >= 6 {
		score += 0.15
	}
	if len(req.Tools) > 0 {
		score += 0.2
	}
	for _, m := range req.Messages {
		lower, hits := strings.ToLower(m.Content), 0
		for _, kw := range complexKeywords {
			if strings.Contains(lower, kw) {
				hits++
			}
		}
		if hits > 0 {
			score += min(0.65, 0.25*float64(hits))
			break
		}
	}
	return min(1.0, score)
}

func tierPenalty(p ModelProfile, complexity float64, policy Policy) float64 {
	if p.Tier == "reasoning" {
		if complexity >= p.MinComplexity || policy == PolicyQuality {
			return 0.05
		}
		return 0.9
	}
	if complexity >= 0.7 && p.Tier == "fast" {
		return 0.55
	}
	return 0.2
}

func policyWeights(p Policy) (Weights, error) {
	switch p {
	case PolicyBalanced:
		return Weights{0.35, 0.35, 0.30}, nil
	case PolicyCost:
		return Weights{0.75, 0.15, 0.10}, nil
	case PolicyLatency:
		return Weights{0.15, 0.75, 0.10}, nil
	case PolicyQuality:
		return Weights{0.10, 0.15, 0.75}, nil
	default:
		return Weights{}, fmt.Errorf("router: política desconhecida %q", p)
	}
}

func validWeight(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 }
func safeRatio(v, m float64) float64 {
	if m <= 0 {
		return 0
	}
	return v / m
}
