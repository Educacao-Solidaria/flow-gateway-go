// Package cacheadapter implementa o adaptador do Gateway sobre pkg/client/cache.Client
// (e internal/udscache / IPC v1), convertendo payloads domain.ChatCompletionRequest/Response,
// integrando disjuntor, métricas Prometheus, probe de saúde, hooks de pipeline e fallback para miss.
package cacheadapter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/health"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/udscache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
)

const DefaultThreshold float32 = 0.85

// Embedder calcula o vetor de embedding de um prompt antes da consulta/gravação.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

type (
	Options struct {
		DefaultThreshold                                      float32
		DefaultTTL, LookupTimeout, StoreTimeout, StatsTimeout time.Duration
		ExpectedDim                                           int
		ScopeByTenant, DegradeOnError, NoBreaker              bool
		Breaker                                               *circuitbreaker.Breaker
		Embedder                                              Embedder
		Metrics                                               *metrics.Gateway
		Logger                                                *slog.Logger
	}
	Adapter struct {
		client       cache.Client
		ownsClient   bool
		opts         Options
		defaultTTL   int
		breaker      *circuitbreaker.Breaker
		log          *slog.Logger
		failing      atomic.Bool
		fallbackMiss atomic.Uint64
	}
)

var _ cache.Client = (*Adapter)(nil)

// New valida client/opts e instancia o adaptador sobre qualquer cache.Client.
func New(client cache.Client, opts Options) (*Adapter, error) {
	if client == nil {
		return nil, errors.New("cacheadapter: cache.Client não pode ser nil")
	}
	opts.DefaultThreshold = cmp.Or(opts.DefaultThreshold, DefaultThreshold)
	if !validScore(opts.DefaultThreshold) || opts.DefaultTTL < 0 || opts.LookupTimeout < 0 || opts.StoreTimeout < 0 || opts.StatsTimeout < 0 || opts.ExpectedDim < 0 {
		return nil, errors.New("cacheadapter: opções inválidas (threshold em [0,1]; timeouts, ttl e dimensão >= 0)")
	}
	opts.LookupTimeout, opts.StoreTimeout, opts.StatsTimeout = cmp.Or(opts.LookupTimeout, 250*time.Millisecond), cmp.Or(opts.StoreTimeout, time.Second), cmp.Or(opts.StatsTimeout, 500*time.Millisecond)
	br := opts.Breaker
	if br == nil && !opts.NoBreaker {
		var err error
		if br, err = circuitbreaker.New("semantic-cache", circuitbreaker.Settings{FailureThreshold: 5, OpenTimeout: 10 * time.Second, HalfOpenProbes: 1}); err != nil {
			return nil, err
		}
	}
	ttlSec := 0
	if opts.DefaultTTL > 0 {
		ttlSec = int(math.Ceil(opts.DefaultTTL.Seconds()))
	}
	return &Adapter{client: client, opts: opts, defaultTTL: ttlSec, breaker: br, log: cmp.Or(opts.Logger, slog.Default())}, nil
}

// NewUDS cria o adaptador conectado ao semantic-cache-rs via udscache (IPC v1).
func NewUDS(socketPath string, ownerUID int, opts Options) (*Adapter, error) {
	if strings.TrimSpace(socketPath) == "" {
		return nil, errors.New("cacheadapter: socket_path é obrigatório")
	}
	a, err := New(udscache.New(socketPath, ownerUID, opts.Logger), opts)
	if err == nil {
		a.ownsClient = true
	}
	return a, err
}

func (a *Adapter) Breaker() *circuitbreaker.Breaker { return a.breaker }
func (a *Adapter) FallbackMisses() uint64           { return a.fallbackMiss.Load() }
func (a *Adapter) Probe(name string) health.Probe {
	return health.NewProbe(cmp.Or(strings.TrimSpace(name), "semantic-cache"), func(ctx context.Context) error { _, err := a.Stats(ctx); return err })
}

// ExtractPrompt extrai e valida o prompt canônico de um ChatCompletionRequest.
func ExtractPrompt(req *domain.ChatCompletionRequest, scopeByTenant bool) (string, error) {
	if req == nil || len(req.Messages) == 0 {
		return "", invalidErr("requisição sem mensagens para consulta ao cache")
	}
	prompt := req.Messages[len(req.Messages)-1].Content
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if m := req.Messages[i]; m.Role == domain.RoleUser && strings.TrimSpace(m.Content) != "" {
			prompt = m.Content
			break
		}
	}
	if strings.TrimSpace(prompt) == "" {
		return "", invalidErr("prompt vazio para consulta ao cache")
	}
	if t := strings.TrimSpace(req.TenantID); scopeByTenant && t != "" {
		return "[tenant:" + t + "] " + prompt, nil
	}
	return prompt, nil
}

// ToChatCompletionResponse converte um cache hit em domain.ChatCompletionResponse (nil no miss).
func ToChatCompletionResponse(model string, res *cache.LookupResult) *domain.ChatCompletionResponse {
	if res == nil || !res.Hit {
		return nil
	}
	return &domain.ChatCompletionResponse{ID: "cache-hit", Object: "chat.completion", Created: time.Now().Unix(), Model: model, Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: res.CachedResponse}, FinishReason: "stop"}}}
}

// ToStream converte um cache hit em canais compatíveis com openrouter.Client.StreamChatCompletion.
func ToStream(model string, res *cache.LookupResult) (<-chan domain.StreamChunk, <-chan error) {
	ch, errs := make(chan domain.StreamChunk, 1), make(chan error, 1)
	if res != nil && res.Hit {
		ch <- domain.StreamChunk{ID: "cache-hit", Model: model, DeltaContent: res.CachedResponse, FinishReason: "stop", IsLast: true}
	}
	close(ch)
	close(errs)
	return ch, errs
}

// Lookup implementa cache.Client com validação, embedder, disjuntor, métricas e miss gracioso.
func (a *Adapter) Lookup(ctx context.Context, prompt string, embedding []float32, threshold float32) (*cache.LookupResult, error) {
	ctx, threshold = cmp.Or(ctx, context.Background()), cmp.Or(threshold, a.opts.DefaultThreshold)
	if strings.TrimSpace(prompt) == "" || !validScore(threshold) {
		return nil, invalidErr("prompt inválido ou threshold fora de [0, 1]")
	}
	if err := a.validateEmbedding(embedding); err != nil {
		return nil, err
	}
	res, err := runWithBreaker(ctx, a.breaker, a.opts.LookupTimeout, "lookup", func(actx context.Context) (*cache.LookupResult, error) {
		emb, eerr := a.resolveEmbedding(actx, prompt, embedding)
		if eerr != nil {
			return nil, eerr
		}
		return a.client.Lookup(actx, prompt, emb, threshold)
	})
	if err != nil {
		a.recordLookupMetric(false, err)
		if !a.opts.DegradeOnError || errors.Is(err, context.Canceled) {
			return nil, err
		}
		a.fallbackMiss.Add(1)
		if !a.failing.Swap(true) {
			a.log.WarnContext(ctx, "cacheadapter: lookup degradado para miss", "err", err)
		}
		return &cache.LookupResult{Hit: false}, nil
	}
	if a.failing.Swap(false) {
		a.log.InfoContext(ctx, "cacheadapter: semantic-cache recuperado")
	}
	res = cmp.Or(res, &cache.LookupResult{})
	a.recordLookupMetric(res.Hit, nil)
	return res, nil
}

// Store implementa cache.Client convertendo TTL padrão e protegendo o backend via disjuntor.
func (a *Adapter) Store(ctx context.Context, prompt, response string, embedding []float32, ttlSeconds int) error {
	ctx = cmp.Or(ctx, context.Background())
	if strings.TrimSpace(prompt) == "" || response == "" || ttlSeconds < 0 {
		return invalidErr("prompt, resposta válidos e ttl_seconds >= 0 são obrigatórios")
	}
	if err := a.validateEmbedding(embedding); err != nil {
		return err
	}
	ttl, cloned := cmp.Or(ttlSeconds, a.defaultTTL), slices.Clone(embedding)
	_, err := runWithBreaker(ctx, a.breaker, a.opts.StoreTimeout, "store", func(actx context.Context) (struct{}, error) {
		emb, eerr := a.resolveEmbedding(actx, prompt, cloned)
		if eerr != nil {
			return struct{}{}, eerr
		}
		return struct{}{}, a.client.Store(actx, prompt, response, emb, ttl)
	})
	return err
}

func (a *Adapter) Stats(ctx context.Context) (*cache.StatsResult, error) {
	return runWithBreaker(cmp.Or(ctx, context.Background()), a.breaker, a.opts.StatsTimeout, "stats", a.client.Stats)
}
func (a *Adapter) Close() error {
	if a.client != nil && a.ownsClient {
		return a.client.Close()
	}
	return nil
}

// LookupChat converte req em LOOKUP_REQ e, em caso de hit, devolve ChatCompletionResponse pronto.
func (a *Adapter) LookupChat(ctx context.Context, req *domain.ChatCompletionRequest, embedding []float32, threshold float32) (*cache.LookupResult, *domain.ChatCompletionResponse, error) {
	prompt, err := ExtractPrompt(req, a.opts.ScopeByTenant)
	if err != nil {
		return nil, nil, err
	}
	res, err := a.Lookup(ctx, prompt, embedding, threshold)
	return res, ToChatCompletionResponse(req.Model, res), err
}

// StoreChat extrai prompt/resposta do domínio do gateway e grava no semantic-cache.
func (a *Adapter) StoreChat(ctx context.Context, req *domain.ChatCompletionRequest, resp *domain.ChatCompletionResponse, embedding []float32) error {
	prompt, err := ExtractPrompt(req, a.opts.ScopeByTenant)
	if err != nil {
		return err
	}
	if resp == nil || len(resp.Choices) == 0 || resp.Choices[0].Message == nil || resp.Choices[0].Message.Content == "" {
		return invalidErr("resposta sem conteúdo para gravar no cache")
	}
	return a.Store(ctx, prompt, resp.Choices[0].Message.Content, embedding, 0)
}

// PreInterceptor integra a consulta ao cache no estágio pre-process de internal/pipeline.
func (a *Adapter) PreInterceptor() pipeline.PreInterceptor {
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc == nil || cc.Request == nil || cc.BypassCache {
			return nil
		}
		res, resp, err := a.LookupChat(ctx, cc.Request, nil, 0)
		if err != nil {
			return err
		}
		cc.CacheHit = res.Hit
		if cc.Metadata == nil {
			cc.Metadata = make(map[string]any, 2)
		}
		cc.SetMeta("cache_hit", res.Hit)
		if resp != nil {
			cc.SetMeta("cache_score", res.Score)
			cc.ShortCircuit(resp)
		}
		return nil
	}
}

// PostInterceptor grava no cache respostas síncronas geradas pelo upstream (respeitando BypassCache).
func (a *Adapter) PostInterceptor() pipeline.PostInterceptor {
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc != nil && !cc.CacheHit && !cc.BypassCache && cc.Request != nil && cc.Response != nil {
			if err := a.StoreChat(ctx, cc.Request, cc.Response, nil); err != nil && !a.opts.DegradeOnError {
				return err
			}
		}
		return nil
	}
}

func (a *Adapter) recordLookupMetric(hit bool, err error) {
	if a.opts.Metrics != nil {
		a.opts.Metrics.CacheLookup(hit, err)
	}
}
func (a *Adapter) resolveEmbedding(ctx context.Context, prompt string, emb []float32) ([]float32, error) {
	if len(emb) > 0 || a.opts.Embedder == nil {
		return emb, nil
	}
	out, err := a.opts.Embedder.Embed(ctx, prompt)
	if err != nil {
		return nil, err
	}
	return out, a.validateEmbedding(out)
}
func (a *Adapter) validateEmbedding(emb []float32) error {
	if a.opts.ExpectedDim > 0 && len(emb) > 0 && len(emb) != a.opts.ExpectedDim {
		return invalidErr(fmt.Sprintf("dimensão do embedding (%d) difere da esperada (%d)", len(emb), a.opts.ExpectedDim))
	}
	for _, v := range emb {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return invalidErr("embedding contém valores não finitos")
		}
	}
	return nil
}

func runWithBreaker[T any](ctx context.Context, br *circuitbreaker.Breaker, timeout time.Duration, op string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	done := func(error) {}
	if br != nil {
		var err error
		if done, err = br.Allow(); err != nil {
			return zero, err
		}
	}
	actx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := fn(actx)
	switch se := (*udscache.ServerError)(nil); {
	case err == nil:
		done(nil)
		return out, nil
	case ctx.Err() != nil:
		done(context.Canceled)
		return zero, ctx.Err()
	case actx.Err() != nil:
		err = gwerrors.Wrap(gwerrors.ErrUpstreamTimeout, "CACHE_TIMEOUT", fmt.Sprintf("semantic-cache timeout (%s)", op), http.StatusGatewayTimeout, -32008)
	case errors.As(err, &se) && se.Code == "bad_request":
		err = gwerrors.Wrap(gwerrors.ErrInvalidPayload, "CACHE_BAD_REQUEST", "semantic-cache: "+se.Message, http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	case se != nil && se.Code == "overloaded":
		err = gwerrors.New("CACHE_OVERLOADED", "semantic-cache sobrecarregado: "+se.Message, http.StatusServiceUnavailable, -32004)
	}
	done(err)
	return zero, err
}

func invalidErr(msg string) error {
	return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", msg, http.StatusBadRequest, jsonrpc.CodeInvalidParams)
}
func validScore(v float32) bool {
	f := float64(v)
	return !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0 && f <= 1
}
