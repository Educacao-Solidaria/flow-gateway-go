// Package cachepipeline implementa o pipeline de lookup semântico pré-chamada LLM
// com resolução configurável de threshold (requisição, tenant, modelo, padrão),
// bypass por cabeçalhos/temperatura/tools, short-circuit em cache hit e
// gravação em segundo plano via internal/cachewriter no cache miss.
package cachepipeline

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cacheadapter"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachewriter"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

const HeaderCacheControl, HeaderCacheThreshold = "Cache-Control", "X-Cache-Threshold"

type (
	Control struct {
		Threshold                 *float32
		BypassLookup, BypassStore bool
		Embedding                 []float32
	}
	Options struct {
		Adapter                                       *cacheadapter.Adapter
		Client                                        cache.Client
		Writer                                        *cachewriter.Writer
		Embedder                                      cacheadapter.Embedder
		DefaultThreshold, MinThreshold, MaxThreshold  float32
		ModelThresholds, TenantThresholds             map[string]float32
		MaxTemperature                                float32
		SkipWithTools, StrictThreshold, ScopeByTenant bool
		StoreSyncOnMiss                               bool
		Metrics                                       *metrics.Gateway
		Tracer                                        *tracing.Provider
		Logger                                        *slog.Logger
	}
	Pipeline struct {
		opts    Options
		adapter *cacheadapter.Adapter
		writer  *cachewriter.Writer
		log     *slog.Logger
		pipe    *pipeline.Pipeline
	}
	controlKey  struct{}
	captureKey  struct{}
	missCapture struct {
		streaming, hit, storeAllowed bool
		prompt                       string
		emb                          []float32
	}
)

var _ openrouter.Client = (*Pipeline)(nil)

func WithControl(ctx context.Context, c Control) context.Context {
	return context.WithValue(cmp.Or(ctx, context.Background()), controlKey{}, c)
}

func ControlFromContext(ctx context.Context) (Control, bool) {
	if ctx == nil {
		return Control{}, false
	}
	c, ok := ctx.Value(controlKey{}).(Control)
	return c, ok
}

// ParseHTTPHeaders extrai Cache-Control (no-cache/no-store) e X-Cache-Threshold de req.
func ParseHTTPHeaders(r *http.Request) (Control, error) {
	var c Control
	if r == nil {
		return c, nil
	}
	for _, v := range r.Header.Values(HeaderCacheControl) {
		for _, tok := range strings.Split(v, ",") {
			switch strings.ToLower(strings.TrimSpace(tok)) {
			case "no-cache":
				c.BypassLookup = true
			case "no-store":
				c.BypassStore = true
			}
		}
	}
	if raw := strings.TrimSpace(r.Header.Get(HeaderCacheThreshold)); raw != "" {
		f, err := strconv.ParseFloat(raw, 32)
		v := float32(f)
		if err != nil || !validUnit(v) {
			return Control{}, invalidErr("cabeçalho X-Cache-Threshold deve ser um número entre 0 e 1")
		}
		c.Threshold = &v
	}
	return c, nil
}

// New cria o orquestrador de lookup pré-LLM (upstream pode ser nil quando usado apenas como hooks).
func New(upstream openrouter.Client, opts Options, extraPre ...pipeline.PreHook) (*Pipeline, error) {
	opts.DefaultThreshold = cmp.Or(opts.DefaultThreshold, cacheadapter.DefaultThreshold)
	opts.MaxThreshold = cmp.Or(opts.MaxThreshold, float32(1))
	if !validUnit(opts.DefaultThreshold) || !validUnit(opts.MinThreshold) || !validUnit(opts.MaxThreshold) ||
		opts.MinThreshold > opts.MaxThreshold || opts.DefaultThreshold < opts.MinThreshold || opts.DefaultThreshold > opts.MaxThreshold ||
		opts.MaxTemperature < 0 || math.IsNaN(float64(opts.MaxTemperature)) || math.IsInf(float64(opts.MaxTemperature), 0) {
		return nil, errors.New("cachepipeline: limites de threshold ou max_temperature inválidos")
	}
	for _, m := range []map[string]float32{opts.ModelThresholds, opts.TenantThresholds} {
		for k, th := range m {
			if strings.TrimSpace(k) == "" || !validUnit(th) || th < opts.MinThreshold || th > opts.MaxThreshold {
				return nil, fmt.Errorf("cachepipeline: threshold inválido para chave %q", k)
			}
		}
	}
	opts.ModelThresholds, opts.TenantThresholds = maps.Clone(opts.ModelThresholds), maps.Clone(opts.TenantThresholds)
	log, ad := cmp.Or(opts.Logger, slog.Default()), opts.Adapter
	if ad == nil {
		if opts.Client == nil {
			return nil, errors.New("cachepipeline: Adapter ou Client é obrigatório")
		}
		var err error
		if ad, err = cacheadapter.New(opts.Client, cacheadapter.Options{
			DefaultThreshold: opts.DefaultThreshold, ScopeByTenant: opts.ScopeByTenant,
			DegradeOnError: true, Embedder: opts.Embedder, Metrics: opts.Metrics, Logger: log,
		}); err != nil {
			return nil, err
		}
	}
	p := &Pipeline{opts: opts, adapter: ad, writer: opts.Writer, log: log}
	if upstream != nil {
		pre := append(append([]pipeline.PreHook(nil), extraPre...), pipeline.PreHook{Name: "semantic-cache-lookup", Fn: p.PreInterceptor()})
		var err error
		if p.pipe, err = pipeline.New(upstream, pipeline.Options{
			Pre: pre, Post: []pipeline.PostHook{{Name: "semantic-cache-store", Fn: p.PostInterceptor()}}, Logger: log,
		}); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// HTTPMiddleware injeta Control a partir dos headers HTTP e rejeita X-Cache-Threshold inválido com 400.
func (p *Pipeline) HTTPMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctrl, err := ParseHTTPHeaders(r)
			if err == nil && ctrl.Threshold != nil && (*ctrl.Threshold < p.opts.MinThreshold || *ctrl.Threshold > p.opts.MaxThreshold) {
				err = invalidErr(fmt.Sprintf("X-Cache-Threshold fora do intervalo [%.2f, %.2f]", p.opts.MinThreshold, p.opts.MaxThreshold))
			}
			if err != nil {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(gwerrors.ToHTTPStatus(err))
				_ = json.NewEncoder(w).Encode(err)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithControl(r.Context(), ctrl)))
		})
	}
}

// ResolveThreshold calcula o threshold efetivo: requisição > tenant > modelo > padrão.
func (p *Pipeline) ResolveThreshold(ctx context.Context, req *domain.ChatCompletionRequest) (float32, error) {
	if c, ok := ControlFromContext(ctx); ok && c.Threshold != nil {
		if th := *c.Threshold; !validUnit(th) || th < p.opts.MinThreshold || th > p.opts.MaxThreshold {
			return 0, invalidErr("threshold da requisição fora dos limites configurados")
		}
		return *c.Threshold, nil
	}
	if req != nil {
		if th, ok := p.opts.TenantThresholds[req.TenantID]; ok && req.TenantID != "" {
			return th, nil
		}
		if th, ok := p.opts.ModelThresholds[req.Model]; ok && req.Model != "" {
			return th, nil
		}
	}
	return p.opts.DefaultThreshold, nil
}

// ShouldBypass avalia se lookup e/ou gravação devem ser ignorados nesta requisição.
func (p *Pipeline) ShouldBypass(ctx context.Context, req *domain.ChatCompletionRequest) (bypassLookup, bypassStore bool, reason string) {
	if c, ok := ControlFromContext(ctx); ok {
		if c.BypassLookup {
			return true, c.BypassStore, "header_no_cache"
		}
		bypassStore = c.BypassStore
	}
	if req != nil {
		if p.opts.MaxTemperature > 0 && req.Temperature > p.opts.MaxTemperature {
			return true, true, "temperature_above_max"
		}
		if p.opts.SkipWithTools && len(req.Tools) > 0 {
			return true, true, "tools_present"
		}
	}
	return false, bypassStore, ""
}

// PreInterceptor realiza o lookup pré-LLM e faz short-circuit imediato quando há hit acima do threshold.
func (p *Pipeline) PreInterceptor() pipeline.PreInterceptor {
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc == nil || cc.Request == nil || cc.BypassCache {
			return nil
		}
		if cc.Metadata == nil {
			cc.Metadata = make(map[string]any, 6)
		}
		var sp *tracing.Span
		if tr := cmp.Or(p.opts.Tracer, tracing.ProviderFromContext(ctx)); tr != nil {
			ctx, sp = tr.Start(ctx, "cache.lookup", tracing.KindClient)
		}
		if bypassLookup, bypassStore, reason := p.ShouldBypass(ctx, cc.Request); bypassLookup {
			cc.BypassCache = bypassStore
			cc.SetMeta("cache_hit", false)
			cc.SetMeta("cache_status", "BYPASS")
			cc.SetMeta("cache_bypass_reason", reason)
			sp.SetAttributes(map[string]string{"cache.status": "bypass", "cache.bypass_reason": reason})
			sp.End()
			return nil
		} else if th, err := p.ResolveThreshold(ctx, cc.Request); err != nil {
			sp.RecordError(err)
			sp.End()
			return err
		} else if prompt, err := cacheadapter.ExtractPrompt(cc.Request, p.opts.ScopeByTenant); err != nil {
			sp.RecordError(err)
			sp.End()
			return err
		} else {
			var emb []float32
			if c, ok := ControlFromContext(ctx); ok && len(c.Embedding) > 0 {
				emb = c.Embedding
			} else if p.opts.Embedder != nil {
				if emb, err = p.opts.Embedder.Embed(ctx, prompt); err != nil {
					p.log.WarnContext(ctx, "cachepipeline: embedder falhou; seguindo lookup textual", "err", err)
				}
			}
			res, lerr := p.adapter.Lookup(ctx, prompt, emb, th)
			if lerr != nil {
				sp.RecordError(lerr)
				sp.End()
				return lerr
			}
			hit := res != nil && res.Hit && (!p.opts.StrictThreshold || res.Score >= th)
			cc.CacheHit = hit
			cc.SetMeta("cache_hit", hit)
			cc.SetMeta("cache_threshold", th)
			status := "miss"
			if hit {
				status = "hit"
			}
			sp.SetAttributes(map[string]string{
				"cache.status": status, "cache.hit": strconv.FormatBool(hit),
				"cache.threshold":     strconv.FormatFloat(float64(th), 'f', 4, 32),
				"cache.embedding_dim": strconv.Itoa(len(emb)),
			})
			if res != nil {
				cc.SetMeta("cache_score", res.Score)
				cc.SetMeta("cache_latency_micros", res.LatencyMicros)
				sp.SetAttributes(map[string]string{
					"cache.score":          strconv.FormatFloat(float64(res.Score), 'f', 4, 32),
					"cache.latency_micros": strconv.FormatInt(res.LatencyMicros, 10),
				})
			}
			sp.End()
			if mc, ok := ctx.Value(captureKey{}).(*missCapture); ok && mc != nil {
				mc.hit, mc.storeAllowed, mc.prompt, mc.emb = hit, !bypassStore, prompt, emb
			}
			if hit {
				cc.SetMeta("cache_status", "HIT")
				cc.ShortCircuit(cacheadapter.ToChatCompletionResponse(cc.Request.Model, res))
				return nil
			}
			cc.SetMeta("cache_status", "MISS")
			cc.SetMeta("cache_miss_state", missCapture{storeAllowed: !bypassStore, prompt: prompt, emb: emb})
			return nil
		}
	}
}

// PostInterceptor enfileira gravação da resposta síncrona quando houve miss e store está habilitado.
func (p *Pipeline) PostInterceptor() pipeline.PostInterceptor {
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc == nil || cc.CacheHit || cc.BypassCache || cc.Request == nil || cc.Response == nil {
			return nil
		}
		if mc, ok := ctx.Value(captureKey{}).(*missCapture); ok && mc != nil && mc.streaming {
			return nil
		}
		st, ok := cc.Metadata["cache_miss_state"].(missCapture)
		if !ok || !st.storeAllowed || st.prompt == "" || len(cc.Response.Choices) == 0 || cc.Response.Choices[0].Message == nil || cc.Response.Choices[0].Message.Content == "" {
			return nil
		}
		txt := cc.Response.Choices[0].Message.Content
		if p.writer != nil {
			p.writer.Store(st.prompt, txt, st.emb)
		} else if p.opts.StoreSyncOnMiss {
			_ = p.adapter.Store(ctx, st.prompt, txt, st.emb, 0)
		}
		return nil
	}
}

func (p *Pipeline) Execute(ctx context.Context, req *domain.ChatCompletionRequest) (*pipeline.CallContext, error) {
	if p.pipe == nil {
		return nil, errors.New("cachepipeline: upstream não configurado")
	}
	return p.pipe.Execute(ctx, req)
}

func (p *Pipeline) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	cc, err := p.Execute(ctx, req)
	if err != nil {
		return nil, err
	}
	return cc.Response, nil
}

// StreamChatCompletion executa pre-lookup com short-circuit em hit e faz Tee no cachewriter em miss.
func (p *Pipeline) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	if p.pipe == nil {
		return nil, nil, errors.New("cachepipeline: upstream não configurado")
	}
	mc := &missCapture{streaming: true}
	sctx := context.WithValue(cmp.Or(ctx, context.Background()), captureKey{}, mc)
	ch, errs, err := p.pipe.StreamChatCompletion(sctx, req)
	if err != nil {
		return nil, nil, err
	}
	if !mc.hit && mc.storeAllowed && p.writer != nil && mc.prompt != "" {
		ch, errs = p.writer.Tee(sctx, mc.prompt, mc.emb, ch, errs)
	}
	return ch, errs, nil
}

func invalidErr(msg string) error {
	return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", msg, http.StatusBadRequest, jsonrpc.CodeInvalidParams)
}
func validUnit(v float32) bool {
	f := float64(v)
	return !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0 && f <= 1
}
