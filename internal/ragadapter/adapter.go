// Package ragadapter implementa o adaptador de busca híbrida do Gateway sobre
// pkg/client/rag.Client e internal/raghttp (brain-router-py/docs/api-v1.md),
// unificando validação, isolamento de tenant, propagação de trace/request_id,
// detecção de X-Search-Degraded, disjuntor, probe de saúde e fallback gracioso.
package ragadapter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/auth"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/contextinject"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/health"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/raghttp"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/rag"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
)

const DefaultTopK, MaxTopK, DefaultAlpha = 5, 50, float32(0.5)

type (
	SearchRequest struct {
		Query, TenantID string
		TopK            int
		Alpha           *float32
		FilterMetadata  map[string]any
	}
	SearchResponse struct {
		rag.SearchResult
		Degraded       bool   `json:"degraded,omitempty"`
		DegradedReason string `json:"degraded_reason,omitempty"`
	}
	Options struct {
		DefaultTopK, MaxContextChars                int
		DefaultAlpha                                float32
		Timeout                                     time.Duration
		DegradeOnError, IncludeSourceURI, NoBreaker bool
		Breaker                                     *circuitbreaker.Breaker
		Injector                                    *contextinject.Injector
		Tracer                                      *tracing.Provider
		Logger                                      *slog.Logger
	}
	Adapter struct {
		client  rag.Client
		httpCli *raghttp.Client
		opts    Options
		breaker *circuitbreaker.Breaker
		log     *slog.Logger
		failing atomic.Bool
		falls   atomic.Uint64
	}
)

var _ rag.Client = (*Adapter)(nil)

func New(client rag.Client, opts Options) (*Adapter, error) {
	opts.DefaultTopK, opts.DefaultAlpha = cmp.Or(opts.DefaultTopK, DefaultTopK), cmp.Or(opts.DefaultAlpha, DefaultAlpha)
	if client == nil || opts.DefaultTopK < 1 || opts.DefaultTopK > MaxTopK || !validUnit(opts.DefaultAlpha) || opts.MaxContextChars < 0 || opts.Timeout < 0 {
		return nil, errors.New("ragadapter: client ou opções inválidas")
	}
	opts.MaxContextChars, opts.Timeout = cmp.Or(opts.MaxContextChars, 16000), cmp.Or(opts.Timeout, 2*time.Second)
	httpCli, _ := client.(*raghttp.Client)
	br := opts.Breaker
	if br == nil && httpCli != nil {
		br = httpCli.Breaker()
	} else if br == nil && !opts.NoBreaker {
		var err error
		if br, err = circuitbreaker.New("rag", circuitbreaker.Settings{FailureThreshold: 5, OpenTimeout: 10 * time.Second, HalfOpenProbes: 1}); err != nil {
			return nil, err
		}
	}
	return &Adapter{client: client, httpCli: httpCli, opts: opts, breaker: br, log: cmp.Or(opts.Logger, slog.Default())}, nil
}

func NewHTTP(baseURL string, hc *http.Client, opts Options) (*Adapter, error) {
	rc, err := raghttp.New(baseURL, hc)
	if err != nil {
		return nil, err
	}
	return New(rc, opts)
}

func (a *Adapter) Breaker() *circuitbreaker.Breaker { return a.breaker }
func (a *Adapter) FallbackCount() uint64            { return a.falls.Load() }
func (a *Adapter) Close() error                     { return a.client.Close() }
func (a *Adapter) Probe(name string) health.Probe {
	return health.NewProbe(cmp.Or(strings.TrimSpace(name), "brain-router"), func(ctx context.Context) error {
		if a.httpCli != nil {
			pctx, cancel := context.WithTimeout(cmp.Or(ctx, context.Background()), a.opts.Timeout)
			defer cancel()
			return a.httpCli.Health(pctx)
		}
		if a.breaker != nil && a.breaker.State() == circuitbreaker.Open {
			return gwerrors.ErrCircuitOpen
		}
		return nil
	})
}

func ExtractQuery(req *domain.ChatCompletionRequest) (string, error) {
	if req == nil || len(req.Messages) == 0 {
		return "", invalidErr("requisição sem mensagens para busca RAG")
	}
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if m := req.Messages[i]; m.Role == domain.RoleUser && strings.TrimSpace(m.Content) != "" {
			return m.Content, nil
		}
	}
	if q := req.Messages[len(req.Messages)-1].Content; strings.TrimSpace(q) != "" {
		return q, nil
	}
	return "", invalidErr("query vazia para busca RAG")
}

func FormatContext(hits []rag.ChunkHit, maxChars int, includeSource bool) (string, []string) {
	var b strings.Builder
	used := make([]string, 0, len(hits))
	for _, h := range hits {
		if txt := strings.TrimSpace(h.Content); txt != "" {
			line := fmt.Sprintf("[%d] %s", len(used)+1, txt)
			if src := strings.TrimSpace(h.SourceURI); includeSource && src != "" {
				line += " (fonte: " + src + ")"
			}
			if sep := min(b.Len(), 1); maxChars > 0 && b.Len()+sep+len(line) > maxChars {
				if b.Len() > 0 {
					break
				}
				line = line[:maxChars]
			}
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(line)
			used = append(used, txt)
		}
	}
	return b.String(), used
}

// Search executa busca híbrida validando parâmetros, isolando tenant e degradando opcionalmente em falhas.
func (a *Adapter) Search(ctx context.Context, sr SearchRequest) (*SearchResponse, error) {
	ctx, topK, alpha := cmp.Or(ctx, context.Background()), cmp.Or(sr.TopK, a.opts.DefaultTopK), a.opts.DefaultAlpha
	if sr.Alpha != nil {
		alpha = *sr.Alpha
	}
	if strings.TrimSpace(sr.Query) == "" || topK < 1 || topK > MaxTopK || !validUnit(alpha) {
		return nil, invalidErr("query válida, top_k em [1,50] e alpha em [0,1] são obrigatórios")
	}
	tenant := strings.TrimSpace(sr.TenantID)
	if _, hasAuth := auth.TenantID(ctx); hasAuth {
		var err error
		if tenant, err = auth.ResolveTenant(ctx, tenant); err != nil {
			return nil, err
		}
	}
	var sp *tracing.Span
	if tr := cmp.Or(a.opts.Tracer, tracing.ProviderFromContext(ctx)); tr != nil {
		ctx, sp = tr.Start(ctx, "rag.search", tracing.KindClient)
		sp.SetAttributes(map[string]string{
			"rag.top_k": strconv.Itoa(topK),
			"rag.alpha": strconv.FormatFloat(float64(alpha), 'f', 2, 32),
		})
	}
	out := &SearchResponse{SearchResult: rag.SearchResult{Query: sr.Query, Hits: []rag.ChunkHit{}}}
	err := a.runCall(ctx, func(actx context.Context) error {
		if a.httpCli == nil {
			res, cerr := a.client.HybridSearch(actx, sr.Query, topK, alpha)
			if cerr == nil && res != nil {
				out.SearchResult = *res
				if out.Hits == nil {
					out.Hits = []rag.ChunkHit{}
				}
			}
			return cerr
		}
		res, cerr := a.httpCli.Search(actx, raghttp.SearchParams{Query: sr.Query, TopK: topK, Alpha: alpha, TenantID: tenant, FilterMetadata: sr.FilterMetadata})
		if cerr == nil && res != nil && res.Result != nil {
			out.SearchResult, out.Degraded, out.DegradedReason = *res.Result, res.DegradedReason != "", res.DegradedReason
		}
		return cerr
	})
	if err != nil {
		var ge *gwerrors.GatewayError
		if !a.opts.DegradeOnError || errors.Is(err, context.Canceled) || errors.Is(err, gwerrors.ErrInvalidPayload) ||
			(errors.As(err, &ge) && ge.HTTPStatus >= 400 && ge.HTTPStatus < 500 && ge.HTTPStatus != 408 && ge.HTTPStatus != 429) {
			sp.RecordError(err)
			sp.End()
			return nil, err
		}
		if a.falls.Add(1); !a.failing.Swap(true) {
			a.log.WarnContext(ctx, "ragadapter: busca degradada sem contexto", "err", err)
		}
		out.Degraded, out.DegradedReason = true, "fallback"
		sp.SetAttributes(map[string]string{"rag.hits": "0", "rag.degraded": "true", "rag.degraded_reason": "fallback"})
		sp.End()
		return out, nil
	}
	if a.failing.Swap(false) {
		a.log.InfoContext(ctx, "ragadapter: brain-router recuperado")
	}
	sp.SetAttributes(map[string]string{
		"rag.hits": strconv.Itoa(len(out.Hits)), "rag.degraded": strconv.FormatBool(out.Degraded),
		"rag.exec_ms": strconv.FormatFloat(out.ExecutionTimeMs, 'f', 2, 64),
	})
	sp.End()
	return out, nil
}

func (a *Adapter) HybridSearch(ctx context.Context, query string, topK int, alpha float32) (*rag.SearchResult, error) {
	res, err := a.Search(ctx, SearchRequest{Query: query, TopK: topK, Alpha: &alpha})
	if err != nil {
		return nil, err
	}
	return &res.SearchResult, nil
}
func (a *Adapter) IndexDocument(ctx context.Context, title, content, uri string) (*rag.IndexResult, error) {
	return a.IndexWithTenant(ctx, title, content, uri, "")
}
func (a *Adapter) IndexWithTenant(ctx context.Context, title, content, uri, tenantID string) (*rag.IndexResult, error) {
	ctx = cmp.Or(ctx, context.Background())
	if strings.TrimSpace(title) == "" || strings.TrimSpace(content) == "" {
		return nil, invalidErr("title e content são obrigatórios para indexação")
	}
	var out *rag.IndexResult
	return out, a.runCall(ctx, func(actx context.Context) (err error) {
		if a.httpCli != nil {
			out, err = a.httpCli.IndexWithTenant(actx, title, content, uri, tenantID)
			return err
		}
		out, err = a.client.IndexDocument(actx, title, content, uri)
		return err
	})
}

// PreInterceptor integra a busca híbrida ao estágio pre-process de internal/pipeline.
func (a *Adapter) PreInterceptor() pipeline.PreInterceptor {
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc == nil || cc.Request == nil || cc.CacheHit || cc.ShortCircuited() {
			return nil
		}
		q, err := ExtractQuery(cc.Request)
		if err != nil {
			return err
		}
		res, err := a.Search(ctx, SearchRequest{Query: q, TenantID: cc.Request.TenantID})
		if err != nil {
			return err
		}
		if cc.Metadata == nil {
			cc.Metadata = make(map[string]any, 4)
		}
		formatted, used := FormatContext(res.Hits, a.opts.MaxContextChars, a.opts.IncludeSourceURI)
		cc.SetMeta("rag_degraded", res.Degraded)
		cc.SetMeta("rag_exec_ms", res.ExecutionTimeMs)
		cc.SetMeta("rag_hits", len(used))
		if res.DegradedReason != "" {
			cc.SetMeta("rag_degraded_reason", res.DegradedReason)
		}
		if len(used) > 0 {
			cc.RetrievedContext = append(slices.Clone(cc.RetrievedContext), used...)
			if inj := a.opts.Injector; inj != nil {
				req, ir, ierr := inj.Inject(cc.Request, contextinject.FromHits(res.Hits))
				if ierr != nil {
					return ierr
				}
				cc.Request = req
				cc.SetMeta("rag_context_truncated", ir.Truncated || ir.Dropped > 0)
			} else {
				cc.Request.Messages = append([]domain.ChatMessage{{Role: domain.RoleSystem, Content: "Contexto recuperado:\n" + formatted}}, cc.Request.Messages...)
			}
		}
		return nil
	}
}

func (a *Adapter) runCall(ctx context.Context, fn func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.httpCli != nil {
		return fn(ctx)
	}
	done := func(error) {}
	if a.breaker != nil {
		var err error
		if done, err = a.breaker.Allow(); err != nil {
			return err
		}
	}
	actx, cancel := context.WithTimeout(ctx, a.opts.Timeout)
	defer cancel()
	err := fn(actx)
	switch {
	case err != nil && ctx.Err() != nil:
		done(context.Canceled)
		return ctx.Err()
	case err != nil && actx.Err() != nil:
		err = fmt.Errorf("%w: rag timeout (%s)", gwerrors.ErrUpstreamTimeout, a.opts.Timeout)
	}
	done(err)
	return err
}

func invalidErr(msg string) error {
	return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", msg, http.StatusBadRequest, jsonrpc.CodeInvalidParams)
}
func validUnit(v float32) bool {
	f := float64(v)
	return !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0 && f <= 1
}
