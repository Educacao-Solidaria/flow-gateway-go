// Package workflow orquestra o pipeline unificado do Gateway:
//
//	pre-hooks (ex.: sanitizer) -> lookup semântico (cachepipeline)
//	  ├─ hit  -> devolve a resposta do cache sem tocar RAG nem LLM
//	  └─ miss -> busca híbrida (ragadapter + contextinject) -> LLM (tooluse -> fallback -> upstream)
//	             -> gravação assíncrona no cache (cachewriter)
//
// A chave de cache é sempre o prompt original (pós-sanitização, pré-RAG), de modo
// que o contexto recuperado nunca altera o lookup. Cada execução produz um Trace
// sem conteúdo de prompt, adequado para logs e métricas.
package workflow

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachepipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/fallback"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/postprocess"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ragadapter"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tooluse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/uifeedback"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

// Route indica o caminho percorrido por uma requisição no workflow.
type Route string

const (
	RouteCacheHit Route = "cache_hit" // resposta servida pelo semantic-cache-rs
	RouteRAGLLM   Route = "rag_llm"   // miss/bypass: RAG consultado e LLM chamado
	RouteLLM      Route = "llm"       // miss/bypass sem RAG configurado ou com RAG ignorado

	CacheHit, CacheMiss, CacheBypass, CacheDisabled = "HIT", "MISS", "BYPASS", "DISABLED"
)

type (
	// Options configura as camadas; apenas LLM é obrigatório. Camadas nil ficam desligadas.
	Options struct {
		LLM openrouter.Client
		// Cache habilita lookup/gravação semântica; CachePre roda antes do lookup (ex.: sanitizer PII).
		Cache    *cachepipeline.Options
		CachePre []pipeline.PreHook
		// RAG habilita a busca híbrida no miss (configure Injector em ragadapter.Options para contextinject).
		RAG         *ragadapter.Adapter
		Fallback    *fallback.Options
		ToolUse     *tooluse.Options
		PostProcess *postprocess.Options
		Tracer      *tracing.Provider
		Logger      *slog.Logger
		// OnTrace é chamado (de forma síncrona) quando a rota é decidida/concluída.
		OnTrace func(context.Context, Trace)
	}
	// Trace resume a execução sem expor prompts ou respostas.
	Trace struct {
		Route       Route
		CacheStatus string
		RAGHits     int
		RAGDegraded bool
		Stream      bool
		Duration    time.Duration
	}
	// Result agrega a resposta e o trace de uma execução síncrona.
	Result struct {
		Response *domain.ChatCompletionResponse
		Trace    Trace
	}
	// Workflow é imutável após New e seguro para uso concorrente.
	Workflow struct {
		outer   openrouter.Client
		cache   *cachepipeline.Pipeline
		ragOn   bool
		tracer  *tracing.Provider
		log     *slog.Logger
		onTrace func(context.Context, Trace)
	}
	recorder struct {
		mu          sync.Mutex
		innerCalled bool
		ragHits     int
		ragDegraded bool
		ragUsed     bool
	}
	recorderKey struct{}
	skipRAGKey  struct{}
)

var _ openrouter.Client = (*Workflow)(nil)

// WithSkipRAG desliga a busca RAG apenas para a requisição associada a ctx.
func WithSkipRAG(ctx context.Context) context.Context {
	return context.WithValue(cmp.Or(ctx, context.Background()), skipRAGKey{}, true)
}

func skipRAG(ctx context.Context) bool { v, _ := ctx.Value(skipRAGKey{}).(bool); return v }

// New monta a cadeia: [CachePre -> lookup] -> [RAG -> trace] -> tooluse -> fallback -> LLM.
func New(opts Options) (*Workflow, error) {
	if opts.LLM == nil {
		return nil, errors.New("workflow: LLM é obrigatório")
	}
	if opts.Cache == nil && len(opts.CachePre) > 0 {
		return nil, errors.New("workflow: CachePre exige Cache configurado")
	}
	log := cmp.Or(opts.Logger, slog.Default())
	chain := opts.LLM
	if opts.Fallback != nil {
		fb, err := fallback.New(chain, *opts.Fallback)
		if err != nil {
			return nil, err
		}
		chain = fb
	}
	if opts.ToolUse != nil {
		tu, err := tooluse.New(chain, *opts.ToolUse)
		if err != nil {
			return nil, err
		}
		chain = tu
	}
	var pre []pipeline.PreHook
	if opts.RAG != nil {
		rag := opts.RAG.PreInterceptor()
		pre = append(pre, pipeline.PreHook{Name: "rag-retrieve", Fn: func(ctx context.Context, cc *pipeline.CallContext) error {
			em := uifeedback.FromContext(ctx)
			if skipRAG(ctx) {
				em.EmitProgress(ctx, uifeedback.StageRAGRetrieve, uifeedback.StatusSkipped, "", 0.3, 0)
				return nil
			}
			if rec := recorderFrom(ctx); rec != nil {
				rec.mu.Lock()
				rec.ragUsed = true
				rec.mu.Unlock()
			}
			em.EmitProgress(ctx, uifeedback.StageRAGRetrieve, uifeedback.StatusStarted, "", 0.2, 0)
			ragStart := time.Now()
			err := rag(ctx, cc)
			if err != nil {
				em.EmitProgress(ctx, uifeedback.StageRAGRetrieve, uifeedback.StatusFailed, "", 0.3, time.Since(ragStart))
				return err
			}
			em.EmitSpan(ctx, "workflow.rag", uifeedback.StatusCompleted, ragStart, map[string]string{
				"rag_hits": strconv.Itoa(len(cc.RetrievedContext)),
			})
			em.EmitProgress(ctx, uifeedback.StageRAGRetrieve, uifeedback.StatusCompleted, "", 0.35, time.Since(ragStart))
			return nil
		}})
	}
	pre = append(pre, pipeline.PreHook{Name: "workflow-trace", Fn: traceHook})
	var post []pipeline.PostHook
	if opts.PostProcess != nil {
		po := *opts.PostProcess
		po.Logger = cmp.Or(po.Logger, log)
		post = append(post, pipeline.PostHook{Name: "postprocess-tokens", Fn: postprocess.PostInterceptor(po)})
	}
	post = append(post, uifeedback.PostHook())
	inner, err := pipeline.New(chain, pipeline.Options{Pre: pre, Post: post, Logger: log})
	if err != nil {
		return nil, err
	}
	w := &Workflow{outer: inner, ragOn: opts.RAG != nil, tracer: opts.Tracer, log: log, onTrace: opts.OnTrace}
	if opts.Cache != nil {
		co := *opts.Cache
		co.Logger = cmp.Or(co.Logger, log)
		if w.cache, err = cachepipeline.New(inner, co, opts.CachePre...); err != nil {
			return nil, err
		}
		w.outer = w.cache
	}
	return w, nil
}

// traceHook marca que o caminho de miss foi percorrido e copia os metadados do RAG.
func traceHook(ctx context.Context, cc *pipeline.CallContext) error {
	rec := recorderFrom(ctx)
	if rec == nil || cc == nil {
		return nil
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.innerCalled = true
	if n, ok := cc.Metadata["rag_hits"].(int); ok {
		rec.ragHits = n
	}
	if d, ok := cc.Metadata["rag_degraded"].(bool); ok {
		rec.ragDegraded = d
	}
	return nil
}

func recorderFrom(ctx context.Context) *recorder {
	r, _ := ctx.Value(recorderKey{}).(*recorder)
	return r
}

// HTTPMiddleware expõe os controles de cache por cabeçalho (no-op quando o cache está desligado).
func (w *Workflow) HTTPMiddleware() func(http.Handler) http.Handler {
	if w.cache == nil {
		return func(next http.Handler) http.Handler { return next }
	}
	return w.cache.HTTPMiddleware()
}

// Run executa a requisição de forma síncrona e devolve resposta e trace.
func (w *Workflow) Run(ctx context.Context, req *domain.ChatCompletionRequest) (*Result, error) {
	ctx, rec, start := w.begin(ctx)
	var sp *tracing.Span
	if w.tracer != nil {
		ctx, sp = w.tracer.Start(tracing.WithProvider(ctx, w.tracer), "workflow.run")
	}
	resp, err := w.outer.CreateChatCompletion(ctx, req)
	if err != nil {
		sp.RecordError(err)
		sp.End()
		return nil, err
	}
	tr := w.finish(ctx, rec, req, start, false)
	sp.SetAttributes(map[string]string{"workflow.route": string(tr.Route), "workflow.cache_status": tr.CacheStatus})
	sp.End()
	return &Result{Response: resp, Trace: tr}, nil
}

// CreateChatCompletion implementa openrouter.Client.
func (w *Workflow) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	res, err := w.Run(ctx, req)
	if err != nil {
		return nil, err
	}
	return res.Response, nil
}

// StreamChatCompletion implementa openrouter.Client; o trace é emitido quando a rota é decidida
// (Duration mede até o início do stream).
func (w *Workflow) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	ctx, rec, start := w.begin(ctx)
	var sp *tracing.Span
	if w.tracer != nil {
		ctx, sp = w.tracer.Start(tracing.WithProvider(ctx, w.tracer), "workflow.stream")
	}
	ch, errs, err := w.outer.StreamChatCompletion(ctx, req)
	if err != nil {
		sp.RecordError(err)
		sp.End()
		return nil, nil, err
	}
	tr := w.finish(ctx, rec, req, start, true)
	sp.SetAttributes(map[string]string{"workflow.route": string(tr.Route), "workflow.cache_status": tr.CacheStatus})
	sp.End()
	return ch, errs, nil
}

func (w *Workflow) begin(ctx context.Context) (context.Context, *recorder, time.Time) {
	ctx = cmp.Or(ctx, context.Background())
	uifeedback.FromContext(ctx).EmitProgress(ctx, uifeedback.StageWorkflow, uifeedback.StatusStarted, "", 0.05, 0)
	rec := &recorder{}
	return context.WithValue(ctx, recorderKey{}, rec), rec, time.Now()
}

func (w *Workflow) finish(ctx context.Context, rec *recorder, req *domain.ChatCompletionRequest, start time.Time, stream bool) Trace {
	rec.mu.Lock()
	tr := Trace{RAGHits: rec.ragHits, RAGDegraded: rec.ragDegraded, Stream: stream, Duration: time.Since(start), Route: RouteLLM}
	inner, ragUsed := rec.innerCalled, rec.ragUsed
	rec.mu.Unlock()
	switch {
	case w.cache == nil:
		tr.CacheStatus = CacheDisabled
	case !inner:
		tr.CacheStatus, tr.Route = CacheHit, RouteCacheHit
	default:
		tr.CacheStatus = CacheMiss
		if bypass, _, _ := w.cache.ShouldBypass(ctx, req); bypass {
			tr.CacheStatus = CacheBypass
		}
	}
	if inner && ragUsed {
		tr.Route = RouteRAGLLM
	}
	if em := uifeedback.FromContext(ctx); em != nil {
		em.EmitProgress(ctx, uifeedback.StageWorkflow, uifeedback.StatusCompleted, string(tr.Route), 0.5, tr.Duration)
		em.EmitSpan(ctx, "workflow.route", uifeedback.StatusCompleted, start, map[string]string{
			"route": string(tr.Route), "cache_status": tr.CacheStatus,
			"rag_hits": strconv.Itoa(tr.RAGHits), "rag_degraded": strconv.FormatBool(tr.RAGDegraded),
			"stream": strconv.FormatBool(stream),
		})
	}
	w.log.DebugContext(ctx, "workflow: rota decidida", "route", tr.Route, "cache_status", tr.CacheStatus,
		"rag_hits", tr.RAGHits, "rag_degraded", tr.RAGDegraded, "stream", stream, "duration_ms", tr.Duration.Milliseconds())
	if w.onTrace != nil {
		w.onTrace(ctx, tr)
	}
	return tr
}
