// Package uifeedback emite eventos SSE de progresso ("progress"), spans
// sanitizados ("span") e telemetria ("metadata") para o Studio TS sem bloquear
// o pipeline de inferência nem vazar prompts, embeddings, chaves ou segredos.
package uifeedback

import (
	"cmp"
	"context"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

const (
	DefaultCapacity = 32
	maxAttrLen      = 128

	StageWorkflow    = "workflow"
	StageCacheLookup = "cache_lookup"
	StageRAGRetrieve = "rag_retrieve"
	StagePreProcess  = "pre_process"
	StageLLMStream   = "llm_stream"
	StagePostProcess = "post_process"

	StatusStarted   = "started"
	StatusCompleted = "completed"
	StatusSkipped   = "skipped"
	StatusFailed    = "failed"
)

type ctxKey struct{}

// Emitter acumula eventos SSE por requisição sem bloquear produtores lentos.
type Emitter struct {
	mu      sync.RWMutex
	closed  bool
	ch      chan domain.SSEEvent
	dropped atomic.Uint64
}

// NewEmitter cria um Emitter com buffer capacity (<=0 usa DefaultCapacity).
func NewEmitter(capacity int) *Emitter {
	if capacity <= 0 {
		capacity = DefaultCapacity
	}
	return &Emitter{ch: make(chan domain.SSEEvent, capacity)}
}

// WithEmitter anexa e ao contexto para uso por workflow, pipeline e adapters.
func WithEmitter(ctx context.Context, e *Emitter) context.Context {
	return context.WithValue(cmp.Or(ctx, context.Background()), ctxKey{}, e)
}

// FromContext recupera o Emitter de ctx (nil se ausente).
func FromContext(ctx context.Context) *Emitter {
	if ctx == nil {
		return nil
	}
	e, _ := ctx.Value(ctxKey{}).(*Emitter)
	return e
}

// Events retorna o canal somente-leitura de eventos emitidos.
func (e *Emitter) Events() <-chan domain.SSEEvent { return e.ch }

// Dropped retorna quantos eventos foram descartados por buffer cheio ou fechado.
func (e *Emitter) Dropped() uint64 { return e.dropped.Load() }

// Close fecha o canal de eventos de forma idempotente e segura para concorrência.
func (e *Emitter) Close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.closed {
		e.closed = true
		close(e.ch)
	}
}

func (e *Emitter) emit(event string, data any) {
	if e == nil {
		return
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		e.dropped.Add(1)
		return
	}
	select {
	case e.ch <- domain.SSEEvent{Event: event, Data: data}:
	default:
		e.dropped.Add(1)
	}
}

// EmitProgress publica um evento "progress" enriquecido com TraceID/SpanID de ctx.
func (e *Emitter) EmitProgress(ctx context.Context, stage, status, message string, progress float64, d time.Duration) {
	if e == nil {
		return
	}
	ev := domain.ProgressEvent{
		Stage: stage, Status: status, Message: truncate(message, maxAttrLen),
		Progress: progress, DurationMs: float64(d.Microseconds()) / 1000.0,
	}
	if sc, ok := tracing.FromContext(ctx); ok {
		ev.TraceID, ev.SpanID = sc.TraceID.String(), sc.SpanID.String()
	}
	e.emit("progress", ev)
}

// EmitSpan publica um evento "span" sanitizado (chaves sensíveis são redigidas).
func (e *Emitter) EmitSpan(ctx context.Context, name, status string, start time.Time, attrs map[string]string) {
	if e == nil {
		return
	}
	sc, ok := tracing.FromContext(ctx)
	if !ok {
		sc = tracing.New()
	}
	child := tracing.New()
	e.emit("span", domain.SpanEvent{
		TraceID:    sc.TraceID.String(),
		SpanID:     child.SpanID.String(),
		ParentID:   sc.SpanID.String(),
		Name:       name,
		Status:     status,
		StartUnix:  start.UnixMilli(),
		DurationMs: float64(time.Since(start).Microseconds()) / 1000.0,
		Attributes: sanitizeAttrs(attrs),
	})
}

// EmitMetadata publica um evento "metadata" alinhado ao StreamMetadataSchema do Studio TS.
func (e *Emitter) EmitMetadata(meta domain.StreamMetadata) {
	e.emit("metadata", meta)
}

// PreHook emite progresso de início do estágio pre-process no pipeline.
func PreHook() pipeline.PreHook {
	return pipeline.PreHook{
		Name: "uifeedback-pre",
		Fn: func(ctx context.Context, _ *pipeline.CallContext) error {
			FromContext(ctx).EmitProgress(ctx, StagePreProcess, StatusStarted, "", 0.1, 0)
			return nil
		},
	}
}

// PostHook emite spans por estágio e evento "metadata" ao término do pipeline.
func PostHook() pipeline.PostHook {
	return pipeline.PostHook{
		Name: "uifeedback-post",
		Fn: func(ctx context.Context, cc *pipeline.CallContext) error {
			e := FromContext(ctx)
			if e == nil || cc == nil {
				return nil
			}
			for _, st := range []pipeline.Stage{pipeline.StagePreProcess, pipeline.StageLLM, pipeline.StagePostProcess} {
				if d, ok := cc.StageLatencies[st]; ok {
					e.EmitSpan(ctx, "pipeline."+string(st), StatusCompleted, time.Now().Add(-d), map[string]string{"stage": string(st)})
				}
			}
			var meta domain.StreamMetadata
			meta.Cached = cc.CacheHit
			meta.TotalDurationMs = float64(time.Since(cc.StartedAt).Microseconds()) / 1000.0
			if cc.Response != nil {
				meta.Model = cc.Response.Model
				if cc.Response.Usage != nil {
					meta.PromptTokens = cc.Response.Usage.PromptTokens
					meta.CompletionTokens = cc.Response.Usage.CompletionTokens
					meta.TotalTokens = max(cc.Response.Usage.TotalTokens, meta.PromptTokens+meta.CompletionTokens)
				}
			}
			if meta.Model == "" && cc.Request != nil {
				meta.Model = cc.Request.Model
			}
			if meta.Model != "" {
				e.EmitMetadata(meta)
			}
			e.EmitProgress(ctx, StagePostProcess, StatusCompleted, "", 1.0, time.Since(cc.StartedAt))
			return nil
		},
	}
}

// WriteSSE drena events para sw respeitando o cancelamento de ctx.
func WriteSSE(ctx context.Context, sw *sse.Writer, events <-chan domain.SSEEvent) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			if err := sw.Event(ev.Event, ev.Data); err != nil {
				return err
			}
		}
	}
}

func sanitizeAttrs(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range maps.All(in) {
		lk := strings.ToLower(k)
		if isSensitiveKey(lk) {
			out[k] = "[REDACTED]"
			continue
		}
		out[k] = truncate(v, maxAttrLen)
	}
	return out
}

func isSensitiveKey(k string) bool {
	for _, s := range []string{"prompt", "content", "message", "embedding", "api_key", "apikey", "authorization", "token", "secret", "password", "cookie"} {
		if strings.Contains(k, s) {
			return true
		}
	}
	return false
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..." + strconv.Itoa(len(s))
}
