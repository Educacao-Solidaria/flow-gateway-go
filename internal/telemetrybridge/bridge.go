// Package telemetrybridge conecta o tracing OpenTelemetry (internal/tracing)
// ao Studio TS, convertendo RecordedSpan em domain.SpanEvent sanitizados com
// fan-out limitado não-bloqueante e endpoint SSE pronto para montagem no servidor.
package telemetrybridge

import (
	"cmp"
	"context"
	"maps"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

const DefaultSubscriberBuffer = 32

type (
	// Options configura o Bridge de telemetria.
	Options struct {
		SubscriberBuffer int
		Next             tracing.Exporter // opcional: encadeia OTLP/InMemory
	}
	subscriber struct {
		traceID string
		ch      chan domain.SpanEvent
		closed  bool
	}
	// Bridge implementa tracing.Exporter e faz fan-out não-bloqueante para assinantes SSE.
	Bridge struct {
		bufSize   int
		next      tracing.Exporter
		mu        sync.Mutex
		closed    bool
		subs      map[uint64]*subscriber
		nextID    uint64
		published atomic.Uint64
		dropped   atomic.Uint64
	}
	// Stats resume contadores operacionais do Bridge.
	Stats struct {
		Published, Dropped uint64
		Subscribers        int
	}
)

var _ tracing.Exporter = (*Bridge)(nil)

// New cria um Bridge de telemetria pronto para uso concorrente.
func New(opts Options) *Bridge {
	return &Bridge{
		bufSize: cmp.Or(opts.SubscriberBuffer, DefaultSubscriberBuffer),
		next:    opts.Next,
		subs:    make(map[uint64]*subscriber),
	}
}

// Subscribe registra um assinante (traceID "" recebe todos os spans).
// Devolve o canal de leitura e uma função idempotente de cancelamento.
func (b *Bridge) Subscribe(traceID string) (<-chan domain.SpanEvent, func()) {
	traceID = strings.TrimSpace(traceID)
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := make(chan domain.SpanEvent, b.bufSize)
	if b.closed {
		close(ch)
		return ch, func() {}
	}
	b.nextID++
	id := b.nextID
	sub := &subscriber{traceID: traceID, ch: ch}
	b.subs[id] = sub
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if s, ok := b.subs[id]; ok {
			delete(b.subs, id)
			if !s.closed {
				s.closed = true
				close(s.ch)
			}
		}
	}
}

// ExportSpans converte spans para domain.SpanEvent, distribui aos assinantes sem
// bloquear e encaminha para Next se configurado.
func (b *Bridge) ExportSpans(ctx context.Context, spans []tracing.RecordedSpan) error {
	if len(spans) == 0 {
		return nil
	}
	events := make([]domain.SpanEvent, len(spans))
	for i, sp := range spans {
		events[i] = ToSpanEvent(sp)
	}
	b.mu.Lock()
	if !b.closed {
		for _, ev := range events {
			b.published.Add(1)
			for _, sub := range b.subs {
				if sub.traceID != "" && sub.traceID != ev.TraceID {
					continue
				}
				select {
				case sub.ch <- ev:
				default:
					b.dropped.Add(1)
				}
			}
		}
	}
	b.mu.Unlock()
	if b.next != nil {
		return b.next.ExportSpans(ctx, spans)
	}
	return nil
}

// Shutdown fecha todos os assinantes ativos e encerra Next se configurado.
func (b *Bridge) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		for id, sub := range b.subs {
			if !sub.closed {
				sub.closed = true
				close(sub.ch)
			}
			delete(b.subs, id)
		}
	}
	b.mu.Unlock()
	if b.next != nil {
		return b.next.Shutdown(ctx)
	}
	return nil
}

// Stats retorna os contadores atuais do Bridge.
func (b *Bridge) Stats() Stats {
	b.mu.Lock()
	n := len(b.subs)
	b.mu.Unlock()
	return Stats{Published: b.published.Load(), Dropped: b.dropped.Load(), Subscribers: n}
}

// ServeHTTP expõe um stream SSE de eventos "span" para o Studio TS (filtro opcional ?trace_id=...).
func (b *Bridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	traceID := strings.TrimSpace(r.URL.Query().Get("trace_id"))
	if traceID != "" && !validTraceID(traceID) {
		http.Error(w, "trace_id inválido", http.StatusBadRequest)
		return
	}
	sw := sse.NewWriter(w)
	defer sw.Close()
	w.WriteHeader(http.StatusOK)
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
	ch, unsub := b.Subscribe(traceID)
	defer unsub()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if err := sw.Span(ev); err != nil {
				return
			}
		}
	}
}

// ToSpanEvent converte um RecordedSpan em domain.SpanEvent sanitizado.
func ToSpanEvent(r tracing.RecordedSpan) domain.SpanEvent {
	var durMs float64
	if r.EndUnixNano > r.StartUnixNano {
		durMs = float64(r.EndUnixNano-r.StartUnixNano) / 1e6
	}
	return domain.SpanEvent{
		TraceID:  r.TraceID,
		SpanID:   r.SpanID,
		ParentID: r.ParentSpanID,
		Name:     r.Name,
		Status:   r.Status,
		// #nosec G115 -- epoch em milissegundos cabe em int64 e é limitado abaixo; revisar em 2027-06-01
		StartUnix:  int64(min(r.StartUnixNano/1e6, 1<<63-1)),
		DurationMs: durMs,
		Attributes: sanitizeAttrs(r.Attributes),
	}
}

func sanitizeAttrs(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := maps.Clone(in)
	for k := range out {
		lk := strings.ToLower(k)
		if strings.HasSuffix(lk, "_tokens") || strings.HasSuffix(lk, "_dim") {
			continue
		}
		for _, s := range []string{"prompt", "content", "message", "embedding", "api_key", "apikey", "authorization", "token", "secret", "password", "cookie"} {
			if strings.Contains(lk, s) {
				out[k] = "[REDACTED]"
				break
			}
		}
	}
	return out
}

func validTraceID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
