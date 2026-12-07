// Package cancellation implementa detecção imediata de encerramento downstream
// em streams SSE e propagação cooperativa do cancelamento para o upstream,
// integrando-se com server.ShuttingDown, internal/sse, internal/ssemux e
// pipeline/openrouter.
package cancellation

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/server"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ssemux"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

var (
	ErrClientDisconnected = errors.New("cancellation: cliente downstream encerrou a conexão")
	ErrServerShutdown     = errors.New("cancellation: servidor em encerramento gracioso")
	ErrWriteFailed        = errors.New("cancellation: falha ao enviar evento SSE ao cliente")
	ErrNoConsumers        = errors.New("cancellation: todos os consumidores obrigatórios desconectaram")
)

type (
	// PumpOptions configura o envio cooperativo de eventos SSE com heartbeat.
	PumpOptions struct {
		HeartbeatInterval time.Duration
		OnCancel          context.CancelCauseFunc
	}
	// GuardStats expõe a contagem atual de consumidores em UpstreamGuard.
	GuardStats struct {
		RequiredActive, OptionalActive int
		Cancelled                      bool
		Cause                          error
	}
	// UpstreamGuard coordena o cancelamento do upstream quando múltiplos
	// consumidores compartilham um mesmo stream (ex.: UI obrigatória + log).
	UpstreamGuard struct {
		ctx                    context.Context
		cancel                 context.CancelCauseFunc
		mu                     sync.Mutex
		reqActive, optActive   int
		hadRequired, cancelled bool
	}
)

// Reason devolve a causa de cancelamento do contexto (ou ctx.Err()).
func Reason(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return ctx.Err()
}

// WatchRequest cria um contexto derivado de ctx que cancela imediatamente quando
// o cliente downstream desconecta (ErrClientDisconnected) ou quando
// server.ShuttingDown(ctx) fecha (ErrServerShutdown).
func WatchRequest(ctx context.Context) (context.Context, context.CancelCauseFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	outCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	propagate := func() {
		cause := context.Cause(ctx)
		if errors.Is(cause, context.Canceled) {
			cause = ErrClientDisconnected
		}
		cancel(cause)
	}
	if ctx.Err() != nil {
		propagate()
		return outCtx, cancel
	}
	stopReq := context.AfterFunc(ctx, propagate)
	if sd := server.ShuttingDown(ctx); sd != nil {
		go func() {
			select {
			case <-sd:
				cancel(ErrServerShutdown)
			case <-outCtx.Done():
			}
		}()
	}
	return outCtx, func(cause error) {
		stopReq()
		cancel(cause)
	}
}

// RelayChunks encaminha chunks do contrato openrouter/pipeline para w como SSE,
// propagando desconexão imediata, shutdown do servidor e falhas de heartbeat.
func RelayChunks(ctx context.Context, w http.ResponseWriter, chunks <-chan domain.StreamChunk, errs <-chan error, opts PumpOptions) error {
	evCh, errCh, stop := make(chan ssemux.Event), make(chan error, 1), make(chan struct{})
	defer close(stop)
	go func() {
		defer close(evCh)
		defer close(errCh)
		var seq uint64
		for chunks != nil {
			select {
			case <-stop:
				return
			case c, ok := <-chunks:
				if !ok {
					chunks = nil
					continue
				}
				seq++
				select {
				case evCh <- ssemux.Event{Seq: seq, Chunk: c}:
				case <-stop:
					return
				}
			}
		}
		if errs != nil {
			select {
			case err := <-errs:
				if err != nil {
					errCh <- err
				}
			case <-stop:
			}
		}
	}()
	return relayLoop(ctx, w, evCh, errCh, opts)
}

// RelaySubscription encaminha eventos de *ssemux.Subscription para w preservando
// Event.Seq (Last-Event-ID) e fechando sub imediatamente no disconnect.
func RelaySubscription(ctx context.Context, w http.ResponseWriter, sub *ssemux.Subscription, opts PumpOptions) error {
	if sub == nil {
		return errors.New("cancellation: subscription nil")
	}
	defer sub.Close()
	return relayLoop(ctx, w, sub.Chunks(), sub.Err(), opts)
}

func relayLoop(ctx context.Context, w http.ResponseWriter, evCh <-chan ssemux.Event, errCh <-chan error, opts PumpOptions) error {
	if w == nil {
		return errors.New("cancellation: ResponseWriter nil")
	}
	rctx, cancel := WatchRequest(ctx)
	defer cancel(nil)
	notify := func(cause error) error {
		cancel(cause)
		if opts.OnCancel != nil {
			opts.OnCancel(cause)
		}
		return cause
	}
	if rctx.Err() != nil {
		return notify(Reason(rctx))
	}

	sw := sse.NewWriter(w)
	defer sw.Close()
	rc := http.NewResponseController(w)
	var hb <-chan time.Time
	var timer *time.Timer
	if opts.HeartbeatInterval > 0 {
		timer = time.NewTimer(opts.HeartbeatInterval)
		defer timer.Stop()
		hb = timer.C
	}
	for {
		select {
		case <-rctx.Done():
			return notify(Reason(rctx))
		case ev, ok := <-evCh:
			if !ok {
				return finishRelay(rctx, errCh, notify)
			}
			if err := sw.Chunk(ev.Seq, ev.Chunk); err != nil {
				return notify(errors.Join(ErrWriteFailed, err))
			}
			if timer != nil {
				timer.Reset(opts.HeartbeatInterval)
			}
		case <-hb:
			if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil {
				return notify(errors.Join(ErrClientDisconnected, err))
			}
			if err := rc.Flush(); err != nil {
				return notify(errors.Join(ErrClientDisconnected, err))
			}
			timer.Reset(opts.HeartbeatInterval)
		}
	}
}

func finishRelay(rctx context.Context, errCh <-chan error, notify func(error) error) error {
	if errCh == nil {
		return nil
	}
	select {
	case err := <-errCh:
		if err != nil {
			return notify(err)
		}
		return nil
	case <-rctx.Done():
		return notify(Reason(rctx))
	}
}

// NewUpstreamGuard cria um escopo cooperativo de cancelamento para upstream.
func NewUpstreamGuard(parent context.Context) *UpstreamGuard {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancelCause(parent)
	return &UpstreamGuard{ctx: ctx, cancel: cancel}
}

func (g *UpstreamGuard) Context() context.Context { return g.ctx }

func (g *UpstreamGuard) Cancel(cause error) {
	g.mu.Lock()
	g.cancelled = true
	g.mu.Unlock()
	g.cancel(cause)
}

// Join registra um consumidor no escopo. Quando todos os consumidores
// obrigatórios (required=true) desconectam ou chamam leave(), o upstream é
// cancelado com ErrNoConsumers.
func (g *UpstreamGuard) Join(consumerCtx context.Context, required bool) (context.Context, func()) {
	if consumerCtx == nil {
		consumerCtx = context.Background()
	}
	g.mu.Lock()
	if required {
		g.reqActive++
		g.hadRequired = true
	} else {
		g.optActive++
	}
	g.mu.Unlock()

	var once sync.Once
	doRelease := func() {
		once.Do(func() {
			g.mu.Lock()
			if required {
				g.reqActive--
			} else {
				g.optActive--
			}
			shouldCancel := required && g.hadRequired && g.reqActive == 0 && !g.cancelled
			if shouldCancel {
				g.cancelled = true
			}
			g.mu.Unlock()
			if shouldCancel {
				g.cancel(ErrNoConsumers)
			}
		})
	}
	if consumerCtx.Err() != nil {
		doRelease()
		return g.ctx, func() {}
	}
	stop := context.AfterFunc(consumerCtx, doRelease)
	return g.ctx, func() { stop(); doRelease() }
}

func (g *UpstreamGuard) Stats() GuardStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return GuardStats{RequiredActive: g.reqActive, OptionalActive: g.optActive, Cancelled: g.cancelled || g.ctx.Err() != nil, Cause: Reason(g.ctx)}
}
