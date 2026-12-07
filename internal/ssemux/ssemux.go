// Package ssemux implementa um muxer de streams SSE para broadcast simultâneo
// (ex.: UI e gravador de log), com replay via ringbuffer por Last-Event-ID e
// isolamento de consumidores lentos sem bloquear o upstream.
package ssemux

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ringbuffer"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

const DefaultRingCapacity, DefaultBufferSize, DefaultMaxStreams = 256, 64, 4096

var (
	ErrStreamNotFound = errors.New("ssemux: stream não encontrado")
	ErrStreamExists   = errors.New("ssemux: stream já existe")
	ErrStreamClosed   = errors.New("ssemux: stream encerrado")
	ErrSlowConsumer   = errors.New("ssemux: consumidor lento desconectado")
	ErrMaxStreams     = errors.New("ssemux: limite de streams ativos atingido")
)

const SlowDisconnect, SlowDropNewest SlowPolicy = 0, 1 // políticas de backpressure para assinante lento

type (
	SlowPolicy uint8
	Event      struct {
		Seq   uint64
		Chunk domain.StreamChunk
	}
	Options struct {
		MaxStreams, RingCapacity, BufferSize int
	}
	SubscribeOptions struct {
		AfterSeq   uint64
		BufferSize int
		SlowPolicy SlowPolicy
	}
	Stats struct {
		ActiveStreams, ActiveConsumers            int
		ChunksIn, DroppedConsumers, DroppedEvents uint64
	}
	Stream struct {
		cfg               Options
		ring              *ringbuffer.Ring[domain.StreamChunk]
		pumpCtx           context.Context
		cancel            context.CancelCauseFunc
		pumpDone          chan struct{}
		mu                sync.Mutex
		subs              map[uint64]*Subscription
		nextSubID         uint64
		completed, closed bool
		terminalErr       error
		stats             Stats
	}
	Subscription struct {
		Truncated bool
		id        uint64
		stream    *Stream
		policy    SlowPolicy
		ch        chan Event
		errCh     chan error
		stop      func() bool
		closeOnce sync.Once
		dropped   atomic.Uint64
	}
	Muxer struct {
		opts    Options
		mu      sync.Mutex
		streams map[string]*Stream
		closed  bool
	}
)

func (o Options) normalize() (Options, error) {
	if o.MaxStreams < 0 || o.RingCapacity < 0 || o.BufferSize < 0 {
		return Options{}, errors.New("ssemux: opções negativas são inválidas")
	}
	return Options{cmp.Or(o.MaxStreams, DefaultMaxStreams), cmp.Or(o.RingCapacity, DefaultRingCapacity), cmp.Or(o.BufferSize, DefaultBufferSize)}, nil
}

// NewStream inicia um broadcaster para (in, inErr) compatível com openrouter/SSE.
func NewStream(ctx context.Context, in <-chan domain.StreamChunk, inErr <-chan error, opts Options) (*Stream, error) {
	if ctx == nil || in == nil {
		return nil, errors.New("ssemux: ctx e canal de chunks são obrigatórios")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg, err := opts.normalize()
	if err != nil {
		return nil, err
	}
	ring, err := ringbuffer.New[domain.StreamChunk](cfg.RingCapacity)
	if err != nil {
		return nil, err
	}
	pctx, cancel := context.WithCancelCause(ctx)
	s := &Stream{cfg: cfg, ring: ring, pumpCtx: pctx, cancel: cancel, pumpDone: make(chan struct{}), subs: map[uint64]*Subscription{}}
	go s.pump(in, inErr)
	return s, nil
}

func (s *Stream) Close() { s.beginClose(); <-s.pumpDone }

// Subscribe registra um assinante com replay do ringbuffer a partir de AfterSeq.
func (s *Stream) Subscribe(ctx context.Context, opts SubscribeOptions) (*Subscription, error) {
	if ctx == nil || opts.BufferSize < 0 || opts.SlowPolicy > SlowDropNewest {
		return nil, errors.New("ssemux: assinatura inválida")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrStreamClosed
	}
	replay, complete := s.ring.Since(opts.AfterSeq)
	s.nextSubID++
	sub := &Subscription{
		Truncated: !complete, id: s.nextSubID, stream: s, policy: opts.SlowPolicy,
		ch: make(chan Event, cmp.Or(opts.BufferSize, s.cfg.BufferSize)+len(replay)), errCh: make(chan error, 1),
	}
	for _, re := range replay {
		sub.ch <- Event{Seq: re.Seq, Chunk: re.Value}
	}
	if s.completed {
		sub.close(s.terminalErr)
		return sub, nil
	}
	sub.stop = context.AfterFunc(ctx, func() { s.evictSub(sub.id, context.Cause(ctx)) })
	s.subs[sub.id] = sub
	return sub, nil
}

func (s *Stream) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	st.ActiveConsumers = len(s.subs)
	return st
}

func (s *Stream) beginClose() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.closeSubs(ErrStreamClosed)
	}
	s.mu.Unlock()
	s.cancel(ErrStreamClosed)
}

func (s *Stream) closeSubs(err error) {
	for id, sub := range s.subs {
		delete(s.subs, id)
		sub.close(err)
	}
}

func (s *Stream) evictSub(id uint64, err error) {
	s.mu.Lock()
	if sub, ok := s.subs[id]; ok {
		delete(s.subs, id)
		sub.close(err)
	}
	s.mu.Unlock()
}

func (s *Stream) pump(in <-chan domain.StreamChunk, inErr <-chan error) {
	defer close(s.pumpDone)
	defer s.cancel(nil)
	var err error
	for open := true; open && err == nil; {
		select {
		case <-s.pumpCtx.Done():
			err = context.Cause(s.pumpCtx)
		case c, ok := <-in:
			if open = ok; ok {
				s.broadcast(c)
			}
		}
	}
	if err == nil && inErr != nil {
		select {
		case err = <-inErr:
		case <-s.pumpCtx.Done():
			err = context.Cause(s.pumpCtx)
		}
	}
	s.mu.Lock()
	s.completed, s.terminalErr = true, err
	s.closeSubs(err)
	s.mu.Unlock()
}

func (s *Stream) broadcast(c domain.StreamChunk) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	seq := s.ring.Push(c)
	s.stats.ChunksIn++
	ev := Event{Seq: seq, Chunk: c}
	for id, sub := range s.subs {
		select {
		case sub.ch <- ev:
		default:
			if sub.policy == SlowDisconnect {
				delete(s.subs, id)
				s.stats.DroppedConsumers++
				sub.close(ErrSlowConsumer)
			} else {
				sub.dropped.Add(1)
				s.stats.DroppedEvents++
			}
		}
	}
	s.mu.Unlock()
}

func (sub *Subscription) Chunks() <-chan Event { return sub.ch }
func (sub *Subscription) Err() <-chan error    { return sub.errCh }
func (sub *Subscription) Dropped() uint64      { return sub.dropped.Load() }
func (sub *Subscription) Close()               { sub.stream.evictSub(sub.id, context.Canceled) }

func (sub *Subscription) close(err error) {
	sub.closeOnce.Do(func() {
		if sub.stop != nil {
			sub.stop()
		}
		if err != nil {
			sub.errCh <- err
		}
		close(sub.errCh)
		close(sub.ch)
	})
}

// NewMuxer cria um distribuidor multi-stream pronto para uso concorrente.
func NewMuxer(opts Options) (*Muxer, error) {
	cfg, err := opts.normalize()
	if err != nil {
		return nil, err
	}
	return &Muxer{opts: cfg, streams: map[string]*Stream{}}, nil
}

// Open registra e inicia o broadcast de um stream identificado por id.
func (m *Muxer) Open(ctx context.Context, id string, in <-chan domain.StreamChunk, inErr <-chan error) (*Stream, error) {
	if strings.TrimSpace(id) == "" || len(id) > 256 {
		return nil, errors.New("ssemux: stream_id inválido")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrStreamClosed
	}
	if m.streams[id] != nil {
		return nil, ErrStreamExists
	}
	if len(m.streams) >= m.opts.MaxStreams {
		return nil, ErrMaxStreams
	}
	st, err := NewStream(ctx, in, inErr, m.opts)
	if err == nil {
		m.streams[id] = st
	}
	return st, err
}

func (m *Muxer) Subscribe(ctx context.Context, id string, opts SubscribeOptions) (*Subscription, error) {
	m.mu.Lock()
	closed, st := m.closed, m.streams[id]
	m.mu.Unlock()
	if closed {
		return nil, ErrStreamClosed
	}
	if st == nil {
		return nil, ErrStreamNotFound
	}
	return st.Subscribe(ctx, opts)
}

func (m *Muxer) CloseStream(id string) error {
	m.mu.Lock()
	st, ok := m.streams[id]
	delete(m.streams, id)
	m.mu.Unlock()
	if !ok {
		return ErrStreamNotFound
	}
	st.Close()
	return nil
}

func (m *Muxer) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	streams := slices.Collect(maps.Values(m.streams))
	clear(m.streams)
	m.mu.Unlock()
	for _, st := range streams {
		st.beginClose()
	}
	for _, st := range streams {
		select {
		case <-st.pumpDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (m *Muxer) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := Stats{ActiveStreams: len(m.streams)}
	for _, s := range m.streams {
		ss := s.Stats()
		st.ActiveConsumers, st.DroppedConsumers, st.DroppedEvents, st.ChunksIn = st.ActiveConsumers+ss.ActiveConsumers, st.DroppedConsumers+ss.DroppedConsumers, st.DroppedEvents+ss.DroppedEvents, st.ChunksIn+ss.ChunksIn
	}
	return st
}
