package router

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

type (
	// Selector é satisfeito por *Engine e *Reloadable.
	Selector interface {
		Select(req *domain.ChatCompletionRequest, opts SelectOptions) (Decision, error)
	}
	// Snapshot descreve a tabela de rotas ativa.
	Snapshot struct {
		Version  uint64
		LoadedAt time.Time
		Policy   Policy
		Weights  Weights
		Profiles []ModelProfile
	}
	// Reloadable troca a Engine atomicamente: Select nunca bloqueia nem vê uma
	// tabela parcial, e Reload só publica uma configuração que passou em New.
	Reloadable struct {
		cur      atomic.Pointer[loaded]
		mu       sync.Mutex // serializa Reload para a versão ser monotônica
		latency  LatencyOracle
		breakers BreakerLookup
		now      func() time.Time
	}
	loaded struct {
		engine   *Engine
		version  uint64
		loadedAt time.Time
	}
)

var _, _ Selector = (*Engine)(nil), (*Reloadable)(nil)

// NewReloadable cria a Engine inicial (versão 1). Latency e Breakers de opts
// valem para todas as recargas que não trouxerem os seus.
func NewReloadable(opts Options) (*Reloadable, error) {
	r := &Reloadable{latency: opts.Latency, breakers: opts.Breakers, now: time.Now}
	if _, err := r.Reload(opts); err != nil {
		return nil, err
	}
	return r, nil
}

// Select delega à Engine ativa.
func (r *Reloadable) Select(req *domain.ChatCompletionRequest, opts SelectOptions) (Decision, error) {
	return r.cur.Load().engine.Select(req, opts)
}

// Reload valida opts e, se válida, publica a nova Engine com versão incrementada;
// em erro a tabela ativa permanece intacta.
func (r *Reloadable) Reload(opts Options) (Snapshot, error) {
	e, err := New(r.withDeps(opts))
	if err != nil {
		return Snapshot{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var v uint64 = 1
	if old := r.cur.Load(); old != nil {
		v = old.version + 1
	}
	l := &loaded{engine: e, version: v, loadedAt: r.now()}
	r.cur.Store(l)
	return l.snapshot(), nil
}

// Snapshot devolve uma cópia da tabela ativa.
func (r *Reloadable) Snapshot() Snapshot { return r.cur.Load().snapshot() }

func (r *Reloadable) withDeps(opts Options) Options {
	if opts.Latency == nil {
		opts.Latency = r.latency
	}
	if opts.Breakers == nil {
		opts.Breakers = r.breakers
	}
	return opts
}

func (l *loaded) snapshot() Snapshot {
	return Snapshot{Version: l.version, LoadedAt: l.loadedAt, Policy: l.engine.policy, Weights: l.engine.weights, Profiles: slices.Clone(l.engine.profiles)}
}
