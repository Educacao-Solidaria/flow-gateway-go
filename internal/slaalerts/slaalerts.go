// Package slaalerts detecta violações de SLA em janela deslizante (TTFT > 800 ms
// e taxa de erros > 1%), com guarda de amostra mínima, deduplicação por cooldown
// e callbacks estruturados sem expor prompts ou segredos.
package slaalerts

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"
)

const (
	DefaultWindow         = time.Minute
	DefaultTTFTThreshold  = 800 * time.Millisecond
	DefaultTTFTPercentile = 0.95
	DefaultMaxErrorRate   = 0.01
	DefaultMinSamples     = 20
	DefaultCooldown       = 30 * time.Second
)

// ViolationKind identifica o tipo de violação de SLA detectada.
type ViolationKind string

const (
	ViolationTTFT      ViolationKind = "ttft_exceeded"
	ViolationErrorRate ViolationKind = "error_rate_exceeded"
)

type (
	// Alert descreve uma violação de SLA emitida pelo Detector.
	Alert struct {
		Kind      ViolationKind `json:"kind"`
		Model     string        `json:"model"`
		Observed  float64       `json:"observed"`
		Threshold float64       `json:"threshold"`
		Samples   int           `json:"samples"`
		Window    time.Duration `json:"window"`
		Timestamp time.Time     `json:"timestamp"`
	}
	// WindowStats resume a janela atual de um modelo.
	WindowStats struct {
		Total, Errors, TTFTCount int
		ErrorRate                float64
		TTFTP95                  time.Duration
	}
	// Options configura o Detector; campos zero assumem os padrões Default*.
	Options struct {
		Window           time.Duration
		TTFTThreshold    time.Duration
		TTFTPercentile   float64
		SingleBreachTTFT bool
		MaxErrorRate     float64
		MinSamples       int
		Cooldown         time.Duration
		Now              func() time.Time
		Logger           *slog.Logger
		OnAlert          func(Alert)
	}
	sample struct {
		at      time.Time
		ttft    time.Duration
		hasTTFT bool
		isErr   bool
	}
	alertKey struct {
		kind  ViolationKind
		model string
	}
	// Detector avalia amostras em janela deslizante; seguro para uso concorrente.
	Detector struct {
		opts      Options
		log       *slog.Logger
		mu        sync.Mutex
		samples   map[string][]sample
		lastFired map[alertKey]time.Time
		alerts    []Alert
	}
)

// New valida opts e cria o Detector.
func New(opts Options) (*Detector, error) {
	if opts.Window < 0 || opts.TTFTThreshold < 0 || opts.TTFTPercentile < 0 || opts.TTFTPercentile > 1 ||
		opts.MaxErrorRate < 0 || opts.MaxErrorRate > 1 || opts.MinSamples < 0 || opts.Cooldown < 0 {
		return nil, errors.New("slaalerts: opções inválidas")
	}
	opts.Window = cmp.Or(opts.Window, DefaultWindow)
	opts.TTFTThreshold = cmp.Or(opts.TTFTThreshold, DefaultTTFTThreshold)
	if opts.TTFTPercentile == 0 {
		opts.TTFTPercentile = DefaultTTFTPercentile
	}
	if opts.MaxErrorRate == 0 {
		opts.MaxErrorRate = DefaultMaxErrorRate
	}
	opts.MinSamples = cmp.Or(opts.MinSamples, DefaultMinSamples)
	opts.Cooldown = cmp.Or(opts.Cooldown, DefaultCooldown)
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Detector{
		opts:      opts,
		log:       cmp.Or(opts.Logger, slog.Default()),
		samples:   make(map[string][]sample),
		lastFired: make(map[alertKey]time.Time),
	}, nil
}

// ObserveTTFT registra o tempo até o primeiro token e avalia violação de TTFT.
func (d *Detector) ObserveTTFT(model string, ttft time.Duration) {
	if d == nil || ttft < 0 {
		return
	}
	model = cmp.Or(model, "unknown")
	now := d.opts.Now()

	d.mu.Lock()
	list := append(d.prune(model, now), sample{at: now, ttft: ttft, hasTTFT: true})
	d.samples[model] = list

	var alert *Alert
	if d.opts.SingleBreachTTFT && ttft > d.opts.TTFTThreshold {
		alert = d.tryAlert(now, ViolationTTFT, model, float64(ttft.Microseconds())/1000.0, float64(d.opts.TTFTThreshold.Microseconds())/1000.0, 1)
	} else if !d.opts.SingleBreachTTFT {
		if p, n := percentileTTFT(list, d.opts.TTFTPercentile); n >= d.opts.MinSamples && p > d.opts.TTFTThreshold {
			alert = d.tryAlert(now, ViolationTTFT, model, float64(p.Microseconds())/1000.0, float64(d.opts.TTFTThreshold.Microseconds())/1000.0, n)
		}
	}
	d.mu.Unlock()
	d.emit(alert)
}

// LLMRequest registra o resultado de uma chamada ao LLM e avalia violação da taxa de erro.
// context.Canceled (desistência do cliente) não conta como erro de SLA.
func (d *Detector) LLMRequest(model string, err error) {
	if d == nil {
		return
	}
	model = cmp.Or(model, "unknown")
	now := d.opts.Now()
	isErr := err != nil && !errors.Is(err, context.Canceled)

	d.mu.Lock()
	list := append(d.prune(model, now), sample{at: now, isErr: isErr})
	d.samples[model] = list

	total, errs := countErrors(list)
	var alert *Alert
	if total >= d.opts.MinSamples {
		rate := float64(errs) / float64(total)
		if rate > d.opts.MaxErrorRate {
			alert = d.tryAlert(now, ViolationErrorRate, model, rate, d.opts.MaxErrorRate, total)
		}
	}
	d.mu.Unlock()
	d.emit(alert)
}

// Snapshot devolve as estatísticas atuais da janela deslizante para model.
func (d *Detector) Snapshot(model string) WindowStats {
	model = cmp.Or(model, "unknown")
	now := d.opts.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	list := d.prune(model, now)
	d.samples[model] = list
	total, errs := countErrors(list)
	p95, ttftN := percentileTTFT(list, d.opts.TTFTPercentile)
	var rate float64
	if total > 0 {
		rate = float64(errs) / float64(total)
	}
	return WindowStats{Total: total, Errors: errs, TTFTCount: ttftN, ErrorRate: rate, TTFTP95: p95}
}

// Alerts devolve uma cópia dos alertas emitidos até agora.
func (d *Detector) Alerts() []Alert {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.alerts)
}

func (d *Detector) prune(model string, now time.Time) []sample {
	cutoff := now.Add(-d.opts.Window)
	list := d.samples[model]
	i := 0
	for i < len(list) && list[i].at.Before(cutoff) {
		i++
	}
	if i == 0 {
		return list
	}
	return slices.Delete(list, 0, i)
}

func (d *Detector) tryAlert(now time.Time, kind ViolationKind, model string, obs, thresh float64, samples int) *Alert {
	k := alertKey{kind: kind, model: model}
	if last, ok := d.lastFired[k]; ok && now.Sub(last) < d.opts.Cooldown {
		return nil
	}
	d.lastFired[k] = now
	al := Alert{Kind: kind, Model: model, Observed: obs, Threshold: thresh, Samples: samples, Window: d.opts.Window, Timestamp: now}
	d.alerts = append(d.alerts, al)
	return &al
}

func (d *Detector) emit(al *Alert) {
	if al == nil {
		return
	}
	d.log.Warn("slaalerts: violação de SLA detectada",
		"kind", al.Kind, "model", al.Model, "observed", al.Observed, "threshold", al.Threshold, "samples", al.Samples)
	if d.opts.OnAlert != nil {
		d.opts.OnAlert(*al)
	}
}

func countErrors(list []sample) (total, errs int) {
	for _, s := range list {
		if s.hasTTFT {
			continue
		}
		total++
		if s.isErr {
			errs++
		}
	}
	return total, errs
}

func percentileTTFT(list []sample, pct float64) (time.Duration, int) {
	var vals []time.Duration
	for _, s := range list {
		if s.hasTTFT {
			vals = append(vals, s.ttft)
		}
	}
	if len(vals) == 0 {
		return 0, 0
	}
	slices.Sort(vals)
	idx := int(math.Ceil(pct*float64(len(vals)))) - 1
	idx = min(max(idx, 0), len(vals)-1)
	return vals[idx], len(vals)
}
