// Package mcpresources expõe recursos MCP (pkg/mcp.Resource) com o estado da
// malha de microsserviços, disjuntores e métricas do gateway e do cache semântico.
package mcpresources

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/health"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/version"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

const (
	URIMeshStatus     = "mesh://status"
	URIGatewayMetrics = "metrics://gateway/prometheus"
	URICacheStats     = "metrics://cache/stats"

	defaultProbeTimeout = 2 * time.Second
)

// Options configura os recursos MCP de observabilidade e status da malha.
type Options struct {
	Probes       []health.Probe
	Breakers     map[string]*circuitbreaker.Breaker
	Metrics      *metrics.Gateway
	Cache        cache.Client
	ProbeTimeout time.Duration
	Logger       *slog.Logger
}

// MeshStatusReport consolida o estado do gateway, nós/probes conectados, disjuntores e cache.
type MeshStatusReport struct {
	Status        string                   `json:"status"`
	Version       string                   `json:"version"`
	UptimeSeconds int64                    `json:"uptime_seconds"`
	Services      map[string]health.Result `json:"services"`
	Breakers      map[string]string        `json:"breakers,omitempty"`
	Cache         *cache.StatsResult       `json:"cache,omitempty"`
	Timestamp     time.Time                `json:"timestamp"`
}

// Register registra os recursos MCP de status da malha e métricas no registry informado.
func Register(reg pkgmcp.Registry, opts Options) error {
	if reg == nil {
		return errors.New("mcpresources: registry não pode ser nil")
	}
	res := []pkgmcp.Resource{NewMeshStatusResource(opts)}
	if opts.Metrics != nil {
		res = append(res, NewGatewayMetricsResource(opts.Metrics))
	}
	if opts.Cache != nil {
		res = append(res, NewCacheStatsResource(opts.Cache))
	}
	for _, r := range res {
		if err := reg.RegisterResource(r); err != nil {
			return err
		}
	}
	return nil
}

// MeshStatusResource expõe `mesh://status` com probes paralelos, disjuntores e cache.
type MeshStatusResource struct {
	probes   []health.Probe
	breakers map[string]*circuitbreaker.Breaker
	cache    cache.Client
	timeout  time.Duration
	started  time.Time
	log      *slog.Logger
}

var _ pkgmcp.Resource = (*MeshStatusResource)(nil)

// NewMeshStatusResource cria o recurso MCP `mesh://status`.
func NewMeshStatusResource(opts Options) *MeshStatusResource {
	timeout := opts.ProbeTimeout
	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	probes := slices.Clone(opts.Probes)
	breakers := make(map[string]*circuitbreaker.Breaker, len(opts.Breakers))
	for k, b := range opts.Breakers {
		if b != nil {
			breakers[k] = b
		}
	}
	return &MeshStatusResource{
		probes: probes, breakers: breakers, cache: opts.Cache, timeout: timeout, started: time.Now(), log: log,
	}
}

func (r *MeshStatusResource) URI() string  { return URIMeshStatus }
func (r *MeshStatusResource) Name() string { return "mesh-status" }
func (r *MeshStatusResource) Description() string {
	return "Estado consolidado do gateway, nós conectados, disjuntores e cache semântico."
}
func (r *MeshStatusResource) MimeType() string { return "application/json" }

// Read executa os probes em paralelo com timeout limitado e serializa o relatório sanitizado.
func (r *MeshStatusResource) Read(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	type outcome struct {
		i   int
		err error
		dur time.Duration
	}
	done := make(chan outcome, len(r.probes))
	for i, p := range r.probes {
		go func(idx int, probe health.Probe) {
			start := time.Now()
			err := probe.Check(pctx)
			done <- outcome{idx, err, time.Since(start)}
		}(i, p)
	}

	results := make([]health.Result, len(r.probes))
	errs := make([]error, len(r.probes))
	for i := range results {
		results[i] = health.Result{Status: health.StatusTimeout, DurationMS: r.timeout.Milliseconds()}
		errs[i] = context.DeadlineExceeded
	}
collect:
	for range r.probes {
		select {
		case o := <-done:
			st := health.StatusOK
			if errors.Is(o.err, context.DeadlineExceeded) {
				st = health.StatusTimeout
			} else if o.err != nil {
				st = health.StatusFail
			}
			results[o.i], errs[o.i] = health.Result{Status: st, DurationMS: o.dur.Milliseconds()}, o.err
		case <-pctx.Done():
			break collect
		}
	}

	rep := MeshStatusReport{
		Status:        health.StatusOK,
		Version:       version.Version,
		UptimeSeconds: int64(time.Since(r.started).Seconds()),
		Services:      make(map[string]health.Result, len(r.probes)),
		Timestamp:     time.Now().UTC(),
	}
	for i, p := range r.probes {
		rep.Services[p.Name()] = results[i]
		if results[i].Status != health.StatusOK {
			rep.Status = "degraded"
			r.log.WarnContext(ctx, "mcpresources: probe da malha falhou", "probe", p.Name(), "status", results[i].Status, "err", errs[i])
		}
	}
	if len(r.breakers) > 0 {
		rep.Breakers = make(map[string]string, len(r.breakers))
		for name, b := range r.breakers {
			st := b.State()
			rep.Breakers[name] = st.String()
			if st != circuitbreaker.Closed {
				rep.Status = "degraded"
			}
		}
	}
	if r.cache != nil {
		if st, err := r.cache.Stats(pctx); err != nil {
			rep.Status = "degraded"
			r.log.WarnContext(ctx, "mcpresources: falha ao coletar stats do cache", "err", err)
		} else {
			rep.Cache = st
		}
	}
	return json.Marshal(rep)
}

// GatewayMetricsResource expõe `metrics://gateway/prometheus` no formato texto 0.0.4.
type GatewayMetricsResource struct{ g *metrics.Gateway }

var _ pkgmcp.Resource = (*GatewayMetricsResource)(nil)

// NewGatewayMetricsResource cria o recurso MCP para métricas Prometheus do gateway.
func NewGatewayMetricsResource(g *metrics.Gateway) *GatewayMetricsResource {
	return &GatewayMetricsResource{g: g}
}

func (r *GatewayMetricsResource) URI() string  { return URIGatewayMetrics }
func (r *GatewayMetricsResource) Name() string { return "gateway-metrics" }
func (r *GatewayMetricsResource) Description() string {
	return "Métricas Prometheus do Flow Gateway (HTTP, TTFT, LLM e cache)."
}
func (r *GatewayMetricsResource) MimeType() string { return "text/plain; version=0.0.4; charset=utf-8" }
func (r *GatewayMetricsResource) Read(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.g == nil {
		return nil, errors.New("mcpresources: metrics gateway nil")
	}
	var buf bytes.Buffer
	if err := r.g.WriteText(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// CacheStatsResource expõe `metrics://cache/stats` em JSON a partir de pkg/client/cache.Client.
type CacheStatsResource struct{ client cache.Client }

var _ pkgmcp.Resource = (*CacheStatsResource)(nil)

// NewCacheStatsResource cria o recurso MCP para estatísticas do cache semântico.
func NewCacheStatsResource(c cache.Client) *CacheStatsResource { return &CacheStatsResource{client: c} }

func (r *CacheStatsResource) URI() string  { return URICacheStats }
func (r *CacheStatsResource) Name() string { return "cache-stats" }
func (r *CacheStatsResource) Description() string {
	return "Estatísticas de ocupação, hits e misses do semantic-cache-rs."
}
func (r *CacheStatsResource) MimeType() string { return "application/json" }
func (r *CacheStatsResource) Read(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.client == nil {
		return nil, errors.New("mcpresources: cache client nil")
	}
	stats, err := r.client.Stats(ctx)
	if err != nil {
		return nil, err
	}
	return json.Marshal(stats)
}
