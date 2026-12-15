package tracing

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SpanKind identifica o papel do span no trace distribuído (convenção OTel).
type SpanKind string

const (
	KindInternal SpanKind = "INTERNAL"
	KindServer   SpanKind = "SERVER"
	KindClient   SpanKind = "CLIENT"
	StatusOK              = "OK"
	StatusError           = "ERROR"
	maxAttrLen            = 256
)

type (
	// RecordedSpan é a representação imutável e sanitizada de um span concluído.
	RecordedSpan struct {
		TraceID       string            `json:"traceId"`
		SpanID        string            `json:"spanId"`
		ParentSpanID  string            `json:"parentSpanId,omitempty"`
		Name          string            `json:"name"`
		Kind          SpanKind          `json:"kind"`
		StartUnixNano uint64            `json:"startTimeUnixNano"`
		EndUnixNano   uint64            `json:"endTimeUnixNano"`
		Status        string            `json:"status"`
		StatusMessage string            `json:"statusMessage,omitempty"`
		Attributes    map[string]string `json:"attributes,omitempty"`
	}
	// Exporter exporta lotes de spans concluídos (ex.: OTLP HTTP ou InMemory).
	Exporter interface {
		ExportSpans(ctx context.Context, spans []RecordedSpan) error
		Shutdown(ctx context.Context) error
	}
	// Config configura o Provider de tracing OpenTelemetry do gateway.
	Config struct {
		ServiceName, ServiceVersion string
		SampleRatio                 float64
		AlwaysOff                   bool
		BatchSize                   int
		FlushInterval               time.Duration
		Exporter                    Exporter
		Logger                      *slog.Logger
	}
	// Provider gerencia criação, amostragem e exportação em lote de spans.
	Provider struct {
		cfg      Config
		log      *slog.Logger
		mu       sync.Mutex
		closed   bool
		ch       chan RecordedSpan
		done     chan struct{}
		stopOnce sync.Once
	}
	// Span representa um span ativo; seguro para uso concorrente até End().
	Span struct {
		prov              *Provider
		sc                SpanContext
		parentSpan, name  string
		kind              SpanKind
		start             time.Time
		mu                sync.Mutex
		ended             bool
		status, statusMsg string
		attrs             map[string]string
	}
	providerKey struct{}
)

// WithProvider anexa p ao contexto para criação de spans filhos em camadas internas.
func WithProvider(ctx context.Context, p *Provider) context.Context {
	return context.WithValue(cmp.Or(ctx, context.Background()), providerKey{}, p)
}

// ProviderFromContext recupera o Provider de ctx (nil se ausente).
func ProviderFromContext(ctx context.Context) *Provider {
	if ctx == nil {
		return nil
	}
	p, _ := ctx.Value(providerKey{}).(*Provider)
	return p
}

// NewProvider cria e inicia o processador em lote do Provider.
func NewProvider(cfg Config) (*Provider, error) {
	if cfg.SampleRatio < 0 || cfg.SampleRatio > 1 {
		return nil, errors.New("tracing: SampleRatio deve estar entre 0 e 1")
	}
	cfg.ServiceName, cfg.BatchSize, cfg.FlushInterval = cmp.Or(cfg.ServiceName, "flow-gateway"), cmp.Or(cfg.BatchSize, 64), cmp.Or(cfg.FlushInterval, 2*time.Second)
	p := &Provider{cfg: cfg, log: cmp.Or(cfg.Logger, slog.Default()), ch: make(chan RecordedSpan, cfg.BatchSize*4), done: make(chan struct{})}
	go p.loop()
	return p, nil
}

// Start inicia um span filho do SpanContext em ctx (ou um novo trace) e devolve o ctx atualizado.
func (p *Provider) Start(ctx context.Context, name string, kind ...SpanKind) (context.Context, *Span) {
	ctx = cmp.Or(ctx, context.Background())
	parent, hasParent := FromContext(ctx)
	sc, parentSpan := New(), ""
	if hasParent {
		sc = SpanContext{TraceID: parent.TraceID, Sampled: parent.Sampled, State: parent.State}
		randomID(sc.SpanID[:])
		parentSpan = parent.SpanID.String()
	} else {
		sc.Sampled = p != nil && !p.cfg.AlwaysOff && (p.cfg.SampleRatio == 0 || p.cfg.SampleRatio >= 1 ||
			binary.BigEndian.Uint64(sc.TraceID[8:16]) <= uint64(p.cfg.SampleRatio*float64(^uint64(0))))
	}
	if p != nil && p.cfg.AlwaysOff {
		sc.Sampled = false
	}
	k := KindInternal
	if len(kind) > 0 && kind[0] != "" {
		k = kind[0]
	}
	sp := &Span{prov: p, sc: sc, parentSpan: parentSpan, name: name, kind: k, start: time.Now(), status: StatusOK, attrs: make(map[string]string)}
	return WithContext(ctx, sc), sp
}

func (s *Span) SetAttribute(k, v string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ended {
		s.attrs[k] = sanitizeAttr(k, v)
	}
}
func (s *Span) SetAttributes(attrs map[string]string) {
	for k, v := range attrs {
		s.SetAttribute(k, v)
	}
}
func (s *Span) RecordError(err error) {
	if s != nil && err != nil {
		s.SetStatus(StatusError, err.Error())
	}
}
func (s *Span) SetStatus(status, msg string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ended {
		s.status, s.statusMsg = status, sanitizeAttr("", msg)
	}
}

// End finaliza o span e o envia ao processador em lote (idempotente).
func (s *Span) End() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	rec := RecordedSpan{
		TraceID: s.sc.TraceID.String(), SpanID: s.sc.SpanID.String(), ParentSpanID: s.parentSpan,
		Name: s.name, Kind: s.kind, StartUnixNano: uint64(max(s.start.UnixNano(), 0)),
		EndUnixNano: uint64(max(time.Now().UnixNano(), 0)), Status: s.status, StatusMessage: s.statusMsg, Attributes: maps.Clone(s.attrs),
	}
	s.mu.Unlock()
	if s.prov != nil && s.sc.Sampled {
		s.prov.mu.Lock()
		if !s.prov.closed {
			select {
			case s.prov.ch <- rec:
			default:
			}
		}
		s.prov.mu.Unlock()
	}
}

func (p *Provider) loop() {
	defer close(p.done)
	tick := time.NewTicker(p.cfg.FlushInterval)
	defer tick.Stop()
	batch := make([]RecordedSpan, 0, p.cfg.BatchSize)
	flush := func() {
		if len(batch) > 0 && p.cfg.Exporter != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := p.cfg.Exporter.ExportSpans(ctx, batch); err != nil {
				p.log.Warn("tracing: falha ao exportar spans", "count", len(batch), "err", err)
			}
			cancel()
		}
		batch = batch[:0]
	}
	for {
		select {
		case sp, ok := <-p.ch:
			if !ok {
				flush()
				return
			}
			if batch = append(batch, sp); len(batch) >= p.cfg.BatchSize {
				flush()
			}
		case <-tick.C:
			flush()
		}
	}
}

// Shutdown drena os spans pendentes e encerra o exporter respeitando ctx.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	p.stopOnce.Do(func() { p.mu.Lock(); p.closed = true; close(p.ch); p.mu.Unlock() })
	select {
	case <-p.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if p.cfg.Exporter != nil {
		return p.cfg.Exporter.Shutdown(ctx)
	}
	return nil
}

func finishHTTPSpan(sp *Span, code int) {
	sp.SetAttribute("http.response.status_code", strconv.Itoa(code))
	if code >= http.StatusInternalServerError {
		sp.SetStatus(StatusError, http.StatusText(code))
	}
	sp.End()
}

// HTTPMiddleware instrumenta handlers HTTP com spans SERVER e status HTTP.
func (p *Provider) HTTPMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if p == nil {
				next.ServeHTTP(w, r)
				return
			}
			ctx, sp := p.Start(r.Context(), "HTTP "+r.Method, KindServer)
			sp.SetAttributes(map[string]string{"http.request.method": r.Method, "url.path": r.URL.Path})
			sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
			defer func() { finishHTTPSpan(sp, sw.code) }()
			next.ServeHTTP(sw, r.WithContext(ctx))
		})
	}
}

// RoundTripper instrumenta chamadas HTTP de saída com spans CLIENT e propagação W3C.
func (p *Provider) RoundTripper(next http.RoundTripper) http.RoundTripper {
	next = cmp.Or(next, http.DefaultTransport)
	return roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if p == nil {
			return next.RoundTrip(r)
		}
		ctx, sp := p.Start(r.Context(), "HTTP "+r.Method, KindClient)
		sp.SetAttributes(map[string]string{"http.request.method": r.Method, "server.address": r.URL.Host})
		req := r.Clone(ctx)
		Inject(ctx, req.Header)
		resp, err := next.RoundTrip(req)
		if err != nil {
			sp.RecordError(err)
			sp.End()
			return nil, err
		}
		finishHTTPSpan(sp, resp.StatusCode)
		return resp, nil
	})
}

type (
	statusWriter struct {
		http.ResponseWriter
		code int
	}
	roundTripFunc func(*http.Request) (*http.Response, error)
)

func (w *statusWriter) WriteHeader(code int)                              { w.code = code; w.ResponseWriter.WriteHeader(code) }
func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// InMemoryExporter armazena spans exportados em memória (thread-safe, para testes).
type InMemoryExporter struct {
	mu    sync.Mutex
	spans []RecordedSpan
}

func (e *InMemoryExporter) ExportSpans(_ context.Context, spans []RecordedSpan) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.spans = append(e.spans, spans...)
	return nil
}
func (e *InMemoryExporter) Shutdown(context.Context) error { return nil }
func (e *InMemoryExporter) Spans() []RecordedSpan {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]RecordedSpan(nil), e.spans...)
}

// OTLPHTTPExporter exporta spans em JSON OTLP/HTTP (v1/traces) usando apenas stdlib.
type OTLPHTTPExporter struct {
	endpoint, service, version string
	headers                    map[string]string
	client                     *http.Client
}

func NewOTLPHTTPExporter(endpoint, service, version string, headers map[string]string, client *http.Client) *OTLPHTTPExporter {
	return &OTLPHTTPExporter{
		endpoint: endpoint, service: cmp.Or(service, "flow-gateway"), version: version,
		headers: headers, client: cmp.Or(client, &http.Client{Timeout: 5 * time.Second}),
	}
}

func (e *OTLPHTTPExporter) ExportSpans(ctx context.Context, spans []RecordedSpan) error {
	if len(spans) == 0 || e.endpoint == "" {
		return nil
	}
	b, err := json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": []map[string]any{{"key": "service.name", "value": map[string]string{"stringValue": e.service}}, {"key": "service.version", "value": map[string]string{"stringValue": e.version}}}},
		"scopeSpans": []any{map[string]any{"scope": map[string]string{"name": "flow-gateway/tracing"}, "spans": spans}},
	}}})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("tracing: otlp status %d", resp.StatusCode)
	}
	return nil
}

func (e *OTLPHTTPExporter) Shutdown(context.Context) error { return nil }

func sanitizeAttr(k, v string) string {
	lk := strings.ToLower(k)
	if lk != "" && !strings.HasSuffix(lk, "_tokens") && !strings.HasSuffix(lk, "_dim") {
		for _, s := range []string{"prompt", "content", "message", "embedding", "api_key", "apikey", "authorization", "token", "secret", "password", "cookie"} {
			if strings.Contains(lk, s) {
				return "[REDACTED]"
			}
		}
	}
	if len(v) > maxAttrLen {
		return v[:maxAttrLen] + "..."
	}
	return v
}
