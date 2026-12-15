// Package otlpgrpc implementa um exportador de traces OTLP via gRPC
// (application/grpc + protobuf wire format para ExportTraceServiceRequest)
// usando apenas stdlib, compatível com receptores Jaeger e Tempo.
package otlpgrpc

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
)

const (
	exportPath     = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
	defaultTimeout = 5 * time.Second
	defaultRetries = 2
	defaultBackoff = 50 * time.Millisecond
)

// Options configura o Exporter OTLP/gRPC.
type Options struct {
	Endpoint       string
	ServiceName    string
	ServiceVersion string
	Headers        map[string]string
	Timeout        time.Duration
	MaxRetries     int
	BaseBackoff    time.Duration
	Client         *http.Client
}

// Exporter envia lotes de spans em OTLP/gRPC para Jaeger/Tempo.
type Exporter struct {
	url, service, version string
	headers               map[string]string
	timeout, backoff      time.Duration
	maxRetries            int
	client                *http.Client
}

var _ tracing.Exporter = (*Exporter)(nil)

// New valida opts e cria o Exporter OTLP/gRPC.
func New(opts Options) (*Exporter, error) {
	ep := strings.TrimSpace(opts.Endpoint)
	if ep == "" || opts.Timeout < 0 || opts.MaxRetries < 0 || opts.BaseBackoff < 0 {
		return nil, errors.New("otlpgrpc: endpoint obrigatório e parâmetros não negativos")
	}
	if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		ep = "http://" + ep
	}
	cli := opts.Client
	if cli == nil {
		cli = &http.Client{Transport: &http.Transport{ForceAttemptHTTP2: true, IdleConnTimeout: 30 * time.Second}}
	}
	retries := opts.MaxRetries
	if retries == 0 {
		retries = defaultRetries
	}
	return &Exporter{
		url:        strings.TrimSuffix(ep, "/") + exportPath,
		service:    cmp.Or(opts.ServiceName, "flow-gateway"),
		version:    opts.ServiceVersion,
		headers:    opts.Headers,
		timeout:    cmp.Or(opts.Timeout, defaultTimeout),
		maxRetries: retries,
		backoff:    cmp.Or(opts.BaseBackoff, defaultBackoff),
		client:     cli,
	}, nil
}

// ExportSpans codifica spans em OTLP protobuf, empacota em frame gRPC e envia com retry.
func (e *Exporter) ExportSpans(ctx context.Context, spans []tracing.RecordedSpan) error {
	if len(spans) == 0 {
		return nil
	}
	framed := FrameGRPC(EncodeExportTraceServiceRequest(e.service, e.version, spans))
	var lastErr error
	for attempt := 0; attempt <= e.maxRetries; attempt++ {
		if attempt > 0 {
			wait := e.backoff << (attempt - 1)
			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			case <-t.C:
			}
		}
		retryable, err := e.sendOnce(ctx, framed)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retryable || ctx.Err() != nil {
			return err
		}
	}
	return lastErr
}

func (e *Exporter) sendOnce(ctx context.Context, framed []byte) (bool, error) {
	rctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, e.url, bytes.NewReader(framed))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return ctx.Err() == nil, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests, fmt.Errorf("otlpgrpc: http status %d", resp.StatusCode)
	}
	gs := cmp.Or(resp.Trailer.Get("Grpc-Status"), resp.Header.Get("Grpc-Status"))
	if gs != "" && gs != "0" {
		code, _ := strconv.Atoi(gs)
		msg := cmp.Or(resp.Trailer.Get("Grpc-Message"), resp.Header.Get("Grpc-Message"))
		return code == 4 || code == 8 || code == 14, fmt.Errorf("otlpgrpc: grpc status %d: %s", code, msg)
	}
	return false, nil
}

// Shutdown fecha conexões ociosas do pool HTTP/2.
func (e *Exporter) Shutdown(context.Context) error {
	if e != nil && e.client != nil {
		e.client.CloseIdleConnections()
	}
	return nil
}

// FrameGRPC empacota payload no framing gRPC de 5 bytes (compressed=0 + uint32 big-endian).
func FrameGRPC(payload []byte) []byte {
	n := len(payload)
	out := make([]byte, 5+n)
	out[0] = 0
	// #nosec G115 -- tamanho de lote protobuf cabe em uint32; revisar em 2027-06-01
	binary.BigEndian.PutUint32(out[1:5], uint32(n))
	copy(out[5:], payload)
	return out
}

// UnframeGRPC extrai o payload de um frame gRPC de 5 bytes.
func UnframeGRPC(frame []byte) ([]byte, error) {
	if len(frame) < 5 {
		return nil, errors.New("otlpgrpc: frame gRPC truncado")
	}
	sz := int(binary.BigEndian.Uint32(frame[1:5]))
	if len(frame) < 5+sz {
		return nil, errors.New("otlpgrpc: payload gRPC incompleto")
	}
	return frame[5 : 5+sz], nil
}

// EncodeExportTraceServiceRequest codifica spans no wire format protobuf OTLP v1.
func EncodeExportTraceServiceRequest(service, version string, spans []tracing.RecordedSpan) []byte {
	var scopeSpans []byte
	scopeSpans = appendBytes(scopeSpans, 1, appendString(nil, 1, "flow-gateway/otlpgrpc"))
	for _, sp := range spans {
		scopeSpans = appendBytes(scopeSpans, 2, encodeSpan(sp))
	}
	var res []byte
	res = appendBytes(res, 1, encodeKV("service.name", service))
	if version != "" {
		res = appendBytes(res, 1, encodeKV("service.version", version))
	}
	var resSpans []byte
	resSpans = appendBytes(resSpans, 1, res)
	resSpans = appendBytes(resSpans, 2, scopeSpans)
	return appendBytes(nil, 1, resSpans)
}

func encodeSpan(sp tracing.RecordedSpan) []byte {
	var b []byte
	if tid, err := hex.DecodeString(sp.TraceID); err == nil && len(tid) == 16 {
		b = appendBytes(b, 1, tid)
	}
	if sid, err := hex.DecodeString(sp.SpanID); err == nil && len(sid) == 8 {
		b = appendBytes(b, 2, sid)
	}
	if pid, err := hex.DecodeString(sp.ParentSpanID); err == nil && len(pid) == 8 {
		b = appendBytes(b, 4, pid)
	}
	b = appendString(b, 5, sp.Name)
	b = appendVarint(b, 6, spanKindCode(sp.Kind))
	b = appendFixed64(b, 7, sp.StartUnixNano)
	b = appendFixed64(b, 8, sp.EndUnixNano)
	for k, v := range sp.Attributes {
		b = appendBytes(b, 9, encodeKV(k, v))
	}
	var st []byte
	if sp.StatusMessage != "" {
		st = appendString(st, 2, sp.StatusMessage)
	}
	code := uint64(1) // STATUS_CODE_OK
	if sp.Status == tracing.StatusError {
		code = 2 // STATUS_CODE_ERROR
	}
	st = appendVarint(st, 3, code)
	return appendBytes(b, 15, st)
}

func spanKindCode(k tracing.SpanKind) uint64 {
	switch k {
	case tracing.KindServer:
		return 2
	case tracing.KindClient:
		return 3
	default:
		return 1
	}
}

func encodeKV(k, v string) []byte {
	val := appendString(nil, 1, v) // AnyValue.string_value
	kv := appendString(nil, 1, k)
	return appendBytes(kv, 2, val)
}

func appendTag(b []byte, field uint64, wireType uint64) []byte {
	return binary.AppendUvarint(b, (field<<3)|wireType)
}
func appendVarint(b []byte, field, v uint64) []byte {
	return binary.AppendUvarint(appendTag(b, field, 0), v)
}
func appendFixed64(b []byte, field, v uint64) []byte {
	return binary.LittleEndian.AppendUint64(appendTag(b, field, 1), v)
}
func appendBytes(b []byte, field uint64, v []byte) []byte {
	// #nosec G115 -- tamanho de campo protobuf é positivo; revisar em 2027-06-01
	b = binary.AppendUvarint(appendTag(b, field, 2), uint64(len(v)))
	return append(b, v...)
}
func appendString(b []byte, field uint64, s string) []byte {
	return appendBytes(b, field, []byte(s))
}
