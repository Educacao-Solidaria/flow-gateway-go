package tracing

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProvider_ParentChildRedactionAndShutdown(t *testing.T) {
	exp := &InMemoryExporter{}
	p, err := NewProvider(Config{ServiceName: "gw-test", BatchSize: 2, FlushInterval: 20 * time.Millisecond, Exporter: exp})
	require.NoError(t, err)
	_, err = NewProvider(Config{SampleRatio: 1.5})
	require.Error(t, err)

	ctx, parent := p.Start(context.Background(), "parent.op", KindServer)
	parent.SetAttributes(map[string]string{"route": "/v1/chat/completions", "prompt": "segredo", "api_key": "sk-123"})
	_, child := p.Start(ctx, "child.op", KindClient)
	child.RecordError(errors.New("boom"))
	child.End()
	parent.End()

	require.NoError(t, p.Shutdown(context.Background()))
	spans := exp.Spans()
	require.Len(t, spans, 2)
	assert.True(t, spans[1].TraceID == spans[0].TraceID && spans[1].SpanID == spans[0].ParentSpanID && spans[0].Status == StatusError)
	assert.True(t, spans[1].Attributes["prompt"] == "[REDACTED]" && spans[1].Attributes["api_key"] == "[REDACTED]" && spans[1].Attributes["route"] == "/v1/chat/completions")
}

func TestProvider_SamplingAndConcurrency(t *testing.T) {
	exp := &InMemoryExporter{}
	off, err := NewProvider(Config{AlwaysOff: true, Exporter: exp})
	require.NoError(t, err)
	_, sp := off.Start(context.Background(), "ignored")
	sp.End()
	require.NoError(t, off.Shutdown(context.Background()))
	assert.Empty(t, exp.Spans())

	p, err := NewProvider(Config{SampleRatio: 1.0, BatchSize: 32, FlushInterval: 10 * time.Millisecond, Exporter: exp})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				_, s := p.Start(context.Background(), "concurrent")
				s.SetAttribute("k", "v")
				s.End()
			}
		}()
	}
	wg.Wait()
	require.NoError(t, p.Shutdown(context.Background()))
	assert.Len(t, exp.Spans(), 80)
}

func TestProvider_HTTPMiddlewareRoundTripperAndOTLP(t *testing.T) {
	var gotBody map[string]any
	var mu sync.Mutex
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()
	exp := NewOTLPHTTPExporter(otlpSrv.URL, "flow-gateway", "1.0.0", map[string]string{"X-Org": "edu"}, nil)
	p, err := NewProvider(Config{ServiceName: "flow-gateway", BatchSize: 4, FlushInterval: 10 * time.Millisecond, Exporter: exp})
	require.NoError(t, err)
	var seenParent string
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenParent = r.Header.Get(TraceparentHeader)
		w.WriteHeader(http.StatusOK)
	}))
	defer down.Close()
	cli := &http.Client{Transport: p.RoundTripper(http.DefaultTransport)}
	h := p.HTTPMiddleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, down.URL, nil)
		resp, derr := cli.Do(req)
		require.NoError(t, derr)
		_ = resp.Body.Close()
		w.WriteHeader(http.StatusCreated)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	assert.True(t, rec.Code == http.StatusCreated && seenParent != "")
	require.NoError(t, p.Shutdown(context.Background()))
	mu.Lock()
	defer mu.Unlock()
	require.Contains(t, gotBody, "resourceSpans")
}
