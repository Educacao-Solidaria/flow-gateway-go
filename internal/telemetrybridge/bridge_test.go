package telemetrybridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

func TestBridge_FanOutFilterRedactionAndNext(t *testing.T) {
	next := &tracing.InMemoryExporter{}
	b := New(Options{SubscriberBuffer: 8, Next: next})
	tp, err := tracing.NewProvider(tracing.Config{BatchSize: 2, FlushInterval: 10 * time.Millisecond, Exporter: b})
	require.NoError(t, err)

	allCh, unsubAll := b.Subscribe("")
	defer unsubAll()

	sc := tracing.New()
	filtCh, unsubFilt := b.Subscribe(sc.TraceID.String())
	defer unsubFilt()

	ctx, sp1 := tp.Start(tracing.WithContext(context.Background(), sc), "workflow.run", tracing.KindServer)
	sp1.SetAttributes(map[string]string{"route": "/v1/chat/completions", "prompt": "segredo", "llm.total_tokens": "42"})
	_, sp2 := tp.Start(ctx, "cache.lookup", tracing.KindClient)
	sp2.End()
	sp1.End()

	// Span de outro trace não deve aparecer no assinante filtrado.
	_, other := tp.Start(context.Background(), "other.op", tracing.KindInternal)
	other.End()

	require.NoError(t, tp.Shutdown(context.Background()))
	require.Len(t, next.Spans(), 3)

	var filtEvents []domain.SpanEvent
	for range 2 {
		filtEvents = append(filtEvents, <-filtCh)
	}
	assert.Empty(t, filtCh)
	assert.Equal(t, sc.TraceID.String(), filtEvents[0].TraceID)
	assert.Equal(t, "[REDACTED]", filtEvents[1].Attributes["prompt"])
	assert.Equal(t, "42", filtEvents[1].Attributes["llm.total_tokens"])

	var allCount int
	for len(allCh) > 0 {
		<-allCh
		allCount++
	}
	assert.Equal(t, 3, allCount)
}

func TestBridge_NonBlockingDropAndConcurrency(t *testing.T) {
	b := New(Options{SubscriberBuffer: 1})
	slowCh, unsubSlow := b.Subscribe("")
	defer unsubSlow()

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				_ = b.ExportSpans(context.Background(), []tracing.RecordedSpan{{TraceID: "0123456789abcdef0123456789abcdef", SpanID: "0123456789abcdef", Name: "op", Status: "OK"}})
			}
		}()
	}
	wg.Wait()
	assert.Positive(t, b.Stats().Dropped)
	assert.Len(t, slowCh, 1)
	require.NoError(t, b.Shutdown(context.Background()))
	_, ok := <-slowCh
	assert.True(t, ok) // 1 item buffered, then closed
	_, ok = <-slowCh
	assert.False(t, ok)
}

func TestBridge_ServeHTTPSSEAndInvalidTraceID(t *testing.T) {
	b := New(Options{SubscriberBuffer: 8})
	srv := httptest.NewServer(b)
	defer srv.Close()

	badResp, err := http.Get(srv.URL + "?trace_id=not-hex")
	require.NoError(t, err)
	_ = badResp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, badResp.StatusCode)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err := srv.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	// Aguarda registro do assinante.
	require.Eventually(t, func() bool { return b.Stats().Subscribers == 1 }, time.Second, 5*time.Millisecond)
	require.NoError(t, b.ExportSpans(context.Background(), []tracing.RecordedSpan{{
		TraceID: "0123456789abcdef0123456789abcdef", SpanID: "0123456789abcdef",
		Name: "rag.search", Status: "OK", StartUnixNano: 1_000_000, EndUnixNano: 3_500_000,
	}}))

	ev, err := sse.NewReader(resp.Body, 1<<12).Next()
	require.NoError(t, err)
	assert.Equal(t, "span", ev.Event)
	var span domain.SpanEvent
	require.NoError(t, json.Unmarshal([]byte(ev.Data), &span))
	assert.Equal(t, "rag.search", span.Name)
	assert.InDelta(t, 2.5, span.DurationMs, 0.01)

	cancel()
	require.Eventually(t, func() bool { return b.Stats().Subscribers == 0 }, time.Second, 5*time.Millisecond)
}
