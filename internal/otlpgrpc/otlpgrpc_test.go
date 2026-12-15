package otlpgrpc

import (
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
)

func TestNewValidation(t *testing.T) {
	_, err := New(Options{})
	require.Error(t, err)
	_, err = New(Options{Endpoint: "localhost:4317", Timeout: -1})
	require.Error(t, err)
	e, err := New(Options{Endpoint: "jaeger:4317"})
	require.NoError(t, err)
	assert.Equal(t, "http://jaeger:4317"+exportPath, e.url)
	require.NoError(t, e.Shutdown(context.Background()))
}

func TestEncodeAndFrameRoundTrip(t *testing.T) {
	raw := EncodeExportTraceServiceRequest("gw", "1.2.3", []tracing.RecordedSpan{{
		TraceID: "0123456789abcdef0123456789abcdef", SpanID: "0123456789abcdef", ParentSpanID: "fedcba9876543210",
		Name: "workflow.run", Kind: tracing.KindServer, StartUnixNano: 1000, EndUnixNano: 2500,
		Status: tracing.StatusError, StatusMessage: "boom", Attributes: map[string]string{"route": "/v1/chat/completions"},
	}})
	framed := FrameGRPC(raw)
	unframed, err := UnframeGRPC(framed)
	require.NoError(t, err)
	assert.Equal(t, raw, unframed)

	// Verifica na wire format a presença do nome do serviço, span e atributo.
	s := string(unframed)
	assert.Contains(t, s, "gw")
	assert.Contains(t, s, "1.2.3")
	assert.Contains(t, s, "workflow.run")
	assert.Contains(t, s, "/v1/chat/completions")
	assert.Contains(t, s, "boom")

	// Verifica tag 15 (Status) + tag 1 (TraceID 16 bytes) no protobuf.
	_, err = UnframeGRPC([]byte{0, 0, 0})
	require.Error(t, err)
	var bad [5]byte
	binary.BigEndian.PutUint32(bad[1:5], 99)
	_, err = UnframeGRPC(bad[:])
	require.Error(t, err)
}

func TestExportSpans_RetryHeadersAndProviderIntegration(t *testing.T) {
	var calls atomic.Int32
	var mu sync.Mutex
	var gotCT, gotTE, gotAuth string
	var gotFrames [][]byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotCT, gotTE, gotAuth = r.Header.Get("Content-Type"), r.Header.Get("TE"), r.Header.Get("Authorization")
		gotFrames = append(gotFrames, body)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/grpc")
		if n == 1 {
			w.Header().Set("Grpc-Status", "14") // UNAVAILABLE -> retry
			w.Header().Set("Grpc-Message", "try again")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Grpc-Status", "0")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := New(Options{
		Endpoint: srv.URL, ServiceName: "flow-gateway", ServiceVersion: "1.0.0",
		Headers: map[string]string{"Authorization": "Bearer test"}, BaseBackoff: 5 * time.Millisecond, MaxRetries: 2,
	})
	require.NoError(t, err)

	tp, err := tracing.NewProvider(tracing.Config{ServiceName: "flow-gateway", BatchSize: 4, FlushInterval: 10 * time.Millisecond, Exporter: exp})
	require.NoError(t, err)

	_, sp := tp.Start(context.Background(), "rag.search", tracing.KindClient)
	sp.SetAttribute("rag.hits", "3")
	sp.End()
	require.NoError(t, tp.Shutdown(context.Background()))

	assert.Equal(t, int32(2), calls.Load())
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "application/grpc", gotCT)
	assert.Equal(t, "trailers", gotTE)
	assert.Equal(t, "Bearer test", gotAuth)
	require.Len(t, gotFrames, 2)
	payload, err := UnframeGRPC(gotFrames[1])
	require.NoError(t, err)
	assert.Contains(t, string(payload), "rag.search")
}
