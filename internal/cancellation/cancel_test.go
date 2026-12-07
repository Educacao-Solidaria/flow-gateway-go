package cancellation

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/config"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/server"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ssemux"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

type errWriter struct {
	hdr      http.Header
	failNext bool
	failErr  error
	mu       sync.Mutex
	buf      strings.Builder
}

func (e *errWriter) Header() http.Header {
	if e.hdr == nil {
		e.hdr = http.Header{}
	}
	return e.hdr
}
func (e *errWriter) WriteHeader(int) {}
func (e *errWriter) Write(p []byte) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failNext {
		return 0, e.failErr
	}
	return e.buf.Write(p)
}
func (e *errWriter) Flush() {}

func TestWatchRequestAndServerShutdown(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })

	var nilCtx context.Context
	assert.NoError(t, Reason(nilCtx))
	wctx, wcancel := WatchRequest(nilCtx)
	wcancel(ErrClientDisconnected)
	require.ErrorIs(t, Reason(wctx), ErrClientDisconnected)

	reqCtx, reqCancel := context.WithCancel(context.Background())
	dctx, dcancel := WatchRequest(reqCtx)
	defer dcancel(nil)
	reqCancel()
	<-dctx.Done()
	require.ErrorIs(t, Reason(dctx), ErrClientDisconnected)

	log, _ := testutil.NewLogger(t)
	srv, err := server.New(config.ServerConfig{Addr: "127.0.0.1:0", ReadTimeout: time.Second, ShutdownTimeout: 2 * time.Second, HealthTimeout: time.Second}, log)
	require.NoError(t, err)
	entered, sdReason := make(chan struct{}), make(chan error, 1)
	srv.Handle(http.MethodGet, "/sse", http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		sctx, scancel := WatchRequest(r.Context())
		defer scancel(nil)
		<-sctx.Done()
		sdReason <- Reason(sctx)
	}))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srvCtx, srvCancel := context.WithCancel(context.Background())
	done, reqDone := make(chan error, 1), make(chan struct{})
	go func() { done <- srv.Serve(srvCtx, ln) }()
	go func() {
		defer close(reqDone)
		if resp, gerr := http.Get("http://" + ln.Addr().String() + "/sse"); gerr == nil {
			_ = resp.Body.Close()
		}
	}()
	<-entered
	srvCancel()
	require.ErrorIs(t, <-sdReason, ErrServerShutdown)
	<-reqDone
	require.NoError(t, <-done)
}

func TestRelayChunksHeartbeatAndWriteErrors(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })

	require.Error(t, RelayChunks(context.Background(), nil, nil, nil, PumpOptions{}))
	require.Error(t, RelaySubscription(context.Background(), httptest.NewRecorder(), nil, PumpOptions{}))
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	require.ErrorIs(t, RelayChunks(cctx, httptest.NewRecorder(), nil, nil, PumpOptions{}), ErrClientDisconnected)

	ch := make(chan domain.StreamChunk, 1)
	ch <- domain.StreamChunk{ID: "1", Model: "m", DeltaContent: "ola", FinishReason: "stop", IsLast: true}
	close(ch)
	rec := httptest.NewRecorder()
	require.NoError(t, RelayChunks(context.Background(), rec, ch, nil, PumpOptions{}))
	assert.Contains(t, rec.Body.String(), "id: 1\nevent: chunk\n")

	boom := errors.New("upstream falhou")
	ech, eerr := make(chan domain.StreamChunk), make(chan error, 1)
	eerr <- boom
	close(ech)
	close(eerr)
	require.ErrorIs(t, RelayChunks(context.Background(), httptest.NewRecorder(), ech, eerr, PumpOptions{}), boom)

	upCtx, upCancel := context.WithCancelCause(context.Background())
	defer upCancel(nil)
	wch := make(chan domain.StreamChunk, 1)
	wch <- domain.StreamChunk{DeltaContent: "x"}
	ew := &errWriter{failNext: true, failErr: errors.New("broken pipe")}
	require.ErrorIs(t, RelayChunks(context.Background(), ew, wch, nil, PumpOptions{OnCancel: upCancel}), ErrWriteFailed)
	require.ErrorIs(t, context.Cause(upCtx), ErrWriteFailed)

	hbCtx, hbCancel := context.WithCancelCause(context.Background())
	defer hbCancel(nil)
	ewHB := &errWriter{failNext: true, failErr: errors.New("econnreset")}
	require.ErrorIs(t, RelayChunks(context.Background(), ewHB, make(chan domain.StreamChunk), nil, PumpOptions{HeartbeatInterval: 10 * time.Millisecond, OnCancel: hbCancel}), ErrClientDisconnected)
	require.ErrorIs(t, context.Cause(hbCtx), ErrClientDisconnected)
}

func TestUpstreamGuardAndEndToEndClientDisconnect(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })

	g := NewUpstreamGuard(context.Background())
	_, leaveOpt := g.Join(context.Background(), false)
	_, leaveReq := g.Join(context.Background(), true)
	leaveOpt()
	assert.False(t, g.Stats().Cancelled)
	assert.Equal(t, 1, g.Stats().RequiredActive)
	leaveReq()
	require.ErrorIs(t, g.Stats().Cause, ErrNoConsumers)
	assert.True(t, g.Stats().Cancelled)

	upAborted := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		rc := http.NewResponseController(w)
		_, _ = io.WriteString(w, "data: {\"id\":\"g1\",\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"parte1\"}}]}\n\n")
		_ = rc.Flush()
		<-r.Context().Done()
		close(upAborted)
	}))
	defer upstream.Close()

	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		guard := NewUpstreamGuard(context.Background())
		defer guard.Cancel(nil)
		upReq, err := http.NewRequestWithContext(guard.Context(), http.MethodGet, upstream.URL, nil)
		if !assert.NoError(t, err) {
			return
		}
		res, err := upstream.Client().Do(upReq)
		if !assert.NoError(t, err) {
			return
		}
		defer res.Body.Close()
		upCh, upErr := sse.Decode(guard.Context(), res.Body, 1<<16)
		st, err := ssemux.NewStream(guard.Context(), upCh, upErr, ssemux.Options{})
		if !assert.NoError(t, err) {
			return
		}
		defer st.Close()
		uiCtx, leaveUI := guard.Join(r.Context(), true)
		defer leaveUI()
		sub, err := st.Subscribe(uiCtx, ssemux.SubscribeOptions{})
		if !assert.NoError(t, err) {
			return
		}
		_ = RelaySubscription(uiCtx, w, sub, PumpOptions{HeartbeatInterval: 20 * time.Millisecond})
	}))
	defer gw.Close()

	resp, err := gw.Client().Get(gw.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	ev, err := sse.NewReader(resp.Body, 1<<16).Next()
	require.NoError(t, err)
	assert.Equal(t, "chunk", ev.Event)
	_ = resp.Body.Close()
	select {
	case <-upAborted:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream não recebeu cancelamento após desconexão do cliente")
	}
}
