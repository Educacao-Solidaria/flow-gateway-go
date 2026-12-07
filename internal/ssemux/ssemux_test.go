package ssemux

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

func collect(t *testing.T, sub *Subscription) ([]Event, error) {
	t.Helper()
	var got []Event
	for ev := range sub.Chunks() {
		got = append(got, ev)
	}
	return got, <-sub.Err()
}

func send(ch chan<- domain.StreamChunk, last bool, texts ...string) {
	for i, txt := range texts {
		c := domain.StreamChunk{ID: "g1", Model: "m", DeltaContent: txt, IsLast: last && i == len(texts)-1}
		if c.IsLast {
			c.FinishReason = "stop"
		}
		ch <- c
	}
}

func subOK(t *testing.T, st *Stream, opts SubscribeOptions) *Subscription {
	t.Helper()
	sub, err := st.Subscribe(context.Background(), opts)
	require.NoError(t, err)
	return sub
}

func TestSSEMux(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	var nilCtx context.Context
	_, err := NewStream(nilCtx, make(chan domain.StreamChunk), nil, Options{})
	require.Error(t, err)
	_, err = NewStream(context.Background(), nil, nil, Options{})
	require.Error(t, err)
	_, err = NewStream(context.Background(), make(chan domain.StreamChunk), nil, Options{RingCapacity: -1})
	require.Error(t, err)
	_, err = NewStream(cctx, make(chan domain.StreamChunk), nil, Options{})
	require.ErrorIs(t, err, context.Canceled)
	in, inErr := make(chan domain.StreamChunk), make(chan error, 1)
	st, err := NewStream(context.Background(), in, inErr, Options{RingCapacity: 3})
	require.NoError(t, err)
	_, err = st.Subscribe(context.Background(), SubscribeOptions{BufferSize: -1})
	require.Error(t, err)
	uiSub, logSub := subOK(t, st, SubscribeOptions{}), subOK(t, st, SubscribeOptions{})
	send(in, false, "a", "b")
	for st.Stats().ChunksIn < 2 {
		runtime.Gosched()
	}
	rejoinSub := subOK(t, st, SubscribeOptions{AfterSeq: 1})
	send(in, true, "c", "d")
	close(in)
	close(inErr)
	uiEvs, uiErr := collect(t, uiSub)
	logEvs, _ := collect(t, logSub)
	reEvs, _ := collect(t, rejoinSub)
	lateSub := subOK(t, st, SubscribeOptions{AfterSeq: 0})
	lateEvs, _ := collect(t, lateSub)
	rec := httptest.NewRecorder()
	require.NoError(t, uiErr)
	require.NoError(t, sse.NewWriter(rec).Chunk(uiEvs[0].Seq, uiEvs[0].Chunk))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, uiEvs, logEvs)
	assert.Equal(t, uiEvs[1:], reEvs)
	assert.False(t, rejoinSub.Truncated)
	assert.True(t, lateSub.Truncated)
	assert.Len(t, lateEvs, 3)
	boom := errors.New("upstream caiu")
	ein, eerr := make(chan domain.StreamChunk, 1), make(chan error, 1)
	send(ein, false, "meia")
	eerr <- boom
	close(ein)
	close(eerr)
	est, err := NewStream(context.Background(), ein, eerr, Options{})
	require.NoError(t, err)
	egot, gotErr := collect(t, subOK(t, est, SubscribeOptions{}))
	require.ErrorIs(t, gotErr, boom)
	assert.Len(t, egot, 1)
	st.Close()
	_, err = st.Subscribe(context.Background(), SubscribeOptions{})
	require.ErrorIs(t, err, ErrStreamClosed)
	slowIn := make(chan domain.StreamChunk)
	sst, err := NewStream(context.Background(), slowIn, nil, Options{})
	require.NoError(t, err)
	fast, slow, drop := subOK(t, sst, SubscribeOptions{BufferSize: 8}), subOK(t, sst, SubscribeOptions{BufferSize: 1}), subOK(t, sst, SubscribeOptions{BufferSize: 2, SlowPolicy: SlowDropNewest})
	subOK(t, sst, SubscribeOptions{}).Close()
	send(slowIn, true, "1", "2", "3", "4")
	close(slowIn)
	fastEvs, _ := collect(t, fast)
	_, slowErr := collect(t, slow)
	newEvs, _ := collect(t, drop)
	assert.Len(t, fastEvs, 4)
	require.ErrorIs(t, slowErr, ErrSlowConsumer)
	assert.Equal(t, uint64(2), drop.Dropped())
	assert.Equal(t, []string{"1", "2"}, []string{newEvs[0].Chunk.DeltaContent, newEvs[1].Chunk.DeltaContent})
	assert.Equal(t, uint64(1), sst.Stats().DroppedConsumers)
	sst.Close()

	_, err = NewMuxer(Options{MaxStreams: -1})
	require.Error(t, err)
	m, err := NewMuxer(Options{MaxStreams: 2, BufferSize: 16})
	require.NoError(t, err)
	ch1 := make(chan domain.StreamChunk, 4)
	errOf := func(_ any, e error) error { return e }
	require.Error(t, errOf(m.Open(context.Background(), " ", ch1, nil)))
	require.NoError(t, errOf(m.Open(context.Background(), "s1", ch1, nil)))
	require.ErrorIs(t, errOf(m.Open(context.Background(), "s1", ch1, nil)), ErrStreamExists)
	require.NoError(t, errOf(m.Open(context.Background(), "s2", make(chan domain.StreamChunk), nil)))
	require.ErrorIs(t, errOf(m.Open(context.Background(), "s3", ch1, nil)), ErrMaxStreams)
	require.ErrorIs(t, errOf(m.Subscribe(context.Background(), "x", SubscribeOptions{})), ErrStreamNotFound)
	require.ErrorIs(t, m.CloseStream("x"), ErrStreamNotFound)
	var wg sync.WaitGroup
	wg.Add(8)
	for range 8 {
		go func() {
			defer wg.Done()
			sub, serr := m.Subscribe(context.Background(), "s1", SubscribeOptions{})
			assert.NoError(t, serr)
			evs, _ := collect(t, sub)
			assert.Len(t, evs, 2)
		}()
	}
	for m.Stats().ActiveConsumers < 8 {
		runtime.Gosched()
	}
	send(ch1, true, "oi ", "mundo")
	close(ch1)
	wg.Wait()
	require.Equal(t, 2, m.Stats().ActiveStreams)
	require.NoError(t, m.CloseStream("s1"))
	subCtx, subCancel := context.WithCancel(context.Background())
	csub, err := m.Subscribe(subCtx, "s2", SubscribeOptions{})
	require.NoError(t, err)
	subCancel()
	require.ErrorIs(t, <-csub.Err(), context.Canceled)
	require.NoError(t, m.Shutdown(context.Background()))
	require.ErrorIs(t, errOf(m.Open(context.Background(), "s4", ch1, nil)), ErrStreamClosed)
	require.ErrorIs(t, errOf(m.Subscribe(context.Background(), "s2", SubscribeOptions{})), ErrStreamClosed)
}
