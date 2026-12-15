package evallog

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/logger"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

func TestNewValidation(t *testing.T) {
	_, err := New(Options{})
	require.Error(t, err)
	_, err = New(Options{Writer: io.Discard, QueueCapacity: -1})
	require.Error(t, err)
}

func TestRecorder_JSONLEnrichmentAndPrivacy(t *testing.T) {
	var buf bytes.Buffer
	var logBuf bytes.Buffer
	slogger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	fixed := time.Unix(1_700_000_000, 0).UTC()

	r, err := New(Options{Writer: &buf, Logger: slogger, Now: func() time.Time { return fixed }})
	require.NoError(t, err)

	sc := tracing.New()
	ctx := logger.WithTraceID(tracing.WithContext(context.Background(), sc), "req-eval-1")
	secretPrompt := "qual o cpf do aluno 123.456.789-00?"

	ok := r.Record(ctx, Record{
		Model:            domain.ModelDeepSeekV3,
		Route:            "rag_llm",
		CacheHit:         false,
		RAGChunks:        3,
		TTFTMs:           142.5,
		TotalLatencyMs:   620.0,
		PromptTokens:     120,
		CompletionTokens: 45,
		PromptHash:       PromptFingerprint(secretPrompt),
		Feedback: &Feedback{
			Rating: "negative",
			Reason: "Bearer sk-live-secret vazou",
			Scores: &EvalScores{Faithfulness: 1.2, Relevance: 0.85, Groundedness: -0.3},
		},
	})
	require.True(t, ok)
	require.NoError(t, r.Flush(context.Background()))
	require.NoError(t, r.Close(context.Background()))
	require.NoError(t, r.Close(context.Background())) // idempotente

	line := strings.TrimSpace(buf.String())
	assert.NotContains(t, line, "cpf")
	assert.NotContains(t, line, "sk-live-secret")
	assert.NotContains(t, logBuf.String(), "cpf")

	var decoded Record
	require.NoError(t, json.Unmarshal([]byte(line), &decoded))
	assert.Equal(t, sc.TraceID.String(), decoded.TraceID)
	assert.Equal(t, "req-eval-1", decoded.RequestID)
	assert.Equal(t, 165, decoded.TotalTokens)
	assert.Len(t, decoded.PromptHash, 64)
	require.NotNil(t, decoded.Feedback)
	assert.Equal(t, "[REDACTED]", decoded.Feedback.Reason)
	assert.Equal(t, 1.0, decoded.Feedback.Scores.Faithfulness)
	assert.Equal(t, 0.85, decoded.Feedback.Scores.Relevance)
	assert.Zero(t, decoded.Feedback.Scores.Groundedness)
	assert.Equal(t, uint64(1), r.Stats().Written)
}

type blockingHandler struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (b *blockingHandler) Handle(context.Context, slog.Record) error {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return nil
}
func (b *blockingHandler) WithAttrs([]slog.Attr) slog.Handler { return b }
func (b *blockingHandler) WithGroup(string) slog.Handler      { return b }

func TestRecorder_NonBlockingDropAndConcurrency(t *testing.T) {
	bh := &blockingHandler{started: make(chan struct{}), release: make(chan struct{})}
	r, err := New(Options{Logger: slog.New(bh), QueueCapacity: 1})
	require.NoError(t, err)

	// 1º entra no loop e bloqueia no Handler; 2º ocupa o buffer (cap 1); 3º é descartado.
	require.True(t, r.Record(context.Background(), Record{Model: "m", Route: "llm"}))
	<-bh.started
	require.True(t, r.Record(context.Background(), Record{Model: "m", Route: "llm"}))
	assert.False(t, r.Record(context.Background(), Record{Model: "m", Route: "llm"}))
	assert.Equal(t, uint64(1), r.Stats().Dropped)

	close(bh.release)
	require.NoError(t, r.Close(context.Background()))

	// Concorrência sob -race.
	r2, err := New(Options{Writer: io.Discard, QueueCapacity: 64})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 15 {
				_ = r2.Record(context.Background(), Record{Model: "m", Route: "cache_hit", CacheHit: true})
			}
		}()
	}
	wg.Wait()
	require.NoError(t, r2.Close(context.Background()))
}
