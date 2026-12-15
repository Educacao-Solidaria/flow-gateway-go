package uifeedback

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

func TestEmitter_TraceRedactionAndNonBlockingDrop(t *testing.T) {
	sc := tracing.New()
	ctx := tracing.WithContext(context.Background(), sc)

	// Buffer de capacidade 2: 3º evento é descartado sem bloquear.
	em := NewEmitter(2)
	em.EmitProgress(ctx, StageWorkflow, StatusStarted, "iniciando", 0.1, 5*time.Millisecond)
	em.EmitSpan(ctx, "rag.search", StatusCompleted, time.Now().Add(-2*time.Millisecond), map[string]string{
		"route":         "rag_llm",
		"prompt":        "segredo do usuario",
		"api_key":       "sk-live-123",
		"authorization": "Bearer xyz",
		"long":          strings.Repeat("a", 200),
	})
	em.EmitMetadata(domain.StreamMetadata{Model: domain.ModelDeepSeekV3, TotalTokens: 10})
	assert.Equal(t, uint64(1), em.Dropped())
	em.Close()
	em.Close() // idempotente

	var evs []domain.SSEEvent
	for ev := range em.Events() {
		evs = append(evs, ev)
	}
	require.Len(t, evs, 2)

	p, ok := evs[0].Data.(domain.ProgressEvent)
	require.True(t, ok)
	assert.Equal(t, sc.TraceID.String(), p.TraceID)
	assert.Equal(t, sc.SpanID.String(), p.SpanID)
	assert.Equal(t, StageWorkflow, p.Stage)

	sp, ok := evs[1].Data.(domain.SpanEvent)
	require.True(t, ok)
	assert.Equal(t, sc.TraceID.String(), sp.TraceID)
	assert.Equal(t, sc.SpanID.String(), sp.ParentID)
	assert.Equal(t, "rag_llm", sp.Attributes["route"])
	assert.Equal(t, "[REDACTED]", sp.Attributes["prompt"])
	assert.Equal(t, "[REDACTED]", sp.Attributes["api_key"])
	assert.Equal(t, "[REDACTED]", sp.Attributes["authorization"])
	assert.Contains(t, sp.Attributes["long"], "...200")
}

func TestEmitter_ConcurrentEmitAndClose(t *testing.T) {
	em := NewEmitter(64)
	ctx := WithEmitter(context.Background(), em)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				FromContext(ctx).EmitProgress(ctx, StageLLMStream, StatusStarted, "", 0.5, time.Millisecond)
			}
		}()
	}
	em.Close()
	wg.Wait()
	for range em.Events() {
	}
}

func TestPipelineHooksAndWriteSSE(t *testing.T) {
	em := NewEmitter(16)
	ctx := WithEmitter(tracing.WithContext(context.Background(), tracing.New()), em)

	p, err := pipeline.New(openrouter.NewMockClient("ok"), pipeline.Options{
		Pre:  []pipeline.PreHook{PreHook()},
		Post: []pipeline.PostHook{PostHook()},
	})
	require.NoError(t, err)

	_, err = p.Execute(ctx, &domain.ChatCompletionRequest{
		Model:    domain.ModelDeepSeekV3,
		Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "oi"}},
	})
	require.NoError(t, err)
	em.Close()

	rec := httptest.NewRecorder()
	sw := sse.NewWriter(rec)
	defer sw.Close()
	require.NoError(t, WriteSSE(context.Background(), sw, em.Events()))

	body := rec.Body.String()
	assert.Contains(t, body, "event: progress\n")
	assert.Contains(t, body, "event: span\n")
	assert.Contains(t, body, "event: metadata\n")
	assert.Contains(t, body, `"model":"deepseek/deepseek-chat"`)
}
