// Package evallog grava logs estruturados de avaliação de resposta (JSONL e/ou
// slog) em segundo plano sem bloquear o caminho crítico nem expor prompts,
// embeddings, chaves de API ou segredos.
package evallog

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/logger"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
)

const (
	DefaultQueueCapacity = 128
	maxReasonLen         = 256
)

type (
	// EvalScores reúne métricas normalizadas [0,1] de qualidade/fidelidade.
	EvalScores struct {
		Faithfulness     float64 `json:"faithfulness,omitempty"`
		Relevance        float64 `json:"relevance,omitempty"`
		ContextPrecision float64 `json:"context_precision,omitempty"`
		ContextRecall    float64 `json:"context_recall,omitempty"`
		Groundedness     float64 `json:"groundedness,omitempty"`
	}
	// Feedback modela a avaliação do usuário ou avaliador automático.
	Feedback struct {
		Rating string      `json:"rating,omitempty"` // "positive" | "negative"
		Reason string      `json:"reason,omitempty"`
		Scores *EvalScores `json:"scores,omitempty"`
	}
	// Record representa um registro estruturado e sanitizado de avaliação.
	Record struct {
		Timestamp        time.Time `json:"timestamp"`
		TraceID          string    `json:"trace_id,omitempty"`
		RequestID        string    `json:"request_id,omitempty"`
		Model            string    `json:"model"`
		Route            string    `json:"route"`
		CacheHit         bool      `json:"cache_hit"`
		RAGChunks        int       `json:"rag_chunks"`
		TTFTMs           float64   `json:"ttft_ms,omitempty"`
		TotalLatencyMs   float64   `json:"total_latency_ms"`
		PromptTokens     int       `json:"prompt_tokens"`
		CompletionTokens int       `json:"completion_tokens"`
		TotalTokens      int       `json:"total_tokens"`
		PromptHash       string    `json:"prompt_hash,omitempty"`
		Feedback         *Feedback `json:"feedback,omitempty"`
	}
	// Options configura o Recorder; ao menos Writer ou Logger deve ser informado.
	Options struct {
		Writer        io.Writer
		Logger        *slog.Logger
		QueueCapacity int
		Now           func() time.Time
	}
	// Stats resume contadores operacionais do Recorder.
	Stats struct {
		Written, Dropped uint64
	}
	item struct {
		rec   Record
		flush chan struct{}
	}
	// Recorder enfileira e grava registros de avaliação sem bloquear chamadores.
	Recorder struct {
		bw       *bufio.Writer
		log      *slog.Logger
		now      func() time.Time
		mu       sync.RWMutex
		closed   bool
		ch       chan item
		done     chan struct{}
		stopOnce sync.Once
		written  atomic.Uint64
		dropped  atomic.Uint64
	}
)

// PromptFingerprint gera o hash SHA-256 hex do prompt sem armazenar texto cru.
func PromptFingerprint(prompt string) string {
	trimmed := strings.TrimSpace(prompt)
	if trimmed == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:])
}

// New cria e inicia o worker assíncrono do Recorder.
func New(opts Options) (*Recorder, error) {
	if opts.Writer == nil && opts.Logger == nil {
		return nil, errors.New("evallog: Writer ou Logger é obrigatório")
	}
	if opts.QueueCapacity < 0 {
		return nil, errors.New("evallog: QueueCapacity não pode ser negativo")
	}
	qcap := cmp.Or(opts.QueueCapacity, DefaultQueueCapacity)
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	var bw *bufio.Writer
	if opts.Writer != nil {
		bw = bufio.NewWriter(opts.Writer)
	}
	r := &Recorder{
		bw:   bw,
		log:  opts.Logger,
		now:  now,
		ch:   make(chan item, qcap),
		done: make(chan struct{}),
	}
	go r.loop()
	return r, nil
}

// Record enfileira rec de forma não-bloqueante, enriquecendo TraceID/RequestID de ctx.
func (r *Recorder) Record(ctx context.Context, rec Record) bool {
	if r == nil {
		return false
	}
	if rec.Timestamp.IsZero() {
		rec.Timestamp = r.now()
	}
	if ctx != nil {
		if rec.TraceID == "" {
			if sc, ok := tracing.FromContext(ctx); ok {
				rec.TraceID = sc.TraceID.String()
			}
		}
		if rec.RequestID == "" {
			rec.RequestID = logger.TraceID(ctx)
		}
	}
	rec.TotalTokens = max(rec.TotalTokens, rec.PromptTokens+rec.CompletionTokens)
	if rec.Feedback != nil {
		fb := *rec.Feedback
		fb.Reason = sanitizeReason(fb.Reason)
		if fb.Scores != nil {
			sc := *fb.Scores
			sc.Faithfulness = clampUnit(sc.Faithfulness)
			sc.Relevance = clampUnit(sc.Relevance)
			sc.ContextPrecision = clampUnit(sc.ContextPrecision)
			sc.ContextRecall = clampUnit(sc.ContextRecall)
			sc.Groundedness = clampUnit(sc.Groundedness)
			fb.Scores = &sc
		}
		rec.Feedback = &fb
	}

	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		r.dropped.Add(1)
		return false
	}
	select {
	case r.ch <- item{rec: rec}:
		return true
	default:
		r.dropped.Add(1)
		return false
	}
}

// Flush aguarda a drenagem dos itens já enfileirados e descarrega o buffer.
func (r *Recorder) Flush(ctx context.Context) error {
	if r == nil {
		return nil
	}
	ack := make(chan struct{})
	r.mu.RLock()
	closed := r.closed
	if !closed {
		select {
		case r.ch <- item{flush: ack}:
		case <-ctx.Done():
			r.mu.RUnlock()
			return ctx.Err()
		}
	}
	r.mu.RUnlock()
	if closed {
		select {
		case <-r.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	select {
	case <-ack:
		return nil
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close encerra o Recorder, drena os itens pendentes e descarrega o buffer.
func (r *Recorder) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.stopOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		close(r.ch)
		r.mu.Unlock()
	})
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats devolve os contadores de escrita e descarte.
func (r *Recorder) Stats() Stats {
	return Stats{Written: r.written.Load(), Dropped: r.dropped.Load()}
}

func (r *Recorder) loop() {
	defer close(r.done)
	for it := range r.ch {
		if it.flush != nil {
			if r.bw != nil {
				_ = r.bw.Flush()
			}
			close(it.flush)
			continue
		}
		r.writeOne(it.rec)
	}
	if r.bw != nil {
		_ = r.bw.Flush()
	}
}

func (r *Recorder) writeOne(rec Record) {
	if r.bw != nil {
		if b, err := json.Marshal(rec); err == nil {
			_, _ = r.bw.Write(b)
			_ = r.bw.WriteByte('\n')
		}
	}
	if r.log != nil {
		r.log.Info("evallog: avaliacao registrada",
			"trace_id", rec.TraceID, "request_id", rec.RequestID, "model", rec.Model,
			"route", rec.Route, "cache_hit", rec.CacheHit, "rag_chunks", rec.RAGChunks,
			"total_latency_ms", rec.TotalLatencyMs, "total_tokens", rec.TotalTokens, "prompt_hash", rec.PromptHash)
	}
	r.written.Add(1)
}

func clampUnit(v float64) float64 { return min(max(v, 0), 1) }

func sanitizeReason(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	ls := strings.ToLower(s)
	for _, pat := range []string{"sk-", "bearer ", "api_key", "apikey", "authorization", "password", "secret="} {
		if strings.Contains(ls, pat) {
			return "[REDACTED]"
		}
	}
	if len(s) > maxReasonLen {
		return s[:maxReasonLen] + "..."
	}
	return s
}
