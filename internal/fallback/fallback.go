// Package fallback implementa a cascata transparente de fallback de modelos
// (deepseek -> qwen -> claude) sobre openrouter.Client em falhas 5xx, 429 e
// timeouts, respeitando disjuntores, isolamento de tenant, cancelamento do
// chamador, métricas Prometheus e semântica before-first-chunk para streaming.
package fallback

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/auth"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/resilience"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/router"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

const DefaultAttemptTimeout = 30 * time.Second

var errAttemptTimeout = fmt.Errorf("%w: janela da tentativa esgotada", gwerrors.ErrUpstreamTimeout)

type (
	Event struct {
		RequestedModel, FailedModel, NextModel string
		Attempt                                int
		Stream, Skipped                        bool
		Err                                    error
	}
	Options struct {
		Chains         map[string][]string
		AttemptTimeout time.Duration
		Gate           resilience.Gate
		Timeouts       resilience.Timeouts
		Router         router.Selector // *router.Engine ou *router.Reloadable (rotas recarregáveis)
		Metrics        *metrics.Gateway
		Tracer         *tracing.Provider
		Logger         *slog.Logger
		OnFallback     func(context.Context, Event)
	}
	Client struct {
		next   openrouter.Client
		opts   Options
		chains map[string][]string
		now    func() time.Time
		after  func(d time.Duration, fn func()) func() bool
	}
	streamPair struct {
		c <-chan domain.StreamChunk
		e <-chan error
	}
)

var _ openrouter.Client = (*Client)(nil)

// DefaultChains retorna a cascata canônica: deepseek -> qwen -> claude.
func DefaultChains() map[string][]string {
	return map[string][]string{
		router.ModelAuto:       {domain.ModelDeepSeekV3, domain.ModelQwen25, domain.ModelClaude35},
		domain.ModelDeepSeekV3: {domain.ModelQwen25, domain.ModelClaude35},
		domain.ModelDeepSeekR1: {domain.ModelQwen25, domain.ModelClaude35},
		domain.ModelQwen25:     {domain.ModelClaude35},
		domain.ModelLlama33:    {domain.ModelDeepSeekV3, domain.ModelQwen25, domain.ModelClaude35},
	}
}

func New(next openrouter.Client, opts Options) (*Client, error) {
	if next == nil || opts.AttemptTimeout < 0 {
		return nil, errors.New("fallback: next obrigatório e AttemptTimeout não negativo")
	}
	if opts.AttemptTimeout == 0 && opts.Timeouts == nil {
		opts.AttemptTimeout = DefaultAttemptTimeout
	}
	if opts.Chains == nil {
		opts.Chains = DefaultChains()
	}
	chains := make(map[string][]string, len(opts.Chains))
	for m, alts := range opts.Chains {
		if strings.TrimSpace(m) == "" || slices.ContainsFunc(alts, func(s string) bool { return strings.TrimSpace(s) == "" }) {
			return nil, fmt.Errorf("fallback: modelo vazio na cascata de %q", m)
		}
		chains[m] = slices.Clone(alts)
	}
	return &Client{next: next, opts: opts, chains: chains, now: time.Now, after: func(d time.Duration, fn func()) func() bool { return time.AfterFunc(d, fn).Stop }}, nil
}

// ResolveModels calcula a sequência ordenada e deduplicada de modelos elegíveis para req.
func (c *Client) ResolveModels(ctx context.Context, req *domain.ChatCompletionRequest) ([]string, error) {
	if req == nil {
		return nil, gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", "requisição nula no fallback", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	}
	m, raw := strings.TrimSpace(req.Model), []string(nil)
	if (m == "" || m == router.ModelAuto) && c.opts.Router != nil {
		dec, err := c.opts.Router.Select(req, router.SelectOptions{})
		if err != nil {
			return nil, err
		}
		raw = append(append([]string{dec.Model}, dec.Alternatives...), c.chains[dec.Model]...)
	} else if m == router.ModelAuto {
		raw = c.chains[m]
	} else if m != "" {
		raw = append([]string{m}, c.chains[m]...)
	}
	models := dedupeModels(raw)
	if len(models) == 0 {
		return nil, gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", "modelo obrigatório na requisição", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	}
	if id, ok := auth.FromContext(ctx); ok {
		if !id.AllowsModel(models[0]) {
			return nil, gwerrors.Wrap(auth.ErrModelForbidden, "MODEL_FORBIDDEN", "modelo não permitido para este tenant", http.StatusForbidden, -32003)
		}
		models = append(models[:1], slices.DeleteFunc(models[1:], func(alt string) bool { return !id.AllowsModel(alt) })...)
	}
	return models, nil
}

// CreateChatCompletion executa a chamada síncrona alternando modelos em 5xx, 429 ou timeout.
func (c *Client) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	var sp *tracing.Span
	if tr := cmp.Or(c.opts.Tracer, tracing.ProviderFromContext(ctx)); tr != nil && req != nil {
		ctx, sp = tr.Start(ctx, "openrouter.chat", tracing.KindClient)
		sp.SetAttributes(map[string]string{"llm.model": req.Model, "llm.stream": "false"})
	}
	resp, err := cascade(c, ctx, req, false, func(actx context.Context, own *domain.ChatCompletionRequest, start time.Time, stop func() bool, cancel context.CancelCauseFunc, report func(error)) (*domain.ChatCompletionResponse, error) {
		resp, err := c.next.CreateChatCompletion(actx, own)
		stop()
		cancel(nil)
		if err != nil {
			return nil, err
		}
		served := own.Model
		if resp != nil {
			resp.Model = cmp.Or(resp.Model, own.Model)
			served = resp.Model
			if resp.Usage != nil && c.opts.Metrics != nil {
				c.opts.Metrics.LLMTokens(served, resp.Usage.PromptTokens, resp.Usage.CompletionTokens)
			}
			sp.SetAttribute("llm.served_model", served)
			if resp.Usage != nil {
				sp.SetAttributes(map[string]string{
					"llm.prompt_tokens": strconv.Itoa(resp.Usage.PromptTokens), "llm.completion_tokens": strconv.Itoa(resp.Usage.CompletionTokens),
					"llm.total_tokens": strconv.Itoa(resp.Usage.TotalTokens),
				})
			}
		}
		report(nil)
		c.observe(own.Model, false, c.now().Sub(start))
		c.recordLLM(served, nil)
		return resp, nil
	})
	if err != nil {
		sp.RecordError(err)
	}
	sp.End()
	return resp, err
}

// StreamChatCompletion alterna entre modelos apenas antes do primeiro chunk entregue ao chamador.
func (c *Client) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	var sp *tracing.Span
	if tr := cmp.Or(c.opts.Tracer, tracing.ProviderFromContext(ctx)); tr != nil && req != nil {
		ctx, sp = tr.Start(ctx, "openrouter.chat", tracing.KindClient)
		sp.SetAttributes(map[string]string{"llm.model": req.Model, "llm.stream": "true"})
	}
	p, err := cascade(c, ctx, req, true, func(actx context.Context, own *domain.ChatCompletionRequest, start time.Time, stop func() bool, cancel context.CancelCauseFunc, report func(error)) (streamPair, error) {
		chunks, errs, err := c.next.StreamChatCompletion(actx, own)
		if err == nil {
			first, got := domain.StreamChunk{}, false
			if chunks != nil {
				select {
				case first, got = <-chunks:
				case <-actx.Done():
				}
			}
			if !got && actx.Err() == nil && errs != nil {
				select {
				case err = <-errs:
				case <-actx.Done():
					err = actx.Err()
				}
			}
			if err == nil && ctx.Err() == nil && stop() {
				took, served := c.now().Sub(start), cmp.Or(first.Model, own.Model)
				first.Model = served
				report(nil)
				c.observe(own.Model, true, took)
				if got && c.opts.Metrics != nil {
					c.opts.Metrics.ObserveTTFT(served, took)
				}
				sp.SetAttributes(map[string]string{
					"llm.served_model": served,
					"llm.ttft_ms":      strconv.FormatFloat(float64(took.Microseconds())/1000.0, 'f', 2, 64),
				})
				return c.forward(ctx, sp, func() { cancel(nil) }, own.Model, served, got, first, chunks, errs), nil
			}
			if err == nil && ctx.Err() == nil && actx.Err() == nil {
				cancel(errAttemptTimeout)
			}
			err = cmp.Or(err, ctx.Err(), actx.Err())
		}
		stop()
		cancel(nil)
		return streamPair{}, err
	})
	if err != nil {
		sp.RecordError(err)
		sp.End()
	}
	return p.c, p.e, err
}

func cascade[T any](c *Client, ctx context.Context, req *domain.ChatCompletionRequest, stream bool, try func(context.Context, *domain.ChatCompletionRequest, time.Time, func() bool, context.CancelCauseFunc, func(error)) (T, error)) (T, error) {
	var zero T
	ctx = cmp.Or(ctx, context.Background())
	candidates, err := c.ResolveModels(ctx, req)
	if err != nil {
		return zero, err
	}
	requested, last := cmp.Or(strings.TrimSpace(req.Model), candidates[0]), error(nil)
	for i, model := range candidates {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		report := func(error) {}
		if c.opts.Gate != nil {
			if report, err = c.opts.Gate.Allow(model); err != nil {
				last = err
				c.notify(ctx, requested, model, candidates, i, stream, true, err)
				continue
			}
		}
		w := c.opts.AttemptTimeout
		if c.opts.Timeouts != nil {
			w = c.opts.Timeouts.Timeout(model, stream)
		}
		actx, cancel := context.WithCancelCause(ctx)
		stop, own := c.after(w, func() { cancel(errAttemptTimeout) }), *req
		own.Model = model
		if res, callErr := try(actx, &own, c.now(), stop, cancel, report); callErr == nil {
			return res, nil
		} else if retry, cerr := c.classify(ctx, actx, model, stream, w, callErr, report); !retry {
			return zero, cerr
		} else {
			last = cerr
			c.notify(ctx, requested, model, candidates, i, stream, false, cerr)
		}
	}
	return zero, last
}

// ShouldFallback informa se err justifica tentar o próximo modelo (5xx, 429, 408, timeout ou circuito aberto).
func ShouldFallback(err error) bool {
	var ge *gwerrors.GatewayError
	var ne net.Error
	return err != nil && (errors.Is(err, gwerrors.ErrUpstreamTimeout) || errors.Is(err, gwerrors.ErrCircuitOpen) ||
		errors.Is(err, gwerrors.ErrRateLimited) || (errors.As(err, &ne) && ne.Timeout()) ||
		(errors.As(err, &ge) && (ge.HTTPStatus == http.StatusRequestTimeout || ge.HTTPStatus == http.StatusTooManyRequests || ge.HTTPStatus >= http.StatusInternalServerError)))
}

func (c *Client) forward(ctx context.Context, sp *tracing.Span, done func(), fbModel, served string, got bool, first domain.StreamChunk, in <-chan domain.StreamChunk, inErr <-chan error) streamPair {
	out, outErr := make(chan domain.StreamChunk), make(chan error, 1)
	go func() {
		var finalErr error
		var usage *domain.Usage
		var finish string
		defer func() {
			done()
			c.recordLLM(served, finalErr)
			if finalErr == nil && usage != nil && c.opts.Metrics != nil {
				c.opts.Metrics.LLMTokens(served, usage.PromptTokens, usage.CompletionTokens)
			}
			if finish != "" {
				sp.SetAttribute("llm.finish_reason", finish)
			}
			if usage != nil {
				sp.SetAttributes(map[string]string{
					"llm.prompt_tokens": strconv.Itoa(usage.PromptTokens), "llm.completion_tokens": strconv.Itoa(usage.CompletionTokens),
					"llm.total_tokens": strconv.Itoa(usage.TotalTokens),
				})
			}
			sp.RecordError(finalErr)
			sp.End()
			close(out)
			close(outErr)
		}()
		for ch, ok := first, got; ok; ch, ok = <-in {
			ch.Model = cmp.Or(ch.Model, fbModel)
			finish = cmp.Or(ch.FinishReason, finish)
			if ch.Usage != nil {
				usage = ch.Usage
			}
			select {
			case out <- ch:
			case <-ctx.Done():
				finalErr = ctx.Err()
				outErr <- finalErr
				return
			}
		}
		if inErr != nil {
			select {
			case finalErr = <-inErr:
				if finalErr != nil {
					outErr <- finalErr
				}
			case <-ctx.Done():
				finalErr = ctx.Err()
				outErr <- finalErr
			}
		}
	}()
	return streamPair{out, outErr}
}

func (c *Client) classify(ctx, actx context.Context, model string, stream bool, w time.Duration, err error, report func(error)) (bool, error) {
	if ctx.Err() != nil {
		err = ctx.Err()
		report(context.Canceled)
	} else {
		if errors.Is(context.Cause(actx), errAttemptTimeout) {
			c.observe(model, stream, w)
			err = fmt.Errorf("%w: %s não respondeu em %s", gwerrors.ErrUpstreamTimeout, model, w)
		} else if errors.Is(err, context.DeadlineExceeded) {
			err = fmt.Errorf("%w: %w", gwerrors.ErrUpstreamTimeout, err)
		}
		report(err)
	}
	m := model
	if ge := (*gwerrors.GatewayError)(nil); errors.Is(err, gwerrors.ErrModelNotFound) || (errors.As(err, &ge) && ge.HTTPStatus == http.StatusNotFound) {
		m = "other"
	}
	c.recordLLM(m, err)
	return ctx.Err() == nil && ShouldFallback(err), err
}

func (c *Client) observe(model string, stream bool, d time.Duration) {
	if c.opts.Timeouts != nil {
		c.opts.Timeouts.Observe(model, stream, d)
	}
}
func (c *Client) recordLLM(model string, err error) {
	if c.opts.Metrics != nil {
		c.opts.Metrics.LLMRequest(model, err)
	}
}
func (c *Client) notify(ctx context.Context, requested, failed string, candidates []string, i int, stream, skipped bool, err error) {
	if i+1 < len(candidates) {
		cmp.Or(c.opts.Logger, slog.Default()).WarnContext(ctx, "fallback: alternando modelo", "requested_model", requested, "failed_model", failed, "next_model", candidates[i+1], "attempt", i+1, "stream", stream, "skipped", skipped)
		if c.opts.OnFallback != nil {
			c.opts.OnFallback(ctx, Event{RequestedModel: requested, FailedModel: failed, NextModel: candidates[i+1], Attempt: i + 1, Stream: stream, Skipped: skipped, Err: err})
		}
	}
}
func dedupeModels(in []string) []string {
	out := make([]string, 0, len(in))
	for _, m := range in {
		if m = strings.TrimSpace(m); m != "" && !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	return out
}
