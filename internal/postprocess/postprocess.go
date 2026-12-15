// Package postprocess implementa o estágio de pós-processamento para medição
// exata dos tokens reais retornados pelo upstream (respostas síncronas ou
// chunks de uso em streaming SSE), com fallback determinístico quando Usage é
// omitido, integração com internal/pipeline e registro em internal/metrics.
package postprocess

import (
	"cmp"
	"context"
	"log/slog"
	"strings"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/session"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

// Source indica a origem da medição de tokens.
type Source string

const (
	SourceUpstream  Source = "upstream"
	SourceEstimated Source = "estimated"
	SourceCache     Source = "cache"
	MetaTokenReport        = "postprocess_token_report"
)

type (
	// TokenReport consolida a medição de tokens de uma execução (síncrona ou stream).
	TokenReport struct {
		Model                                       string
		PromptTokens, CompletionTokens, TotalTokens int
		Source                                      Source
		Stream, CacheHit                            bool
	}
	// Options configura o interceptor de pós-processamento e o Tee de stream.
	Options struct {
		Metrics          *metrics.Gateway
		FallbackEstimate bool
		Logger           *slog.Logger
		OnReport         func(context.Context, TokenReport)
	}
)

// Measure calcula o TokenReport de (req, resp), priorizando o Usage real do
// upstream e recorrendo à estimativa determinística quando ausente.
func Measure(req *domain.ChatCompletionRequest, resp *domain.ChatCompletionResponse, cacheHit bool) TokenReport {
	var model string
	if resp != nil {
		model = resp.Model
	}
	if model == "" && req != nil {
		model = req.Model
	}
	stream := req != nil && req.Stream
	if resp != nil && resp.Usage != nil && (resp.Usage.PromptTokens > 0 || resp.Usage.CompletionTokens > 0 || resp.Usage.TotalTokens > 0) {
		p, c := max(resp.Usage.PromptTokens, 0), max(resp.Usage.CompletionTokens, 0)
		return TokenReport{Model: model, PromptTokens: p, CompletionTokens: c, TotalTokens: max(resp.Usage.TotalTokens, p+c), Source: SourceUpstream, Stream: stream, CacheHit: cacheHit}
	}
	if cacheHit {
		return TokenReport{Model: model, Source: SourceCache, Stream: stream, CacheHit: true}
	}
	var promptTokens, completionTokens int
	if req != nil && len(req.Messages) > 0 {
		promptTokens = session.EstimateTokens(req.Messages)
	}
	if resp != nil && len(resp.Choices) > 0 {
		var outMsgs []domain.ChatMessage
		for _, ch := range resp.Choices {
			if ch.Message != nil {
				outMsgs = append(outMsgs, *ch.Message)
			} else if ch.Delta != nil {
				outMsgs = append(outMsgs, *ch.Delta)
			}
		}
		if len(outMsgs) > 0 {
			completionTokens = session.EstimateTokens(outMsgs)
		}
	}
	return TokenReport{Model: model, PromptTokens: promptTokens, CompletionTokens: completionTokens, TotalTokens: promptTokens + completionTokens, Source: SourceEstimated, Stream: stream}
}

// PostInterceptor retorna um pipeline.PostInterceptor que mede os tokens reais
// da resposta, grava o TokenReport em cc.Metadata[MetaTokenReport] e notifica métricas/callback.
func PostInterceptor(opts Options) pipeline.PostInterceptor {
	log := cmp.Or(opts.Logger, slog.Default())
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc == nil {
			return nil
		}
		rep := Measure(cc.Request, cc.Response, cc.CacheHit)
		if opts.FallbackEstimate && !cc.CacheHit && cc.Response != nil && cc.Response.Usage == nil && rep.TotalTokens > 0 {
			cc.Response.Usage = &domain.Usage{PromptTokens: rep.PromptTokens, CompletionTokens: rep.CompletionTokens, TotalTokens: rep.TotalTokens}
		}
		if cc.Metadata == nil {
			cc.Metadata = make(map[string]any, 1)
		}
		cc.SetMeta(MetaTokenReport, rep)
		recordAndNotify(ctx, log, opts, rep, cc.CacheHit)
		return nil
	}
}

func recordAndNotify(ctx context.Context, log *slog.Logger, opts Options, rep TokenReport, cacheHit bool) {
	if opts.Metrics != nil && !cacheHit && (rep.Source == SourceUpstream || opts.FallbackEstimate) {
		opts.Metrics.LLMTokens(rep.Model, rep.PromptTokens, rep.CompletionTokens)
	}
	log.DebugContext(ctx, "postprocess: tokens medidos", "model", rep.Model, "source", rep.Source, "stream", rep.Stream,
		"prompt_tokens", rep.PromptTokens, "completion_tokens", rep.CompletionTokens, "total_tokens", rep.TotalTokens)
	if opts.OnReport != nil {
		opts.OnReport(ctx, rep)
	}
}

// Tee encaminha o stream (in, inErr) sem alterar os chunks e mede os tokens reais ao término bem-sucedido.
func Tee(ctx context.Context, req *domain.ChatCompletionRequest, in <-chan domain.StreamChunk, inErr <-chan error, opts Options) (<-chan domain.StreamChunk, <-chan error) {
	out, outErr := make(chan domain.StreamChunk), make(chan error, 1)
	log, model := cmp.Or(opts.Logger, slog.Default()), ""
	if req != nil {
		model = req.Model
	}
	go func() {
		defer close(out)
		defer close(outErr)
		var content strings.Builder
		var usage *domain.Usage
		for ch := range in {
			model = cmp.Or(ch.Model, model)
			if ch.Usage != nil {
				usage = ch.Usage
			}
			content.WriteString(ch.DeltaContent)
			select {
			case out <- ch:
			case <-ctx.Done():
				outErr <- ctx.Err()
				return
			}
		}
		if inErr != nil {
			select {
			case err, ok := <-inErr:
				if ok && err != nil {
					outErr <- err
					return
				}
			case <-ctx.Done():
				outErr <- ctx.Err()
				return
			}
		}
		resp := &domain.ChatCompletionResponse{Model: model, Usage: usage, Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: content.String()}}}}
		reqCopy := &domain.ChatCompletionRequest{Model: model, Stream: true}
		if req != nil {
			cp := *req
			cp.Stream = true
			reqCopy = &cp
		}
		rep := Measure(reqCopy, resp, false)
		rep.Stream = true
		recordAndNotify(ctx, log, opts, rep, false)
	}()
	return out, outErr
}
