// Package postprocess implementa o estágio de pós-processamento para medição
// exata dos tokens reais retornados pelo upstream (em respostas síncronas ou
// chunks de uso em streaming SSE), com fallback determinístico de contagem
// quando o provedor omite Usage, integração com internal/pipeline e registro
// em internal/metrics.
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
	// SourceUpstream indica tokens reais informados pelo upstream no campo Usage.
	SourceUpstream Source = "upstream"
	// SourceEstimated indica contagem estimada localmente quando o upstream omitiu Usage.
	SourceEstimated Source = "estimated"
	// SourceCache indica resposta servida pelo cache sem consumo de tokens no upstream.
	SourceCache Source = "cache"

	// MetaTokenReport é a chave usada em CallContext.Metadata para expor o TokenReport.
	MetaTokenReport = "postprocess_token_report"
)

type (
	// TokenReport consolida a medição de tokens de uma execução (síncrona ou stream).
	TokenReport struct {
		Model            string
		PromptTokens     int
		CompletionTokens int
		TotalTokens      int
		Source           Source
		Stream           bool
		CacheHit         bool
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
// upstream e recorrendo à estimativa determinística somente quando ausente.
func Measure(req *domain.ChatCompletionRequest, resp *domain.ChatCompletionResponse, cacheHit bool) TokenReport {
	var model string
	if resp != nil {
		model = resp.Model
	}
	if model == "" && req != nil {
		model = req.Model
	}
	stream := req != nil && req.Stream
	if resp != nil && hasUsage(resp.Usage) {
		p := max(resp.Usage.PromptTokens, 0)
		c := max(resp.Usage.CompletionTokens, 0)
		t := max(resp.Usage.TotalTokens, p+c)
		return TokenReport{
			Model:            model,
			PromptTokens:     p,
			CompletionTokens: c,
			TotalTokens:      t,
			Source:           SourceUpstream,
			Stream:           stream,
			CacheHit:         cacheHit,
		}
	}
	if cacheHit {
		return TokenReport{
			Model:    model,
			Source:   SourceCache,
			Stream:   stream,
			CacheHit: true,
		}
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
	return TokenReport{
		Model:            model,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		TotalTokens:      promptTokens + completionTokens,
		Source:           SourceEstimated,
		Stream:           stream,
	}
}

// PostInterceptor retorna um pipeline.PostInterceptor que mede os tokens reais
// da resposta (síncrona ou reconstruída do stream), grava o TokenReport em
// cc.Metadata[MetaTokenReport] e notifica métricas/callback configurados.
func PostInterceptor(opts Options) pipeline.PostInterceptor {
	log := cmp.Or(opts.Logger, slog.Default())
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc == nil {
			return nil
		}
		rep := Measure(cc.Request, cc.Response, cc.CacheHit)
		if opts.FallbackEstimate && !cc.CacheHit && cc.Response != nil && cc.Response.Usage == nil && rep.TotalTokens > 0 {
			cc.Response.Usage = &domain.Usage{
				PromptTokens:     rep.PromptTokens,
				CompletionTokens: rep.CompletionTokens,
				TotalTokens:      rep.TotalTokens,
			}
		}
		if cc.Metadata == nil {
			cc.Metadata = make(map[string]any, 1)
		}
		cc.SetMeta(MetaTokenReport, rep)
		if opts.Metrics != nil && !cc.CacheHit && (rep.Source == SourceUpstream || opts.FallbackEstimate) {
			opts.Metrics.LLMTokens(rep.Model, rep.PromptTokens, rep.CompletionTokens)
		}
		log.DebugContext(ctx, "postprocess: tokens medidos",
			"model", rep.Model, "source", rep.Source, "stream", rep.Stream,
			"prompt_tokens", rep.PromptTokens, "completion_tokens", rep.CompletionTokens, "total_tokens", rep.TotalTokens)
		if opts.OnReport != nil {
			opts.OnReport(ctx, rep)
		}
		return nil
	}
}

// Tee encaminha o stream (in, inErr) sem alterar os chunks e mede os tokens
// reais ao término bem-sucedido do stream, usando o chunk de Usage do upstream
// ou estimativa de fallback quando omitido.
func Tee(ctx context.Context, req *domain.ChatCompletionRequest, in <-chan domain.StreamChunk, inErr <-chan error, opts Options) (<-chan domain.StreamChunk, <-chan error) {
	out, outErr := make(chan domain.StreamChunk), make(chan error, 1)
	log := cmp.Or(opts.Logger, slog.Default())
	go func() {
		defer close(out)
		defer close(outErr)
		var content strings.Builder
		var model string
		var usage *domain.Usage
		if req != nil {
			model = req.Model
		}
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
		resp := &domain.ChatCompletionResponse{
			Model: model,
			Choices: []domain.Choice{{
				Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: content.String()},
			}},
			Usage: usage,
		}
		var reqCopy *domain.ChatCompletionRequest
		if req != nil {
			cp := *req
			cp.Stream = true
			reqCopy = &cp
		} else {
			reqCopy = &domain.ChatCompletionRequest{Model: model, Stream: true}
		}
		rep := Measure(reqCopy, resp, false)
		rep.Stream = true
		if opts.Metrics != nil && (rep.Source == SourceUpstream || opts.FallbackEstimate) {
			opts.Metrics.LLMTokens(rep.Model, rep.PromptTokens, rep.CompletionTokens)
		}
		log.DebugContext(ctx, "postprocess: tokens medidos no stream",
			"model", rep.Model, "source", rep.Source,
			"prompt_tokens", rep.PromptTokens, "completion_tokens", rep.CompletionTokens, "total_tokens", rep.TotalTokens)
		if opts.OnReport != nil {
			opts.OnReport(ctx, rep)
		}
	}()
	return out, outErr
}

func hasUsage(u *domain.Usage) bool {
	return u != nil && (u.PromptTokens > 0 || u.CompletionTokens > 0 || u.TotalTokens > 0)
}
