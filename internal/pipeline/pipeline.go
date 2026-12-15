// Package pipeline implementa uma cadeia de responsabilidade modular em três
// estágios (pre-process, llm, post-process) compatível com openrouter.Client.
package pipeline

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

// Stage identifica a fase de execução no pipeline.
type Stage string

const (
	StagePreProcess  Stage = "pre-process"
	StageLLM         Stage = "llm"
	StagePostProcess Stage = "post-process"
)

type (
	PreInterceptor  func(ctx context.Context, cc *CallContext) error
	PostInterceptor func(ctx context.Context, cc *CallContext) error
	LLMHandler      func(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error)
	Middleware      func(next LLMHandler) LLMHandler

	PreHook struct {
		Name string
		Fn   PreInterceptor
	}
	PostHook struct {
		Name string
		Fn   PostInterceptor
	}
	Options struct {
		Pre         []PreHook
		Middlewares []Middleware
		Post        []PostHook
		Logger      *slog.Logger
	}
	// CallContext transporta estado mutável por requisição entre pre-process, llm e post-process.
	CallContext struct {
		Request          *domain.ChatCompletionRequest
		Response         *domain.ChatCompletionResponse
		RetrievedContext []string
		CacheHit         bool
		BypassCache      bool
		Metadata         map[string]any
		StageLatencies   map[Stage]time.Duration
		StartedAt        time.Time
		shortCircuit     bool
	}
	// Pipeline compõe interceptors de pre-process, middlewares LLM e post-process.
	Pipeline struct {
		client openrouter.Client
		log    *slog.Logger
		mu     sync.RWMutex
		pre    []PreHook
		mws    []Middleware
		post   []PostHook
	}
)

var _ openrouter.Client = (*Pipeline)(nil)

func NewCallContext(req *domain.ChatCompletionRequest) *CallContext {
	return &CallContext{
		Request: req, Metadata: make(map[string]any), StageLatencies: make(map[Stage]time.Duration, 3), StartedAt: time.Now(),
	}
}

func (c *CallContext) ShortCircuit(resp *domain.ChatCompletionResponse) {
	c.Response = resp
	c.shortCircuit = resp != nil
}
func (c *CallContext) ShortCircuited() bool           { return c.shortCircuit }
func (c *CallContext) SetMeta(key string, val any)    { c.Metadata[key] = val }
func (c *CallContext) GetMeta(key string) (any, bool) { v, ok := c.Metadata[key]; return v, ok }

// New valida as dependências e cria o pipeline ao redor de client.
func New(client openrouter.Client, opts Options) (*Pipeline, error) {
	if client == nil {
		return nil, errors.New("pipeline: openrouter client não pode ser nil")
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	p := &Pipeline{client: client, log: log}
	for _, h := range opts.Pre {
		if err := p.UsePre(h.Name, h.Fn); err != nil {
			return nil, err
		}
	}
	for _, m := range opts.Middlewares {
		if err := p.UseLLM(m); err != nil {
			return nil, err
		}
	}
	for _, h := range opts.Post {
		if err := p.UsePost(h.Name, h.Fn); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (p *Pipeline) UsePre(name string, fn PreInterceptor) error {
	if strings.TrimSpace(name) == "" || fn == nil {
		return errors.New("pipeline: pre-hook exige nome e função")
	}
	p.mu.Lock()
	p.pre = append(p.pre, PreHook{Name: name, Fn: fn})
	p.mu.Unlock()
	return nil
}

func (p *Pipeline) UseLLM(mw Middleware) error {
	if mw == nil {
		return errors.New("pipeline: middleware não pode ser nil")
	}
	p.mu.Lock()
	p.mws = append(p.mws, mw)
	p.mu.Unlock()
	return nil
}

func (p *Pipeline) UsePost(name string, fn PostInterceptor) error {
	if strings.TrimSpace(name) == "" || fn == nil {
		return errors.New("pipeline: post-hook exige nome e função")
	}
	p.mu.Lock()
	p.post = append(p.post, PostHook{Name: name, Fn: fn})
	p.mu.Unlock()
	return nil
}

// CreateChatCompletion implementa openrouter.Client delegando para Execute.
func (p *Pipeline) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	cc, err := p.Execute(ctx, req)
	if err != nil {
		return nil, err
	}
	return cc.Response, nil
}

// Execute roda os estágios pre-process -> llm (se não houver short-circuit) -> post-process.
func (p *Pipeline) Execute(ctx context.Context, req *domain.ChatCompletionRequest) (*CallContext, error) {
	if req == nil {
		return nil, errNilRequest()
	}
	cc := NewCallContext(cloneRequest(req))
	pre, mws, post := p.snapshot()
	if err := p.runPre(ctx, cc, pre); err != nil {
		return cc, err
	}
	if !cc.ShortCircuited() {
		llmStart := time.Now()
		resp, err := p.buildLLM(mws)(ctx, cc.Request)
		cc.StageLatencies[StageLLM] = time.Since(llmStart)
		if err != nil {
			return cc, err
		}
		cc.Response = resp
	}
	if err := p.runPost(ctx, cc, post); err != nil {
		return cc, err
	}
	return cc, nil
}

// StreamChatCompletion executa pre-process, faz streaming (ou emite resposta em short-circuit) e roda post-process.
func (p *Pipeline) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	if req == nil {
		return nil, nil, errNilRequest()
	}
	cc := NewCallContext(cloneRequest(req))
	pre, _, post := p.snapshot()
	if err := p.runPre(ctx, cc, pre); err != nil {
		return nil, nil, err
	}
	if cc.ShortCircuited() {
		return p.streamShortCircuit(ctx, cc, post)
	}
	llmStart := time.Now()
	upCh, upErr, err := p.client.StreamChatCompletion(ctx, cc.Request)
	if err != nil {
		return nil, nil, err
	}
	outCh, outErr := make(chan domain.StreamChunk, 16), make(chan error, 1)
	go func() {
		defer close(outCh)
		defer close(outErr)
		var content strings.Builder
		var id, model, finish string
		var usage *domain.Usage
		for ch := range upCh {
			id = cmp.Or(id, ch.ID)
			model = cmp.Or(ch.Model, model)
			finish = cmp.Or(ch.FinishReason, finish)
			if ch.Usage != nil {
				usage = ch.Usage
			}
			content.WriteString(ch.DeltaContent)
			select {
			case outCh <- ch:
			case <-ctx.Done():
				outErr <- ctx.Err()
				return
			}
		}
		if upErr != nil {
			if serr, ok := <-upErr; ok && serr != nil {
				outErr <- serr
				return
			}
		}
		cc.StageLatencies[StageLLM] = time.Since(llmStart)
		cc.Response = &domain.ChatCompletionResponse{
			ID: id, Object: "chat.completion", Created: time.Now().Unix(), Model: cmp.Or(model, cc.Request.Model),
			Choices: []domain.Choice{{Index: 0, Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: content.String()}, FinishReason: finish}},
			Usage:   usage,
		}
		if perr := p.runPost(ctx, cc, post); perr != nil {
			outErr <- perr
		}
	}()
	return outCh, outErr, nil
}

func (p *Pipeline) streamShortCircuit(ctx context.Context, cc *CallContext, post []PostHook) (<-chan domain.StreamChunk, <-chan error, error) {
	outCh, outErr := make(chan domain.StreamChunk, 1), make(chan error, 1)
	go func() {
		defer close(outCh)
		defer close(outErr)
		var text, finish string
		if len(cc.Response.Choices) > 0 && cc.Response.Choices[0].Message != nil {
			text, finish = cc.Response.Choices[0].Message.Content, cc.Response.Choices[0].FinishReason
		}
		select {
		case outCh <- domain.StreamChunk{ID: cc.Response.ID, Model: cc.Response.Model, DeltaContent: text, FinishReason: cmp.Or(finish, "stop"), IsLast: true}:
		case <-ctx.Done():
			outErr <- ctx.Err()
			return
		}
		if err := p.runPost(ctx, cc, post); err != nil {
			outErr <- err
		}
	}()
	return outCh, outErr, nil
}

func (p *Pipeline) runPre(ctx context.Context, cc *CallContext, hooks []PreHook) error {
	start := time.Now()
	defer func() { cc.StageLatencies[StagePreProcess] = time.Since(start) }()
	for _, h := range hooks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := h.Fn(ctx, cc); err != nil {
			p.log.DebugContext(ctx, "pipeline: pre-hook interrompeu", "hook", h.Name, "err", err)
			return fmt.Errorf("pipeline pre (%s): %w", h.Name, err)
		}
		if cc.ShortCircuited() {
			p.log.DebugContext(ctx, "pipeline: short-circuit no pre-process", "hook", h.Name, "cache_hit", cc.CacheHit)
			return nil
		}
	}
	return nil
}

func (p *Pipeline) runPost(ctx context.Context, cc *CallContext, hooks []PostHook) error {
	start := time.Now()
	defer func() { cc.StageLatencies[StagePostProcess] = time.Since(start) }()
	for _, h := range hooks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := h.Fn(ctx, cc); err != nil {
			p.log.DebugContext(ctx, "pipeline: post-hook falhou", "hook", h.Name, "err", err)
			return fmt.Errorf("pipeline post (%s): %w", h.Name, err)
		}
	}
	return nil
}

func (p *Pipeline) buildLLM(mws []Middleware) LLMHandler {
	h := LLMHandler(p.client.CreateChatCompletion)
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

func (p *Pipeline) snapshot() ([]PreHook, []Middleware, []PostHook) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return slices.Clone(p.pre), slices.Clone(p.mws), slices.Clone(p.post)
}

func cloneRequest(req *domain.ChatCompletionRequest) *domain.ChatCompletionRequest {
	cp := *req
	cp.Messages, cp.Tools = slices.Clone(req.Messages), slices.Clone(req.Tools)
	return &cp
}

func errNilRequest() error {
	return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", "requisição nula no pipeline", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
}
