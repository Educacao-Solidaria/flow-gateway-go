// Package tooluse decodifica deltas de tool_calls SSE e coordena o loop limitado de execução de ferramentas.
package tooluse

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sanitizer"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/validator"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

var (
	_                    openrouter.Client = (*Client)(nil)
	ErrInvalidToolCall   error             = gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_TOOL_CALL", "tool_call inválido", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	ErrMaxIterations     error             = gwerrors.Wrap(gwerrors.ErrRateLimited, "TOOL_MAX_ITERATIONS", "limite de iterações de ferramentas atingido", http.StatusTooManyRequests, -32029)
	ErrToolQuotaExceeded error             = gwerrors.Wrap(gwerrors.ErrRateLimited, "TOOL_QUOTA_EXCEEDED", "cota de chamadas ou payload de ferramenta excedida", http.StatusTooManyRequests, -32029)
	ErrToolNotAllowed    error             = gwerrors.Wrap(gwerrors.ErrInvalidPayload, "TOOL_NOT_ALLOWED", "ferramenta não permitida", http.StatusForbidden, -32003)
	reHeaderSecret                         = regexp.MustCompile(`(?i)\b(?:x-api-key|x-auth-token|proxy-authorization|set-cookie|cookie)["']?\s*[:=]\s*["']?([^\s"',;}{]{4,})["']?`)
)

type (
	Executor func(context.Context, domain.ToolCall) (string, error)
	Options  struct {
		Executor                                                      Executor
		Registry                                                      pkgmcp.Registry
		AutoDiscoverTools, FailOnToolError                            bool
		AllowedTools                                                  []string
		MaxIterations, MaxToolCalls, MaxArgumentBytes, MaxResultBytes int
		ToolTimeout                                                   time.Duration
		Sanitizer                                                     *sanitizer.Sanitizer
		Logger                                                        *slog.Logger
		OnToolCall                                                    func(context.Context, domain.StreamToolCall)
	}
	Client struct {
		next    openrouter.Client
		opts    Options
		allowed map[string]bool
	}
	Assembler struct {
		maxCalls, maxArgBytes, totalBytes int
		slots                             map[int]*callSlot
	}
	callSlot struct{ id, name, args string }
)

func NewAssembler(maxCalls, maxArgBytes int) *Assembler {
	return &Assembler{maxCalls: cmp.Or(maxCalls, 16), maxArgBytes: cmp.Or(maxArgBytes, 64<<10), slots: map[int]*callSlot{}}
}

// Feed incorpora fragmentos incrementais de tool_calls e emite deltas prontos para SSE.
func (a *Assembler) Feed(deltas []domain.ToolCallDelta) ([]domain.StreamToolCall, error) {
	out := make([]domain.StreamToolCall, 0, len(deltas))
	for _, d := range deltas {
		if d.Index < 0 || (d.Type != "" && d.Type != "function") {
			return nil, ErrInvalidToolCall
		}
		if d.Index >= a.maxCalls || (a.slots[d.Index] == nil && len(a.slots) >= a.maxCalls) || a.totalBytes+len(d.Function.Arguments) > a.maxArgBytes {
			return nil, ErrToolQuotaExceeded
		}
		if a.slots[d.Index] == nil {
			a.slots[d.Index] = &callSlot{}
		}
		s := a.slots[d.Index]
		id, name := strings.TrimSpace(d.ID), strings.TrimSpace(d.Function.Name)
		if (s.id != "" && id != "" && s.id != id) || (s.name != "" && name != "" && s.name != name) {
			return nil, ErrInvalidToolCall
		}
		s.id, s.name, a.totalBytes, s.args = cmp.Or(s.id, id), cmp.Or(s.name, name), a.totalBytes+len(d.Function.Arguments), s.args+d.Function.Arguments
		if s.id != "" && s.name != "" {
			out = append(out, domain.StreamToolCall{Index: d.Index, ID: s.id, Name: s.name, ArgumentsDelta: d.Function.Arguments})
		}
	}
	return out, nil
}

// Build valida todos os slots acumulados e devolve os ToolCalls ordenados por índice.
func (a *Assembler) Build() ([]domain.ToolCall, error) {
	calls := make([]domain.ToolCall, 0, len(a.slots))
	for _, idx := range slices.Sorted(maps.Keys(a.slots)) {
		s := a.slots[idx]
		args := cmp.Or(strings.TrimSpace(s.args), "{}")
		if s.id == "" || s.name == "" || args[0] != '{' || !json.Valid([]byte(args)) {
			return nil, ErrInvalidToolCall
		}
		calls = append(calls, domain.ToolCall{ID: s.id, Type: "function", Function: domain.FunctionCall{Name: s.name, Arguments: args}})
	}
	return calls, nil
}

func NewMCPExecutor(reg pkgmcp.Registry, val *validator.Cache) Executor {
	val = cmp.Or(val, new(validator.Cache))
	return func(ctx context.Context, call domain.ToolCall) (string, error) {
		if reg == nil {
			return "", ErrToolNotAllowed
		}
		tool, ok := reg.GetTool(call.Function.Name)
		if !ok {
			return "", fmt.Errorf("%w: %s", ErrToolNotAllowed, call.Function.Name)
		}
		raw := json.RawMessage(call.Function.Arguments)
		if err := val.Validate(tool, raw); err != nil {
			return "", err
		}
		res, err := tool.Execute(ctx, raw)
		if err != nil || res == nil {
			return "{}", err
		}
		if s, ok := res.(string); ok {
			return s, nil
		}
		b, err := json.Marshal(res)
		return string(b), err
	}
}

func New(next openrouter.Client, opts Options) (*Client, error) {
	if opts.Executor == nil && opts.Registry != nil {
		opts.Executor = NewMCPExecutor(opts.Registry, nil)
	}
	if next == nil || opts.Executor == nil || opts.MaxIterations < 0 || opts.MaxToolCalls < 0 || opts.MaxArgumentBytes < 0 || opts.MaxResultBytes < 0 || opts.ToolTimeout < 0 {
		return nil, errors.New("tooluse: configuração inválida")
	}
	opts.MaxIterations, opts.MaxToolCalls = min(cmp.Or(opts.MaxIterations, 8), 32), min(cmp.Or(opts.MaxToolCalls, 16), 64)
	opts.MaxArgumentBytes, opts.MaxResultBytes, opts.ToolTimeout = cmp.Or(opts.MaxArgumentBytes, 64<<10), cmp.Or(opts.MaxResultBytes, 64<<10), cmp.Or(opts.ToolTimeout, 15*time.Second)
	if opts.Sanitizer == nil {
		var err error
		if opts.Sanitizer, err = sanitizer.New(sanitizer.Options{DisableCPF: true, DisableEmail: true, CustomRules: []sanitizer.Rule{{Name: "header-secret", Kind: sanitizer.KindToken, Pattern: reHeaderSecret, Group: 1}}}); err != nil {
			return nil, err
		}
	}
	allowed := make(map[string]bool, len(opts.AllowedTools))
	for _, n := range opts.AllowedTools {
		if n = strings.TrimSpace(n); n != "" {
			allowed[n] = true
		}
	}
	return &Client{next: next, opts: opts, allowed: allowed}, nil
}

// CreateChatCompletion executa o loop síncrono de inferência e chamadas de ferramenta.
func (c *Client) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	ctx, own, allow, err := c.prepare(ctx, req)
	if err != nil {
		return nil, err
	}
	for used, iter := 0, 0; iter < c.opts.MaxIterations && ctx.Err() == nil; iter++ {
		resp, err := c.next.CreateChatCompletion(ctx, &own)
		if err != nil || resp == nil || len(resp.Choices) == 0 || resp.Choices[0].Message == nil {
			return resp, err
		}
		ch := resp.Choices[0]
		if len(ch.Message.ToolCalls) == 0 {
			if ch.FinishReason == "tool_calls" {
				return nil, ErrInvalidToolCall
			}
			return resp, nil
		}
		if used, err = c.step(ctx, &own, allow, ch.Message.Content, ch.Message.ToolCalls, used); err != nil {
			return nil, err
		}
	}
	return nil, cmp.Or(ctx.Err(), ErrMaxIterations)
}

// StreamChatCompletion coordena o streaming SSE com montagem de tool_calls e retomada automática entre turnos.
func (c *Client) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	ctx, own, allow, err := c.prepare(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	out, outErr := make(chan domain.StreamChunk), make(chan error, 1)
	go func() {
		defer close(out)
		defer close(outErr)
		for used, iter := 0, 0; iter < c.opts.MaxIterations && ctx.Err() == nil; iter++ {
			chunks, errs, err := c.next.StreamChatCompletion(ctx, &own)
			if err == nil {
				if text, calls, cerr := c.consumeTurn(ctx, chunks, errs, out, c.opts.MaxToolCalls-used); cerr != nil {
					err = cerr
				} else if len(calls) == 0 {
					return
				} else {
					used, err = c.step(ctx, &own, allow, text, calls, used)
				}
			}
			if err != nil {
				outErr <- err
				return
			}
		}
		outErr <- cmp.Or(ctx.Err(), ErrMaxIterations)
	}()
	return out, outErr, nil
}

func (c *Client) consumeTurn(ctx context.Context, chunks <-chan domain.StreamChunk, errs <-chan error, out chan<- domain.StreamChunk, remaining int) (string, []domain.ToolCall, error) {
	asm, finish := NewAssembler(remaining, c.opts.MaxArgumentBytes), ""
	var text strings.Builder
	for ch := range chunks {
		finish = cmp.Or(ch.FinishReason, finish)
		text.WriteString(ch.DeltaContent)
		if deltas, err := asm.Feed(ch.ToolCalls); err != nil {
			return "", nil, err
		} else if c.opts.OnToolCall != nil {
			for _, tc := range deltas {
				c.opts.OnToolCall(ctx, tc)
			}
		}
		if ch.DeltaContent != "" || (ch.IsLast && finish != "tool_calls" && len(asm.slots) == 0) {
			if ch.FinishReason == "tool_calls" || len(asm.slots) > 0 {
				ch.IsLast, ch.FinishReason = false, ""
			}
			select {
			case out <- ch:
			case <-ctx.Done():
				return "", nil, ctx.Err()
			}
		}
	}
	var err error
	if errs != nil {
		err = <-errs
	}
	if err == nil && ctx.Err() == nil && len(asm.slots) == 0 && finish == "tool_calls" {
		err = ErrInvalidToolCall
	}
	if err != nil || ctx.Err() != nil || len(asm.slots) == 0 {
		return text.String(), nil, cmp.Or(err, ctx.Err())
	}
	calls, err := asm.Build()
	return text.String(), calls, err
}

func (c *Client) prepare(ctx context.Context, req *domain.ChatCompletionRequest) (context.Context, domain.ChatCompletionRequest, map[string]bool, error) {
	ctx = cmp.Or(ctx, context.Background())
	if err := ctx.Err(); err != nil || req == nil || len(req.Messages) == 0 {
		return ctx, domain.ChatCompletionRequest{}, nil, cmp.Or(ctx.Err(), error(gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", "requisição vazia", http.StatusBadRequest, jsonrpc.CodeInvalidParams)))
	}
	own := *req
	own.Messages = slices.Clone(req.Messages)
	if c.opts.AutoDiscoverTools && len(own.Tools) == 0 && c.opts.Registry != nil {
		for _, d := range c.opts.Registry.ListTools() {
			own.Tools = append(own.Tools, domain.Tool{Type: "function", Function: domain.FunctionDefinition{Name: d.Name, Description: d.Description, Parameters: d.InputSchema}})
		}
	}
	allow := maps.Clone(c.allowed)
	if len(own.Tools) > 0 {
		allow = make(map[string]bool, len(own.Tools))
		for _, t := range own.Tools {
			if n := strings.TrimSpace(t.Function.Name); n != "" && (len(c.allowed) == 0 || c.allowed[n]) {
				allow[n] = true
			}
		}
	}
	return ctx, own, allow, nil
}

func (c *Client) step(ctx context.Context, own *domain.ChatCompletionRequest, allow map[string]bool, assistantText string, calls []domain.ToolCall, used int) (int, error) {
	if used+len(calls) > c.opts.MaxToolCalls {
		return used, ErrToolQuotaExceeded
	}
	validated := slices.Clone(calls)
	for i, call := range validated {
		args := cmp.Or(strings.TrimSpace(call.Function.Arguments), "{}")
		if len(args) > c.opts.MaxArgumentBytes {
			return used, ErrToolQuotaExceeded
		}
		if strings.TrimSpace(call.ID) == "" || (call.Type != "" && call.Type != "function") || strings.TrimSpace(call.Function.Name) == "" || args[0] != '{' || !json.Valid([]byte(args)) {
			return used, ErrInvalidToolCall
		}
		if allow != nil && !allow[call.Function.Name] {
			cmp.Or(c.opts.Logger, slog.Default()).WarnContext(ctx, "tooluse: ferramenta bloqueada", "tool", call.Function.Name)
			return used, fmt.Errorf("%w: %s", ErrToolNotAllowed, call.Function.Name)
		}
		validated[i].Function.Arguments = args
	}
	msgs, errs := make([]domain.ChatMessage, len(validated)), make([]error, len(validated))
	var wg sync.WaitGroup
	for i, call := range validated {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tctx, cancel := context.WithTimeout(ctx, c.opts.ToolTimeout)
			out, err := c.opts.Executor(tctx, call)
			cancel()
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, ErrToolNotAllowed) || (c.opts.FailOnToolError && errors.Is(err, gwerrors.ErrInvalidPayload)) {
					errs[i] = cmp.Or(ctx.Err(), err)
					return
				}
				if c.opts.FailOnToolError {
					errs[i] = errors.New(c.opts.Sanitizer.Sanitize(err.Error()).Text)
					return
				}
				out = fmt.Sprintf(`{"error":%q}`, err.Error())
			}
			if safe := c.opts.Sanitizer.Sanitize(out).Text; len(safe) > c.opts.MaxResultBytes {
				errs[i] = ErrToolQuotaExceeded
			} else {
				msgs[i] = domain.ChatMessage{Role: domain.RoleTool, Name: call.Function.Name, ToolCallID: call.ID, Content: safe}
			}
		}()
	}
	wg.Wait()
	if err := cmp.Or(errs...); err != nil {
		return used, err
	}
	own.Messages = append(append(own.Messages, domain.ChatMessage{Role: domain.RoleAssistant, Content: assistantText, ToolCalls: validated}), msgs...)
	return used + len(validated), nil
}
