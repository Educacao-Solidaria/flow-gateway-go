package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	internalmcp "github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

const (
	// ToolDispatchLLM é o nome canônico da tool MCP de execução de inferência na OpenRouter.
	ToolDispatchLLM = "dispatch_llm"
	// MaxDispatchTokens limita max_tokens aceito pelo payload OpenRouter nesta tool.
	MaxDispatchTokens = 128000
	// MethodNotificationLLMChunk é a notificação MCP emitida durante streaming via Peer.
	MethodNotificationLLMChunk = "notifications/llm_chunk"
)

// DispatchLLMOptions configura a tool dispatch_llm.
type DispatchLLMOptions struct {
	AllowedModels []string
	MaxTokensCap  int
	Logger        *slog.Logger
}

// DispatchLLMOutput modela o resultado consolidado retornado por dispatch_llm.
type DispatchLLMOutput struct {
	ID           string            `json:"id,omitempty"`
	Model        string            `json:"model"`
	Content      string            `json:"content"`
	ToolCalls    []domain.ToolCall `json:"tool_calls,omitempty"`
	FinishReason string            `json:"finish_reason,omitempty"`
	Usage        *domain.Usage     `json:"usage,omitempty"`
	Streamed     bool              `json:"streamed,omitempty"`
	Chunks       int               `json:"chunks,omitempty"`
	LatencyMs    float64           `json:"latency_ms"`
}

// DispatchLLMTool implementa pkgmcp.Tool validando o payload OpenRouter e executando o upstream.
type DispatchLLMTool struct {
	client openrouter.Client
	opts   DispatchLLMOptions
	log    *slog.Logger
}

var _ pkgmcp.Tool = (*DispatchLLMTool)(nil)

// NewDispatchLLMTool valida as dependências e instancia a tool dispatch_llm.
func NewDispatchLLMTool(client openrouter.Client, opts DispatchLLMOptions) (*DispatchLLMTool, error) {
	if client == nil {
		return nil, errors.New("mcptools: openrouter client não pode ser nil")
	}
	if opts.MaxTokensCap < 0 || opts.MaxTokensCap > MaxDispatchTokens {
		return nil, fmt.Errorf("mcptools: max_tokens_cap inválido (%d): esperado [0, %d]", opts.MaxTokensCap, MaxDispatchTokens)
	}
	if opts.MaxTokensCap == 0 {
		opts.MaxTokensCap = MaxDispatchTokens
	}
	opts.AllowedModels = slices.Clone(opts.AllowedModels)
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &DispatchLLMTool{client: client, opts: opts, log: opts.Logger}, nil
}

// Name retorna o identificador MCP da tool.
func (t *DispatchLLMTool) Name() string { return ToolDispatchLLM }

// Description retorna a descrição da tool exibida em tools/list.
func (t *DispatchLLMTool) Description() string {
	return "Valida o payload OpenRouter e executa inferência em modelos upstream (síncrono ou streaming)."
}

// InputSchema retorna o JSON Schema compatível com internal/validator para validação do payload OpenRouter.
func (t *DispatchLLMTool) InputSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"model", "messages"},
		"properties": map[string]any{
			"model": map[string]any{"type": "string", "minLength": 1},
			"messages": map[string]any{
				"type":     "array",
				"minItems": 1,
				"items": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"required":             []string{"role", "content"},
					"properties": map[string]any{
						"role":         map[string]any{"type": "string", "enum": []string{"system", "user", "assistant", "tool"}},
						"content":      map[string]any{"type": "string"},
						"name":         map[string]any{"type": "string", "minLength": 1},
						"tool_call_id": map[string]any{"type": "string", "minLength": 1},
						"tool_calls": map[string]any{
							"type": "array",
							"items": map[string]any{
								"type":                 "object",
								"additionalProperties": false,
								"required":             []string{"id", "type", "function"},
								"properties": map[string]any{
									"id":   map[string]any{"type": "string", "minLength": 1},
									"type": map[string]any{"type": "string", "const": "function"},
									"function": map[string]any{
										"type":                 "object",
										"additionalProperties": false,
										"required":             []string{"name", "arguments"},
										"properties": map[string]any{
											"name":      map[string]any{"type": "string", "minLength": 1},
											"arguments": map[string]any{"type": "string"},
										},
									},
								},
							},
						},
					},
				},
			},
			"stream":      map[string]any{"type": "boolean"},
			"temperature": map[string]any{"type": "number", "minimum": 0.0, "maximum": 2.0},
			"max_tokens":  map[string]any{"type": "integer", "minimum": 1, "maximum": t.opts.MaxTokensCap},
			"tenant_id":   map[string]any{"type": "string", "minLength": 1},
			"tools": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"required":             []string{"type", "function"},
					"properties": map[string]any{
						"type": map[string]any{"type": "string", "const": "function"},
						"function": map[string]any{
							"type":                 "object",
							"additionalProperties": false,
							"required":             []string{"name", "parameters"},
							"properties": map[string]any{
								"name":        map[string]any{"type": "string", "minLength": 1},
								"description": map[string]any{"type": "string"},
								"parameters":  map[string]any{"type": "object"},
							},
						},
					},
				},
			},
		},
	}
}

// Execute valida o payload OpenRouter e executa CreateChatCompletion ou StreamChatCompletion.
func (t *DispatchLLMTool) Execute(ctx context.Context, args json.RawMessage) (any, error) {
	req, err := t.parseAndValidate(args)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	if req.Stream {
		return t.executeStream(ctx, req, start)
	}
	resp, err := t.client.CreateChatCompletion(ctx, req)
	if err != nil {
		return nil, mapLLMError(ctx, err)
	}
	if resp == nil || len(resp.Choices) == 0 || resp.Choices[0].Message == nil {
		return nil, errors.New("dispatch_llm: resposta upstream vazia ou sem escolhas")
	}
	ch := resp.Choices[0]
	ms := float64(time.Since(start).Microseconds()) / 1000.0
	t.log.DebugContext(ctx, "mcptools: dispatch_llm concluído", "model", resp.Model, "finish_reason", ch.FinishReason, "latency_ms", ms)
	return DispatchLLMOutput{
		ID:           resp.ID,
		Model:        resp.Model,
		Content:      ch.Message.Content,
		ToolCalls:    ch.Message.ToolCalls,
		FinishReason: ch.FinishReason,
		Usage:        resp.Usage,
		LatencyMs:    ms,
	}, nil
}

func (t *DispatchLLMTool) executeStream(ctx context.Context, req *domain.ChatCompletionRequest, start time.Time) (any, error) {
	chunks, errs, err := t.client.StreamChatCompletion(ctx, req)
	if err != nil {
		return nil, mapLLMError(ctx, err)
	}
	peer, hasPeer := internalmcp.PeerFromContext(ctx)
	var b strings.Builder
	var id, model, finish string
	var usage *domain.Usage
	var count int
	for ch := range chunks {
		count++
		if id == "" {
			id = ch.ID
		}
		if ch.Model != "" {
			model = ch.Model
		}
		if ch.Usage != nil {
			usage = ch.Usage
		}
		b.WriteString(ch.DeltaContent)
		if ch.FinishReason != "" {
			finish = ch.FinishReason
		}
		if hasPeer {
			_ = peer.Notify(ctx, MethodNotificationLLMChunk, ch)
		}
	}
	if errs != nil {
		if serr, ok := <-errs; ok && serr != nil {
			return nil, mapLLMError(ctx, serr)
		}
	}
	if model == "" {
		model = req.Model
	}
	ms := float64(time.Since(start).Microseconds()) / 1000.0
	t.log.DebugContext(ctx, "mcptools: dispatch_llm stream concluído", "model", model, "chunks", count, "finish_reason", finish, "latency_ms", ms)
	return DispatchLLMOutput{
		ID: id, Model: model, Content: b.String(), FinishReason: finish, Usage: usage, Streamed: true, Chunks: count, LatencyMs: ms,
	}, nil
}

func (t *DispatchLLMTool) parseAndValidate(raw json.RawMessage) (*domain.ChatCompletionRequest, error) {
	var req domain.ChatCompletionRequest
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return nil, invalidArgsErr("payload openrouter inválido")
	}
	if strings.TrimSpace(req.Model) == "" {
		return nil, invalidArgsErr("campo model não pode ser vazio")
	}
	if len(t.opts.AllowedModels) > 0 && !slices.Contains(t.opts.AllowedModels, req.Model) {
		return nil, gwerrors.NewModelNotFoundError(req.Model)
	}
	if len(req.Messages) == 0 {
		return nil, invalidArgsErr("messages deve conter ao menos uma mensagem")
	}
	for i, m := range req.Messages {
		switch m.Role {
		case domain.RoleSystem, domain.RoleUser, domain.RoleAssistant, domain.RoleTool:
		default:
			return nil, invalidArgsErr(fmt.Sprintf("role inválido em messages[%d]", i))
		}
		if strings.TrimSpace(m.Content) == "" && len(m.ToolCalls) == 0 {
			return nil, invalidArgsErr(fmt.Sprintf("content ou tool_calls obrigatório em messages[%d]", i))
		}
		if m.Role == domain.RoleTool && strings.TrimSpace(m.ToolCallID) == "" {
			return nil, invalidArgsErr(fmt.Sprintf("tool_call_id obrigatório para role tool em messages[%d]", i))
		}
	}
	temp := float64(req.Temperature)
	if math.IsNaN(temp) || math.IsInf(temp, 0) || temp < 0 || temp > 2 {
		return nil, invalidArgsErr("temperature deve estar entre 0 e 2")
	}
	if req.MaxTokens < 0 || req.MaxTokens > t.opts.MaxTokensCap {
		return nil, invalidArgsErr(fmt.Sprintf("max_tokens deve estar entre 1 e %d", t.opts.MaxTokensCap))
	}
	for i, tool := range req.Tools {
		if tool.Type != "function" || strings.TrimSpace(tool.Function.Name) == "" {
			return nil, invalidArgsErr(fmt.Sprintf("definição inválida em tools[%d]", i))
		}
	}
	return &req, nil
}

func mapLLMError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, gwerrors.ErrUpstreamTimeout) {
		return gwerrors.Wrap(gwerrors.ErrUpstreamTimeout, "LLM_TIMEOUT", "timeout na inferência openrouter", http.StatusGatewayTimeout, -32008)
	}
	return err
}
