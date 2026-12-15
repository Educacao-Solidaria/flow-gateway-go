// Package mcp implementa o parser e o dispatcher de mensagens JSON-RPC 2.0
// para o servidor MCP do gateway, integrando pkg/jsonrpc, pkg/mcp.Registry,
// internal/validator e internal/mcpws.
package mcp

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/logger"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpws"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/validator"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/version"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

const (
	DefaultProtocolVersion        = "2025-03-26"
	MethodInitialize              = "initialize"
	MethodPing                    = "ping"
	MethodToolsList               = "tools/list"
	MethodToolsCall               = "tools/call"
	MethodResourcesList           = "resources/list"
	MethodResourcesRead           = "resources/read"
	MethodPromptsList             = "prompts/list"
	MethodPromptsGet              = "prompts/get"
	MethodNotificationInitialized = "notifications/initialized"
)

type (
	MessageError struct {
		ID  *jsonrpc.ID
		Err *jsonrpc.Error
	}
	HandlerFunc func(ctx context.Context, params json.RawMessage) (any, error)
	Options     struct {
		ProtocolVersion, ServerName, ServerVersion, Instructions string
		SupportedVersions                                        []string
		Capabilities                                             *ServerCapabilities
		StrictProtocolVersion, RequireHandshake                  bool
		Validator                                                *validator.Cache
		Logger                                                   *slog.Logger
	}
	Dispatcher struct {
		registry  pkgmcp.Registry
		validator *validator.Cache
		opts      Options
		log       *slog.Logger
		sessions  *sessionStore
		mu        sync.RWMutex
		handlers  map[string]HandlerFunc
	}
	peerKey struct{}
)

var _ mcpws.Dispatcher = (*Dispatcher)(nil)

func (e *MessageError) Error() string { return e.Err.Error() }
func (e *MessageError) Unwrap() error { return e.Err }
func rpcErr(c int, m string) error    { return &jsonrpc.Error{Code: c, Message: m} }
func msgErr(id *jsonrpc.ID, c int, m string) error {
	return &MessageError{ID: id, Err: &jsonrpc.Error{Code: c, Message: m}}
}

// PeerFromContext recupera o mcpws.Peer associado à chamada em curso, se houver.
func PeerFromContext(ctx context.Context) (mcpws.Peer, bool) {
	p, ok := ctx.Value(peerKey{}).(mcpws.Peer)
	return p, ok && p != nil
}

// ErrorResponse converte um erro de parsing ou despacho em *jsonrpc.Response.
func ErrorResponse(id *jsonrpc.ID, err error) *jsonrpc.Response {
	if me := (*MessageError)(nil); errors.As(err, &me) {
		return jsonrpc.NewErrorResponse(me.ID, me.Err.Code, me.Err.Message, me.Err.Data)
	}
	if re := (*jsonrpc.Error)(nil); errors.As(err, &re) {
		return jsonrpc.NewErrorResponse(id, re.Code, re.Message, re.Data)
	}
	return jsonrpc.NewErrorResponse(id, jsonrpc.CodeInternalError, err.Error(), nil)
}

// ParseMessage analisa bytes JSON brutos em uma Request JSON-RPC 2.0 unitária para MCP.
func ParseMessage(payload []byte) (*jsonrpc.Request, error) {
	t := bytes.TrimSpace(payload)
	if len(t) == 0 || !json.Valid(t) {
		return nil, msgErr(nil, jsonrpc.CodeParseError, "JSON inválido")
	}
	var f map[string]json.RawMessage
	if t[0] != '{' || json.Unmarshal(t, &f) != nil {
		return nil, msgErr(nil, jsonrpc.CodeInvalidRequest, "mensagem json-rpc deve ser um objeto JSON")
	}
	reqID, ok := parseID(f["id"])
	var ver, method string
	p := bytes.TrimSpace(f["params"])
	if !ok || json.Unmarshal(f["jsonrpc"], &ver) != nil || ver != jsonrpc.Version ||
		json.Unmarshal(f["method"], &method) != nil || strings.TrimSpace(method) == "" ||
		(len(p) > 0 && p[0] != '{' && p[0] != '[') {
		return nil, msgErr(reqID, jsonrpc.CodeInvalidRequest, "requisição json-rpc 2.0 inválida")
	}
	return &jsonrpc.Request{JSONRPC: ver, ID: reqID, Method: method, Params: bytes.Clone(p)}, nil
}

func parseID(raw json.RawMessage) (*jsonrpc.ID, bool) {
	v := bytes.TrimSpace(raw)
	if len(v) == 0 || bytes.Equal(v, []byte("null")) {
		return nil, true
	}
	var s string
	var n float64
	if (v[0] == '"' && json.Unmarshal(v, &s) == nil) || ((v[0] == '-' || (v[0] >= '0' && v[0] <= '9')) && json.Unmarshal(v, &n) == nil) {
		var id jsonrpc.ID
		return &id, json.Unmarshal(v, &id) == nil
	}
	return nil, false
}

func decodeParams(raw json.RawMessage, dst any) error {
	if p := bytes.TrimSpace(raw); len(p) > 0 && (p[0] != '{' || json.Unmarshal(p, dst) != nil) {
		return rpcErr(jsonrpc.CodeInvalidParams, "params inválido ou não é objeto JSON")
	}
	return nil
}

// NewDispatcher instancia o roteador MCP conectado ao registry de tools, resources e prompts.
func NewDispatcher(reg pkgmcp.Registry, opts Options) (*Dispatcher, error) {
	if reg == nil {
		return nil, errors.New("mcp: registry não pode ser nil")
	}
	opts.ProtocolVersion = cmp.Or(opts.ProtocolVersion, DefaultProtocolVersion)
	opts.SupportedVersions = normalizeSupported(opts.ProtocolVersion, opts.SupportedVersions)
	caps := DefaultCapabilities()
	if opts.Capabilities != nil {
		caps = opts.Capabilities.clone()
	}
	opts.Capabilities = &caps
	opts.ServerName = cmp.Or(opts.ServerName, "flow-gateway")
	opts.ServerVersion = cmp.Or(opts.ServerVersion, version.Version)
	opts.Validator = cmp.Or(opts.Validator, new(validator.Cache))
	opts.Logger = cmp.Or(opts.Logger, slog.Default())
	d := &Dispatcher{registry: reg, validator: opts.Validator, opts: opts, log: opts.Logger, sessions: &sessionStore{byID: map[any]*Session{}}}
	d.handlers = map[string]HandlerFunc{
		MethodPing:                    objHandler(func(context.Context) (any, error) { return map[string]any{}, nil }),
		MethodInitialize:              d.handleInitialize,
		MethodToolsList:               sortedList("tools", reg.ListTools, func(t pkgmcp.ToolDescription) string { return t.Name }),
		MethodToolsCall:               d.handleToolsCall,
		MethodResourcesList:           sortedList("resources", reg.ListResources, func(r pkgmcp.ResourceDescription) string { return r.URI }),
		MethodResourcesRead:           d.handleResourcesRead,
		MethodPromptsList:             sortedList("prompts", reg.ListPrompts, func(p pkgmcp.PromptDescription) string { return p.Name }),
		MethodPromptsGet:              d.handlePromptsGet,
		MethodNotificationInitialized: d.handleInitialized,
	}
	return d, nil
}

func sortedList[T any](key string, fetch func() []T, by func(T) string) HandlerFunc {
	return objHandler(func(context.Context) (any, error) {
		items := fetch()
		slices.SortFunc(items, func(a, b T) int { return strings.Compare(by(a), by(b)) })
		return map[string]any{key: items}, nil
	})
}

func objHandler(fn func(context.Context) (any, error)) HandlerFunc {
	return func(ctx context.Context, raw json.RawMessage) (any, error) {
		if err := decodeParams(raw, new(map[string]any)); err != nil {
			return nil, err
		}
		return fn(ctx)
	}
}

func (d *Dispatcher) RegisterMethod(method string, fn HandlerFunc) error {
	if strings.TrimSpace(method) == "" || fn == nil {
		return errors.New("mcp: método e handler são obrigatórios")
	}
	d.mu.Lock()
	d.handlers[method] = fn
	d.mu.Unlock()
	return nil
}

// Dispatch executa a requisição validada e devolve a resposta JSON-RPC (nil para notificações).
func (d *Dispatcher) Dispatch(ctx context.Context, peer mcpws.Peer, req *jsonrpc.Request) (resp *jsonrpc.Response) {
	if req == nil || req.Validate() != nil {
		if req != nil && req.IsNotification() {
			return nil
		}
		var id *jsonrpc.ID
		if req != nil {
			id = req.ID
		}
		return jsonrpc.NewErrorResponse(id, jsonrpc.CodeInvalidRequest, "requisição json-rpc inválida", nil)
	}
	defer func() {
		if rec := recover(); rec != nil {
			d.log.ErrorContext(ctx, "mcp: panic no handler", "method", req.Method, "panic", fmt.Sprint(rec))
			if !req.IsNotification() {
				resp = jsonrpc.NewErrorResponse(req.ID, jsonrpc.CodeInternalError, "erro interno", nil)
			}
		}
	}()
	if peer != nil {
		ctx = context.WithValue(ctx, peerKey{}, peer)
	}
	if sc, ok := tracing.ExtractMCPParams(req.Params); ok {
		ctx = tracing.WithContext(ctx, sc)
	} else if _, has := tracing.FromContext(ctx); !has {
		ctx = tracing.WithContext(ctx, tracing.New())
	}
	if logger.TraceID(ctx) == "" {
		if rid := tracing.ExtractMCPRequestID(req.Params); rid != "" {
			ctx = logger.WithTraceID(ctx, rid)
		}
	}
	if !d.checkHandshake(peer, req) {
		if req.IsNotification() {
			return nil
		}
		return jsonrpc.NewErrorResponse(req.ID, jsonrpc.CodeInvalidRequest, "sessão MCP não inicializada", nil)
	}
	d.mu.RLock()
	handler, ok := d.handlers[req.Method]
	d.mu.RUnlock()
	if req.IsNotification() {
		if ok {
			_, _ = handler(ctx, req.Params)
		}
		return nil
	}
	if !ok {
		return jsonrpc.NewErrorResponse(req.ID, jsonrpc.CodeMethodNotFound, fmt.Sprintf("metodo '%s' nao encontrado", req.Method), nil)
	}
	result, err := handler(ctx, req.Params)
	if err == nil {
		return jsonrpc.NewSuccessResponse(req.ID, result)
	}
	if r, mapped := mapError(err); mapped {
		return jsonrpc.NewErrorResponse(req.ID, r.Code, r.Message, r.Data)
	}
	d.log.ErrorContext(ctx, "mcp: erro interno no despacho", "method", req.Method, "err", err)
	return jsonrpc.NewErrorResponse(req.ID, jsonrpc.CodeInternalError, err.Error(), nil)
}

// DispatchBytes analisa e despacha uma mensagem JSON-RPC bruta; devolve hasResp=false para notificações.
func (d *Dispatcher) DispatchBytes(ctx context.Context, peer mcpws.Peer, payload []byte) ([]byte, bool, error) {
	req, err := ParseMessage(payload)
	if err != nil {
		b, merr := json.Marshal(ErrorResponse(nil, err))
		return b, true, merr
	}
	if resp := d.Dispatch(ctx, peer, req); resp != nil {
		b, merr := json.Marshal(resp)
		return b, true, merr
	}
	return nil, false, nil
}

func (d *Dispatcher) handleToolsCall(ctx context.Context, raw json.RawMessage) (any, error) {
	var p struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments,omitempty"`
	}
	if err := decodeParams(raw, &p); err != nil || strings.TrimSpace(p.Name) == "" {
		return nil, cmp.Or(err, rpcErr(jsonrpc.CodeInvalidParams, "nome da tool é obrigatório"))
	}
	if args := bytes.TrimSpace(p.Arguments); len(args) > 0 && args[0] != '{' {
		return nil, rpcErr(jsonrpc.CodeInvalidParams, "arguments deve ser um objeto JSON")
	}
	tool, ok := d.registry.GetTool(p.Name)
	if !ok {
		return nil, rpcErr(pkgmcp.CodeToolNotFound, fmt.Sprintf("tool '%s' nao encontrada", p.Name))
	}
	if err := d.validator.Validate(tool, p.Arguments); err != nil {
		if errors.Is(err, gwerrors.ErrInvalidPayload) {
			return nil, rpcErr(jsonrpc.CodeInvalidParams, err.Error())
		}
		return nil, rpcErr(jsonrpc.CodeInternalError, "erro interno ao validar schema da tool")
	}
	res, err := tool.Execute(ctx, p.Arguments)
	if err != nil {
		if mapped, ok := mapError(err); ok {
			return nil, mapped
		}
		return nil, rpcErr(pkgmcp.CodeToolExecFailed, err.Error())
	}
	if res == nil {
		return map[string]any{"content": []any{}}, nil
	}
	if s, ok := res.(string); ok {
		return map[string]any{"content": []map[string]string{{"type": "text", "text": s}}}, nil
	}
	b, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	return map[string]any{"content": []map[string]string{{"type": "text", "text": string(b)}}, "structuredContent": res}, nil
}

func (d *Dispatcher) handleResourcesRead(ctx context.Context, raw json.RawMessage) (any, error) {
	var p struct {
		URI string `json:"uri"`
	}
	if err := decodeParams(raw, &p); err != nil || strings.TrimSpace(p.URI) == "" {
		return nil, cmp.Or(err, rpcErr(jsonrpc.CodeInvalidParams, "uri do recurso é obrigatória"))
	}
	res, ok := d.registry.GetResource(p.URI)
	if !ok {
		return nil, rpcErr(pkgmcp.CodeResourceNotFound, fmt.Sprintf("recurso '%s' nao encontrado", p.URI))
	}
	data, err := res.Read(ctx)
	if err != nil {
		return nil, err
	}
	k, v := "text", string(data)
	if !utf8.Valid(data) {
		k, v = "blob", base64.StdEncoding.EncodeToString(data)
	}
	return map[string]any{"contents": []map[string]any{{"uri": res.URI(), "mimeType": res.MimeType(), k: v}}}, nil
}

func (d *Dispatcher) handlePromptsGet(ctx context.Context, raw json.RawMessage) (any, error) {
	var p struct {
		Name      string            `json:"name"`
		Arguments map[string]string `json:"arguments,omitempty"`
	}
	if err := decodeParams(raw, &p); err != nil || strings.TrimSpace(p.Name) == "" {
		return nil, cmp.Or(err, rpcErr(jsonrpc.CodeInvalidParams, "nome do prompt é obrigatório"))
	}
	prompt, ok := d.registry.GetPrompt(p.Name)
	if !ok {
		return nil, rpcErr(jsonrpc.CodeInvalidParams, fmt.Sprintf("prompt '%s' nao encontrado", p.Name))
	}
	for _, arg := range prompt.Arguments() {
		if _, ok := p.Arguments[arg.Name]; arg.Required && !ok {
			return nil, rpcErr(jsonrpc.CodeInvalidParams, fmt.Sprintf("argumento obrigatório '%s' ausente", arg.Name))
		}
	}
	text, err := prompt.Format(ctx, p.Arguments)
	if err != nil {
		return nil, err
	}
	return map[string]any{"description": prompt.Description(), "messages": []map[string]any{{"role": "user", "content": map[string]string{"type": "text", "text": text}}}}, nil
}

func mapError(err error) (*jsonrpc.Error, bool) {
	if re := (*jsonrpc.Error)(nil); errors.As(err, &re) {
		return re, true
	}
	if me := (*pkgmcp.Error)(nil); errors.As(err, &me) {
		return &jsonrpc.Error{Code: me.Code, Message: me.Message, Data: me.Data}, true
	}
	if code := gwerrors.ToJSONRPCCode(err); code != jsonrpc.CodeInternalError {
		msg, data := err.Error(), any(nil)
		if ge := (*gwerrors.GatewayError)(nil); errors.As(err, &ge) {
			msg, data = ge.Message, ge.Details
		}
		return &jsonrpc.Error{Code: code, Message: msg, Data: data}, true
	}
	return nil, false
}
