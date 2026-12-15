// Package openaiapi expõe POST /v1/chat/completions no formato da API da OpenAI,
// para que qualquer SDK/cliente padrão consuma o gateway diretamente: o corpo é
// decodificado em domain.ChatCompletionRequest, executado no openrouter.Client
// recebido (em produção, o internal/workflow: cache -> RAG -> LLM) e devolvido
// como "chat.completion" ou, com stream: true, como SSE "chat.completion.chunk"
// terminado por "data: [DONE]". Erros usam o envelope da OpenAI
// {"error": {"message", "type", "param", "code"}}.
package openaiapi

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

const (
	Path           = "/v1/chat/completions"
	DefaultMaxBody = 2 << 20
	objectChunk    = "chat.completion.chunk"
	objectComplete = "chat.completion"
	sseDone        = "data: [DONE]\n\n"
)

var errTypes = map[int]string{401: "authentication_error", 403: "permission_error", 404: "not_found_error", 429: "rate_limit_error"}

type (
	// Options configura o handler; MaxBodyBytes 0 usa DefaultMaxBody.
	Options struct {
		MaxBodyBytes int64
		Logger       *slog.Logger
	}
	// Handler é seguro para uso concorrente.
	Handler struct {
		client openrouter.Client
		opts   Options
		log    *slog.Logger
	}
	// ErrorBody é o envelope de erro compatível com a OpenAI.
	ErrorBody struct {
		Error ErrorDetail `json:"error"`
	}
	ErrorDetail struct {
		Message string  `json:"message"`
		Type    string  `json:"type"`
		Param   *string `json:"param"`
		Code    string  `json:"code,omitempty"`
	}
	chunkJSON struct {
		ID      string        `json:"id"`
		Object  string        `json:"object"`
		Created int64         `json:"created"`
		Model   string        `json:"model"`
		Choices []chunkChoice `json:"choices"`
		Usage   *domain.Usage `json:"usage,omitempty"`
	}
	chunkChoice struct {
		Index        int        `json:"index"`
		Delta        chunkDelta `json:"delta"`
		FinishReason *string    `json:"finish_reason"`
	}
	chunkDelta struct {
		Role      domain.Role            `json:"role,omitempty"`
		Content   *string                `json:"content,omitempty"`
		ToolCalls []domain.ToolCallDelta `json:"tool_calls,omitempty"`
	}
	// Registrar é satisfeito por *server.Server.
	Registrar interface {
		Handle(method, pattern string, h http.Handler)
	}
)

// New cria o handler sobre client (tipicamente *workflow.Workflow).
func New(client openrouter.Client, opts Options) (*Handler, error) {
	if client == nil || opts.MaxBodyBytes < 0 {
		return nil, errors.New("openaiapi: client obrigatório e MaxBodyBytes não negativo")
	}
	opts.MaxBodyBytes = cmp.Or(opts.MaxBodyBytes, DefaultMaxBody)
	return &Handler{client: client, opts: opts, log: cmp.Or(opts.Logger, slog.Default())}, nil
}

// Register monta POST Path em r, envolvendo h com os middlewares dados (ex.: workflow.HTTPMiddleware()).
func Register(r Registrar, h http.Handler, mws ...func(http.Handler) http.Handler) {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	r.Handle(http.MethodPost, Path, h)
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	req, err := h.decode(w, r)
	if err != nil {
		WriteError(w, err)
		return
	}
	if req.Stream {
		h.stream(w, r, req)
		return
	}
	resp, err := h.client.CreateChatCompletion(r.Context(), req)
	if err != nil {
		h.log.WarnContext(r.Context(), "openaiapi: chat completion falhou", "status", gwerrors.ToHTTPStatus(err), "err", err)
		WriteError(w, err)
		return
	}
	resp.Object, resp.Created, resp.Model = objectComplete, cmp.Or(resp.Created, time.Now().Unix()), cmp.Or(resp.Model, req.Model)
	resp.ID = cmp.Or(resp.ID, fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano()))
	for i := range resp.Choices {
		if resp.Choices[i].FinishReason == "" {
			resp.Choices[i].FinishReason = "stop"
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) decode(w http.ResponseWriter, r *http.Request) (*domain.ChatCompletionRequest, error) {
	if ct := r.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(strings.ToLower(ct), "application/json") {
		return nil, invalid("Content-Type deve ser application/json", "", http.StatusUnsupportedMediaType)
	}
	var req domain.ChatCompletionRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, h.opts.MaxBodyBytes)).Decode(&req); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, invalid("corpo excede o limite permitido", "", http.StatusRequestEntityTooLarge)
		}
		return nil, invalid("JSON inválido: "+err.Error(), "", http.StatusBadRequest)
	}
	switch {
	case strings.TrimSpace(req.Model) == "":
		return nil, invalid("o campo model é obrigatório", "model", http.StatusBadRequest)
	case len(req.Messages) == 0:
		return nil, invalid("messages deve conter ao menos uma mensagem", "messages", http.StatusBadRequest)
	case req.Temperature < 0 || req.Temperature > 2 || req.MaxTokens < 0:
		return nil, invalid("temperature deve estar em [0,2] e max_tokens não pode ser negativo", "temperature", http.StatusBadRequest)
	}
	for i, m := range req.Messages {
		switch m.Role {
		case domain.RoleSystem, domain.RoleUser, domain.RoleAssistant, domain.RoleTool:
		default:
			return nil, invalid(fmt.Sprintf("role inválido em messages[%d]", i), fmt.Sprintf("messages[%d].role", i), http.StatusBadRequest)
		}
	}
	return &req, nil
}

func (h *Handler) stream(w http.ResponseWriter, r *http.Request, req *domain.ChatCompletionRequest) {
	ctx := r.Context()
	ch, errs, err := h.client.StreamChatCompletion(ctx, req)
	if err != nil {
		h.log.WarnContext(ctx, "openaiapi: stream não iniciou", "status", gwerrors.ToHTTPStatus(err), "err", err)
		WriteError(w, err)
		return
	}
	hd := w.Header()
	hd.Set("Content-Type", "text/event-stream")
	hd.Set("Cache-Control", "no-cache")
	hd.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	id, created, first := fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano()), time.Now().Unix(), true
	send := func(v any) bool {
		b, merr := json.Marshal(v)
		if merr != nil {
			return false
		}
		if _, werr := fmt.Fprintf(w, "data: %s\n\n", b); werr != nil {
			return false
		}
		_ = rc.Flush()
		return true
	}
	for c := range ch {
		if c.Usage != nil && c.DeltaContent == "" && len(c.ToolCalls) == 0 && c.FinishReason == "" {
			if !send(chunkJSON{ID: id, Object: objectChunk, Created: created, Model: cmp.Or(c.Model, req.Model),
				Choices: []chunkChoice{}, Usage: c.Usage}) {
				return
			}
			continue
		}
		delta := chunkDelta{ToolCalls: c.ToolCalls}
		if first {
			delta.Role = domain.RoleAssistant
		}
		if c.DeltaContent != "" || first {
			delta.Content = &c.DeltaContent
		}
		first = false
		var fin *string
		if c.FinishReason != "" {
			fin = &c.FinishReason
		}
		if !send(chunkJSON{ID: id, Object: objectChunk, Created: created, Model: cmp.Or(c.Model, req.Model),
			Choices: []chunkChoice{{Delta: delta, FinishReason: fin}}, Usage: c.Usage}) {
			return // cliente desconectou; o ctx cancelado encerra o upstream
		}
	}
	if errs != nil {
		if serr, ok := <-errs; ok && serr != nil {
			h.log.WarnContext(ctx, "openaiapi: stream interrompido", "err", serr)
			send(toErrorBody(serr))
			return
		}
	}
	_, _ = io.WriteString(w, sseDone)
	_ = rc.Flush()
}

// WriteError escreve err no envelope da OpenAI com o status HTTP do gateway.
func WriteError(w http.ResponseWriter, err error) {
	writeJSON(w, gwerrors.ToHTTPStatus(err), toErrorBody(err))
}

func toErrorBody(err error) ErrorBody {
	status := gwerrors.ToHTTPStatus(err)
	d := ErrorDetail{Message: "erro interno no gateway", Type: typeForStatus(status)}
	var ge *gwerrors.GatewayError
	if errors.As(err, &ge) {
		d.Code = strings.ToLower(ge.Code)
		if p, ok := ge.Details["param"].(string); ok && p != "" {
			d.Param = &p
		}
		d.Message = cmp.Or(ge.Message, d.Message)
	} else if status < http.StatusInternalServerError {
		d.Message = err.Error()
	}
	return ErrorBody{Error: d}
}

func typeForStatus(status int) string {
	if t, ok := errTypes[status]; ok {
		return t
	} else if status >= http.StatusInternalServerError {
		return "api_error"
	}
	return "invalid_request_error"
}

func invalid(msg, param string, status int) error {
	e := gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_REQUEST", msg, status, -32602)
	if param != "" {
		e.Details["param"] = param
	}
	return e
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
