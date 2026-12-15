// Package session mantém o histórico de sessões de chat em memória e aplica os
// limites de janela de contexto antes da chamada ao LLM: cada sessão guarda as
// mensagens não-system já trocadas, expira por TTL de inatividade e é despejada
// por LRU ao atingir MaxSessions. Fit corta as
// mensagens mais antigas (preservando as system e a última mensagem) até caber
// em MaxMessages/MaxTokens, sem deixar mensagens "tool" órfãs no início.
// PreInterceptor/PostInterceptor integram o gerenciador ao internal/pipeline.
package session

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
)

const (
	DefaultMaxMessages = 50
	DefaultMaxTokens   = 8000
	DefaultMaxSessions = 10000
	DefaultTTL         = 30 * time.Minute
	// MetaKey é a chave do identificador em CallContext.Metadata (alternativa a WithID no contexto).
	MetaKey         = "session_id"
	maxIDLen        = 128
	perMessageRunes = 16 // overhead estimado de papel/estrutura por mensagem (mesmo critério do router)
	pendingKey      = "session_pending"
)

// ErrInvalidID indica um identificador de sessão vazio, longo demais ou com caracteres inválidos.
var ErrInvalidID = errors.New("session: identificador de sessão inválido")

type (
	// Options configura o Manager; zero assume os padrões Default*.
	Options struct {
		MaxMessages, MaxTokens, MaxSessions int
		TTL                                 time.Duration
		Now                                 func() time.Time
	}
	// Manager é seguro para uso concorrente.
	Manager struct {
		opts     Options
		mu       sync.Mutex
		sessions map[string]*entry
	}
	entry struct {
		msgs    []domain.ChatMessage
		touched time.Time
	}
	ctxKey struct{}
)

// New valida opts e cria o Manager.
func New(opts Options) (*Manager, error) {
	if opts.MaxMessages < 0 || opts.MaxTokens < 0 || opts.MaxSessions < 0 || opts.TTL < 0 {
		return nil, errors.New("session: limites não podem ser negativos")
	}
	opts.MaxMessages = cmp.Or(opts.MaxMessages, DefaultMaxMessages)
	opts.MaxTokens = cmp.Or(opts.MaxTokens, DefaultMaxTokens)
	opts.MaxSessions = cmp.Or(opts.MaxSessions, DefaultMaxSessions)
	opts.TTL = cmp.Or(opts.TTL, DefaultTTL)
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Manager{opts: opts, sessions: make(map[string]*entry)}, nil
}

// ValidID reporta se id é aceitável (1..128 runes imprimíveis, sem espaços).
func ValidID(id string) bool {
	if id == "" || utf8.RuneCountInString(id) > maxIDLen || !utf8.ValidString(id) {
		return false
	}
	return !strings.ContainsFunc(id, func(r rune) bool { return !unicode.IsPrint(r) || unicode.IsSpace(r) })
}

// History devolve uma cópia do histórico da sessão (nil se inexistente ou expirada).
func (m *Manager) History(id string) []domain.ChatMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.live(id)
	if e == nil {
		return nil
	}
	return append([]domain.ChatMessage(nil), e.msgs...)
}

// Append acrescenta msgs (as system são ignoradas) e reaplica a janela da sessão.
func (m *Manager) Append(id string, msgs ...domain.ChatMessage) error {
	if !ValidID(id) {
		return ErrInvalidID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.live(id)
	if e == nil {
		m.evict()
		e = &entry{}
		m.sessions[id] = e
	}
	for _, msg := range msgs {
		if msg.Role != domain.RoleSystem {
			e.msgs = append(e.msgs, msg)
		}
	}
	e.msgs, _ = Fit(e.msgs, m.opts.MaxTokens, m.opts.MaxMessages)
	e.touched = m.opts.Now()
	return nil
}

// live devolve a sessão ativa, apagando-a se expirou. Exige m.mu.
func (m *Manager) live(id string) *entry {
	e, ok := m.sessions[id]
	if !ok {
		return nil
	}
	if m.opts.Now().Sub(e.touched) >= m.opts.TTL {
		delete(m.sessions, id)
		return nil
	}
	return e
}

// evict despeja a sessão menos recente quando MaxSessions foi atingido. Exige m.mu.
func (m *Manager) evict() {
	if len(m.sessions) < m.opts.MaxSessions {
		return
	}
	var oldest string
	var at time.Time
	for id, e := range m.sessions {
		if oldest == "" || e.touched.Before(at) {
			oldest, at = id, e.touched
		}
	}
	delete(m.sessions, oldest)
}

// EstimateTokens estima os tokens de msgs (~3,5 runes por token, mais overhead por mensagem e tool calls).
func EstimateTokens(msgs []domain.ChatMessage) int {
	runes := 0
	for _, msg := range msgs {
		runes += msgRunes(msg)
	}
	return runesToTokens(runes)
}

func msgRunes(msg domain.ChatMessage) int {
	n := utf8.RuneCountInString(msg.Content) + perMessageRunes
	for _, tc := range msg.ToolCalls {
		n += utf8.RuneCountInString(tc.Function.Name) + utf8.RuneCountInString(tc.Function.Arguments)
	}
	return n
}

func runesToTokens(runes int) int { return (runes*10 + 34) / 35 }

// Fit devolve msgs dentro de maxTokens/maxMessages (0 = sem limite) e quantas mensagens foram cortadas.
// As mensagens system e a última mensagem são sempre preservadas; as não-system mais antigas saem
// primeiro, e mensagens "tool" que ficariam sem o assistant correspondente saem junto.
func Fit(msgs []domain.ChatMessage, maxTokens, maxMessages int) ([]domain.ChatMessage, int) {
	var sys, rest []domain.ChatMessage
	runes := 0
	for _, msg := range msgs {
		runes += msgRunes(msg)
		if msg.Role == domain.RoleSystem {
			sys = append(sys, msg)
		} else {
			rest = append(rest, msg)
		}
	}
	start := 0
	for start < len(rest)-1 && ((maxMessages > 0 && len(sys)+len(rest)-start > maxMessages) ||
		(maxTokens > 0 && runesToTokens(runes) > maxTokens)) {
		runes -= msgRunes(rest[start])
		start++
	}
	for start < len(rest)-1 && rest[start].Role == domain.RoleTool {
		start++
	}
	if start == 0 {
		return msgs, 0
	}
	return append(sys, rest[start:]...), start
}

// WithID anexa o identificador de sessão a ctx.
func WithID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// IDFrom lê o identificador de sessão de ctx ("" se ausente).
func IDFrom(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

func sessionID(ctx context.Context, cc *pipeline.CallContext) string {
	if id, ok := cc.Metadata[MetaKey].(string); ok && id != "" {
		return id
	}
	return IDFrom(ctx)
}

// PreInterceptor prefixa o histórico da sessão às mensagens da requisição e aplica a janela;
// sem sessão é no-op. Erra com 400 CONTEXT_WINDOW_EXCEEDED se nem system + última mensagem cabem.
func (m *Manager) PreInterceptor() pipeline.PreInterceptor {
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		if cc == nil || cc.Request == nil {
			return nil
		}
		id := sessionID(ctx, cc)
		if id == "" {
			return nil
		}
		if !ValidID(id) {
			return gwerrors.Wrap(ErrInvalidID, "INVALID_PAYLOAD", "identificador de sessão inválido", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
		}
		var sys, incoming []domain.ChatMessage
		for _, msg := range cc.Request.Messages {
			if msg.Role == domain.RoleSystem {
				sys = append(sys, msg)
			} else {
				incoming = append(incoming, msg)
			}
		}
		merged := append(append(sys, m.History(id)...), incoming...)
		fitted, dropped := Fit(merged, m.opts.MaxTokens, m.opts.MaxMessages)
		if EstimateTokens(fitted) > m.opts.MaxTokens {
			return gwerrors.New("CONTEXT_WINDOW_EXCEEDED", "mensagens excedem a janela de contexto da sessão", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
		}
		req := *cc.Request
		req.Messages = fitted
		cc.Request = &req
		if cc.Metadata == nil {
			cc.Metadata = make(map[string]any, 4)
		}
		cc.SetMeta(MetaKey, id)
		cc.SetMeta(pendingKey, incoming)
		cc.SetMeta("session_dropped", dropped)
		return nil
	}
}

// PostInterceptor grava na sessão as mensagens novas da requisição e a resposta do assistant.
// Falhas do LLM não chegam aqui, então o histórico só avança em trocas concluídas.
func (m *Manager) PostInterceptor() pipeline.PostInterceptor {
	return func(_ context.Context, cc *pipeline.CallContext) error {
		if cc == nil || cc.Metadata == nil {
			return nil
		}
		id, _ := cc.Metadata[MetaKey].(string)
		pending, ok := cc.Metadata[pendingKey].([]domain.ChatMessage)
		if id == "" || !ok {
			return nil
		}
		if cc.Response != nil && len(cc.Response.Choices) > 0 && cc.Response.Choices[0].Message != nil {
			reply := *cc.Response.Choices[0].Message
			reply.Role = cmp.Or(reply.Role, domain.RoleAssistant)
			pending = append(pending, reply)
		}
		delete(cc.Metadata, pendingKey)
		return m.Append(id, pending...)
	}
}
