// Package sanitizer implementa detecção e mascaramento (ou bloqueio) de PII
// e credenciais (CPFs, emails, API keys, Bearer tokens, JWTs e chaves privadas)
// em prompts antes do envio ao upstream LLM.
package sanitizer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

type (
	Kind string
	Mode uint8
	Rule struct {
		Name, Mask      string
		Kind            Kind
		Pattern         *regexp.Regexp
		Validate        func(string) bool
		boundary        func(string, int, int) bool
		Group, priority int
	}
	Options struct {
		Mode                                                       Mode
		DisableCPF, DisableEmail, DisableToken, RequireCPFChecksum bool
		Masks                                                      map[Kind]string
		CustomRules                                                []Rule
		Logger                                                     *slog.Logger
	}
	Result struct {
		Text     string
		Redacted bool
		Total    int
		Counts   map[Kind]int
	}
	Stats     struct{ Scanned, Redacted, Rejected, CPFMatches, EmailMatches, TokenMatches, Other uint64 }
	Sanitizer struct {
		mode   Mode
		masks  map[Kind]string
		rules  []Rule
		log    *slog.Logger
		counts struct{ scanned, redacted, rejected, cpf, email, token, other atomic.Uint64 }
	}
	Client struct {
		next openrouter.Client
		san  *Sanitizer
	}
	span struct {
		start, end, priority int
		kind                 Kind
		mask                 string
	}
	piiWrapErr struct{}
)

const (
	KindCPF, KindEmail, KindToken Kind = "cpf", "email", "token"
	ModeMask, ModeReject          Mode = 0, 1
	DefaultCPFMask                     = "[REDACTED:CPF]"
	DefaultEmailMask                   = "[REDACTED:EMAIL]"
	DefaultTokenMask                   = "[REDACTED:" + "TOKEN]"
)

// ErrPIIDetected é retornado (embrulhado com gwerrors.ErrInvalidPayload) quando ModeReject bloqueia o prompt.
var (
	ErrPIIDetected                   = errors.New("sanitizer: dados sensíveis detectados no prompt")
	_              openrouter.Client = (*Client)(nil)
)

func (piiWrapErr) Error() string   { return "pii detectado no prompt" }
func (piiWrapErr) Unwrap() []error { return []error{gwerrors.ErrInvalidPayload, ErrPIIDetected} }

var (
	reFormattedCPF = regexp.MustCompile(`\d{3}\.\d{3}\.\d{3}-\d{2}`)
	reDigitsRun    = regexp.MustCompile(`\d+`)
	reEmail        = regexp.MustCompile(`(?i)\b[a-z0-9](?:[a-z0-9._%+\-]{0,62}[a-z0-9])?@(?:[a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}\b`)
	reProviderKey  = regexp.MustCompile(`\b(?:sk-(?:or-[A-Za-z0-9_-]{3,}|proj-[A-Za-z0-9_-]{6,}|ant-[A-Za-z0-9_-]{6,}|(?:live|test)_[A-Za-z0-9]{10,}|[A-Za-z0-9_-]{8,})|[pr]k_(?:live|test)_[A-Za-z0-9]{10,}|gh[pousr]_[A-Za-z0-9_]{16,}|github_pat_[A-Za-z0-9_]{20,}|(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{30,}|hf_[A-Za-z0-9]{16,}|gsk_[A-Za-z0-9]{16,}|xox[baprs]-[0-9A-Za-z-]{10,}|eyJ[A-Za-z0-9_-]{4,}\.eyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,})\b`)
	rePEMBlock     = regexp.MustCompile(`-----BEGIN (?:[A-Z0-9 ]+ )?` + `PRIVATE KEY-----(?:[\s\S]*?-----END (?:[A-Z0-9 ]+ )?` + `PRIVATE KEY-----|[^\r\n]*)`)
	reAuthHeader   = regexp.MustCompile(`(?i)\bauthorization["']?\s*[:=]\s*["']?(?:bearer|basic|token)\s+([A-Za-z0-9._~+/=-]{2,}[A-Za-z0-9_~+/=-])`)
	reBearer       = regexp.MustCompile(`(?i)\bbearer\s+([A-Za-z0-9._~+/=-]{7,}[A-Za-z0-9_~+/=-])`)
	reAssignSecret = regexp.MustCompile(`(?i)\b(?:api[_-]?key|access[_-]?token|refresh[_-]?token|auth[_-]?token|bearer[_-]?token|secret[_-]?key|client[_-]?secret|jwt[_-]?token|password|passwd|private[_-]?key)["']?\s*[:=]\s*["']?([A-Za-z0-9._~+/=-]{5,}[A-Za-z0-9_~+/=-])["']?`)

	placeholderWords = map[string]bool{"redacted": true, "masked": true, "undefined": true, "example": true, "changeme": true, "placeholder": true, "string": true, "secret": true, "required": true, "optional": true, "invalid": true, "missing": true, "expired": true, "enabled": true, "disabled": true, "boolean": true, "null": true, "none": true}
)

// New valida as opções e cria um Sanitizer pronto para uso concorrente.
func New(opts Options) (*Sanitizer, error) {
	if opts.Mode > ModeReject {
		return nil, fmt.Errorf("sanitizer: modo inválido (%d)", opts.Mode)
	}
	masks := map[Kind]string{KindCPF: DefaultCPFMask, KindEmail: DefaultEmailMask, KindToken: DefaultTokenMask}
	for k, v := range opts.Masks {
		if strings.TrimSpace(string(k)) == "" || strings.TrimSpace(v) == "" {
			return nil, fmt.Errorf("sanitizer: máscara inválida para tipo %q", k)
		}
		masks[k] = v
	}
	var rules []Rule
	if !opts.DisableToken {
		rules = append(rules,
			Rule{Kind: KindToken, Pattern: rePEMBlock, priority: 30},
			Rule{Kind: KindToken, Pattern: reProviderKey, priority: 30},
			Rule{Kind: KindToken, Pattern: reAuthHeader, Group: 1, Validate: notPlaceholder, priority: 28},
			Rule{Kind: KindToken, Pattern: reBearer, Group: 1, Validate: looksLikeToken, priority: 26},
			Rule{Kind: KindToken, Pattern: reAssignSecret, Group: 1, Validate: notPlaceholder, priority: 24},
		)
	}
	if !opts.DisableEmail {
		rules = append(rules, Rule{Kind: KindEmail, Pattern: reEmail, boundary: func(s string, start, _ int) bool { return start == 0 || (s[start-1] != '@' && s[start-1] != '_') }, priority: 20})
	}
	if !opts.DisableCPF {
		rules = append(rules,
			Rule{Kind: KindCPF, Pattern: reFormattedCPF, boundary: formattedCPFBoundary, priority: 15, Validate: func(m string) bool { return !opts.RequireCPFChecksum || validCPF(m) }},
			Rule{Kind: KindCPF, Pattern: reDigitsRun, boundary: func(s string, start, end int) bool {
				return (start == 0 || !isIdentOrDot(s[start-1])) && (end == len(s) || !isIdentOrDot(s[end]))
			}, priority: 10, Validate: func(m string) bool { return len(m) == 11 && validCPF(m) }},
		)
	}
	for i, r := range opts.CustomRules {
		if r.Pattern == nil || strings.TrimSpace(string(r.Kind)) == "" || r.Group < 0 || r.Group > r.Pattern.NumSubexp() {
			return nil, fmt.Errorf("sanitizer: regra customizada inválida no índice %d", i)
		}
		r.Name, r.Mask, r.boundary, r.priority = cmp.Or(strings.TrimSpace(r.Name), fmt.Sprintf("custom-%d", i)), cmp.Or(r.Mask, masks[r.Kind], fmt.Sprintf("[REDACTED:%s]", strings.ToUpper(string(r.Kind)))), nil, 35
		rules = append(rules, r)
	}
	return &Sanitizer{mode: opts.Mode, masks: masks, rules: rules, log: cmp.Or(opts.Logger, slog.Default())}, nil
}

// Sanitize mascara dados sensíveis em text preservando o restante do conteúdo.
func (s *Sanitizer) Sanitize(text string) Result {
	s.counts.scanned.Add(1)
	if text == "" || len(s.rules) == 0 {
		return Result{Text: text}
	}
	var candidates []span
	for _, r := range s.rules {
		for _, idx := range r.Pattern.FindAllStringSubmatchIndex(text, -1) {
			if gs, ge := idx[2*r.Group], idx[2*r.Group+1]; gs >= 0 && ge > gs && (r.boundary == nil || r.boundary(text, idx[0], idx[1])) && (r.Validate == nil || r.Validate(text[gs:ge])) {
				candidates = append(candidates, span{gs, ge, r.priority, r.Kind, cmp.Or(r.Mask, s.masks[r.Kind], "[REDACTED]")})
			}
		}
	}
	if len(candidates) == 0 {
		return Result{Text: text}
	}
	slices.SortStableFunc(candidates, func(a, b span) int {
		return cmp.Or(cmp.Compare(a.start, b.start), cmp.Compare(b.end-b.start, a.end-a.start), cmp.Compare(b.priority, a.priority))
	})
	var b strings.Builder
	b.Grow(len(text))
	counts, cursor, total := make(map[Kind]int, 3), 0, 0
	for _, sp := range candidates {
		if sp.start >= cursor {
			b.WriteString(text[cursor:sp.start])
			b.WriteString(sp.mask)
			cursor, counts[sp.kind], total = sp.end, counts[sp.kind]+1, total+1
		}
	}
	b.WriteString(text[cursor:])
	s.counts.redacted.Add(1)
	s.counts.cpf.Add(uint64(max(counts[KindCPF], 0)))
	s.counts.email.Add(uint64(max(counts[KindEmail], 0)))
	s.counts.token.Add(uint64(max(counts[KindToken], 0)))
	s.counts.other.Add(uint64(max(total-counts[KindCPF]-counts[KindEmail]-counts[KindToken], 0)))
	return Result{Text: b.String(), Redacted: true, Total: total, Counts: counts}
}

// Filter aplica Sanitize e, em ModeReject, retorna ErrPIIDetected se houver detecção.
func (s *Sanitizer) Filter(text string) (Result, error) {
	res := s.Sanitize(text)
	if res.Redacted && s.mode == ModeReject {
		return Result{Redacted: true, Total: res.Total, Counts: maps.Clone(res.Counts)}, s.reject(res.Counts)
	}
	return res, nil
}

// SanitizeRequest clona defensivamente req e sanitiza mensagens e argumentos de tool_calls.
func (s *Sanitizer) SanitizeRequest(req *domain.ChatCompletionRequest) (*domain.ChatCompletionRequest, Result, error) {
	if req == nil {
		return nil, Result{}, gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", "requisição nula no sanitizer", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	}
	cp := *req
	cp.Messages, cp.Tools = slices.Clone(req.Messages), slices.Clone(req.Tools)
	var rep Result
	for i := range cp.Messages {
		m := &cp.Messages[i]
		if txt, ok := s.redactText(m.Content, &rep); ok {
			m.Content = txt
		}
		for j, tc := range m.ToolCalls {
			if txt, ok := s.redactText(tc.Function.Arguments, &rep); ok {
				if &m.ToolCalls[0] == &req.Messages[i].ToolCalls[0] {
					m.ToolCalls = slices.Clone(m.ToolCalls)
				}
				m.ToolCalls[j].Function.Arguments = txt
			}
		}
	}
	if rep.Redacted && s.mode == ModeReject {
		return nil, rep, s.reject(rep.Counts)
	}
	return &cp, rep, nil
}

// PreInterceptor integra o sanitizer ao estágio pre-process de internal/pipeline.
func (s *Sanitizer) PreInterceptor() pipeline.PreInterceptor {
	return func(ctx context.Context, cc *pipeline.CallContext) error {
		ctx = cmp.Or(ctx, context.Background())
		if err := ctx.Err(); err != nil {
			return err
		}
		if cc == nil || cc.Request == nil {
			return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", "call context ou request nulo no sanitizer", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
		}
		sanReq, rep, err := s.SanitizeRequest(cc.Request)
		for i, origCtx := 0, cc.RetrievedContext; err == nil && i < len(origCtx); i++ {
			if txt, ok := s.redactText(origCtx[i], &rep); ok {
				if s.mode == ModeReject {
					err = s.reject(rep.Counts)
				} else {
					if &cc.RetrievedContext[0] == &origCtx[0] {
						cc.RetrievedContext = slices.Clone(origCtx)
					}
					cc.RetrievedContext[i] = txt
				}
			}
		}
		if err != nil {
			s.log.WarnContext(ctx, "sanitizer: requisição bloqueada por conter dados sensíveis", "counts", rep.Counts)
			return err
		}
		cc.Request = sanReq
		if rep.Redacted {
			if cc.Metadata == nil {
				cc.Metadata = make(map[string]any, 2)
			}
			cc.SetMeta("pii_redacted", true)
			cc.SetMeta("pii_counts", maps.Clone(rep.Counts))
			s.log.DebugContext(ctx, "sanitizer: dados sensíveis mascarados antes do upstream", "total", rep.Total, "counts", rep.Counts)
		}
		return nil
	}
}

// WrapClient envolve um openrouter.Client sanitizando prompts antes do upstream.
func WrapClient(next openrouter.Client, s *Sanitizer) (*Client, error) {
	if next == nil || s == nil {
		return nil, errors.New("sanitizer: client e sanitizer são obrigatórios")
	}
	return &Client{next: next, san: s}, nil
}

func (c *Client) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	sanReq, _, err := c.san.SanitizeRequest(req)
	if err != nil {
		return nil, err
	}
	return c.next.CreateChatCompletion(ctx, sanReq)
}
func (c *Client) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	sanReq, _, err := c.san.SanitizeRequest(req)
	if err != nil {
		return nil, nil, err
	}
	return c.next.StreamChatCompletion(ctx, sanReq)
}
func (s *Sanitizer) Stats() Stats {
	return Stats{s.counts.scanned.Load(), s.counts.redacted.Load(), s.counts.rejected.Load(), s.counts.cpf.Load(), s.counts.email.Load(), s.counts.token.Load(), s.counts.other.Load()}
}
func (s *Sanitizer) redactText(in string, rep *Result) (string, bool) {
	if in == "" {
		return in, false
	}
	res := s.Sanitize(in)
	if !res.Redacted {
		return in, false
	}
	rep.Redacted, rep.Total = true, rep.Total+res.Total
	if rep.Counts == nil {
		rep.Counts = make(map[Kind]int, len(res.Counts))
	}
	for k, v := range res.Counts {
		rep.Counts[k] += v
	}
	return res.Text, true
}
func (s *Sanitizer) reject(counts map[Kind]int) error {
	s.counts.rejected.Add(1)
	err := gwerrors.Wrap(piiWrapErr{}, "PII_DETECTED", "dados sensíveis (PII) detectados no prompt", http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	if len(counts) > 0 {
		err.Details = map[string]any{"counts": counts}
	}
	return err
}
func formattedCPFBoundary(s string, start, end int) bool {
	return (start == 0 || !isDigit(s[start-1]) && (s[start-1] != '.' || start < 2 || !isDigit(s[start-2]))) &&
		(end == len(s) || !isDigit(s[end]) && (s[end] != '.' && s[end] != '-' || end+1 >= len(s) || !isDigit(s[end+1])))
}
func isDigit(b byte) bool { return b >= '0' && b <= '9' }
func isIdentOrDot(b byte) bool {
	return isDigit(b) || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b == '.'
}
func notPlaceholder(s string) bool { return !placeholderWords[strings.ToLower(s)] }
func looksLikeToken(s string) bool {
	return notPlaceholder(s) && (strings.ContainsAny(s, "0123456789-_./+=") || (len(s) >= 20 && strings.ToLower(s) != s && strings.ToUpper(s) != s))
}
func validCPF(raw string) bool {
	var d [11]int
	n, eq := 0, true
	for _, c := range []byte(raw) {
		if isDigit(c) {
			if n == 11 {
				return false
			}
			d[n], eq, n = int(c-'0'), eq && (n == 0 || int(c-'0') == d[0]), n+1
		}
	}
	var s1, s2 int
	for i := range 9 {
		s1, s2 = s1+d[i]*(10-i), s2+d[i]*(11-i)
	}
	d9 := ((s1 * 10) % 11) % 10
	return n == 11 && !eq && d9 == d[9] && (((s2+d9*2)*10)%11)%10 == d[10]
}
