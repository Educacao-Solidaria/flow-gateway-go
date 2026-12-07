// Package mcpprompts implementa o catálogo dinâmico de templates de prompts MCP
// (pkg/mcp.Prompt) com validação de argumentos, regex/enum e limite de contexto.
package mcpprompts

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"text/template"
	"unicode/utf8"

	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

const (
	// DefaultMaxArgLen limita o tamanho em bytes de cada argumento de prompt.
	DefaultMaxArgLen = 32 << 10
	// DefaultMaxOutputBytes limita o tamanho total do prompt renderizado para proteger a janela de contexto.
	DefaultMaxOutputBytes = 64 << 10
)

// ArgumentSpec define as regras de validação e metadados de um argumento de template.
type ArgumentSpec struct {
	Name        string
	Description string
	Required    bool
	Default     string
	MaxLength   int
	Allowed     []string
	Pattern     string
}

// TemplateSpec define um template de prompt dinâmico parametrizável.
type TemplateSpec struct {
	Name            string
	Description     string
	Body            string
	Arguments       []ArgumentSpec
	MaxContextBytes int
}

type compiledArg struct {
	spec ArgumentSpec
	re   *regexp.Regexp
}

// DynamicPrompt implementa pkgmcp.Prompt com validação estrita de argumentos e tamanho de contexto.
type DynamicPrompt struct {
	name            string
	description     string
	tmpl            *template.Template
	args            []compiledArg
	argIndex        map[string]int
	maxContextBytes int
}

var _ pkgmcp.Prompt = (*DynamicPrompt)(nil)

// NewPrompt compila e valida TemplateSpec antes do registro.
func NewPrompt(spec TemplateSpec) (*DynamicPrompt, error) {
	if strings.TrimSpace(spec.Name) == "" {
		return nil, errors.New("mcpprompts: nome do template é obrigatório")
	}
	if strings.TrimSpace(spec.Body) == "" {
		return nil, fmt.Errorf("mcpprompts: corpo do template %q não pode ser vazio", spec.Name)
	}
	tmpl, err := template.New(spec.Name).Option("missingkey=error").Parse(spec.Body)
	if err != nil {
		return nil, fmt.Errorf("mcpprompts: template %q inválido: %w", spec.Name, err)
	}
	maxCtx := spec.MaxContextBytes
	if maxCtx < 0 {
		return nil, fmt.Errorf("mcpprompts: max_context_bytes inválido (%d)", maxCtx)
	}
	if maxCtx == 0 {
		maxCtx = DefaultMaxOutputBytes
	}
	compiled := make([]compiledArg, len(spec.Arguments))
	idx := make(map[string]int, len(spec.Arguments))
	for i, a := range spec.Arguments {
		if strings.TrimSpace(a.Name) == "" {
			return nil, fmt.Errorf("mcpprompts: argumento sem nome em %q", spec.Name)
		}
		if _, dup := idx[a.Name]; dup {
			return nil, fmt.Errorf("mcpprompts: argumento duplicado %q em %q", a.Name, spec.Name)
		}
		if a.MaxLength < 0 {
			return nil, fmt.Errorf("mcpprompts: max_length negativo em %q.%s", spec.Name, a.Name)
		}
		if a.MaxLength == 0 {
			a.MaxLength = DefaultMaxArgLen
		}
		a.Allowed = slices.Clone(a.Allowed)
		var re *regexp.Regexp
		if a.Pattern != "" {
			re, err = regexp.Compile(a.Pattern)
			if err != nil {
				return nil, fmt.Errorf("mcpprompts: regex inválida em %q.%s: %w", spec.Name, a.Name, err)
			}
		}
		ca := compiledArg{spec: a, re: re}
		if a.Default != "" {
			if err := validateArgValue(ca, a.Default); err != nil {
				return nil, fmt.Errorf("mcpprompts: default inválido em %q.%s: %w", spec.Name, a.Name, err)
			}
		}
		compiled[i] = ca
		idx[a.Name] = i
	}
	return &DynamicPrompt{
		name: spec.Name, description: spec.Description, tmpl: tmpl, args: compiled, argIndex: idx, maxContextBytes: maxCtx,
	}, nil
}

func (p *DynamicPrompt) Name() string        { return p.name }
func (p *DynamicPrompt) Description() string { return p.description }

func (p *DynamicPrompt) Arguments() []pkgmcp.PromptArgument {
	out := make([]pkgmcp.PromptArgument, len(p.args))
	for i, a := range p.args {
		out[i] = pkgmcp.PromptArgument{
			Name:        a.spec.Name,
			Description: a.spec.Description,
			Required:    a.spec.Required,
		}
	}
	return out
}

// Format valida argumentos e contexto e renderiza o template dinamicamente.
func (p *DynamicPrompt) Format(ctx context.Context, args map[string]string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	for k := range args {
		if _, ok := p.argIndex[k]; !ok {
			return "", invalidPromptErr(fmt.Sprintf("argumento desconhecido %q para o prompt %q", k, p.name))
		}
	}
	values := make(map[string]string, len(p.args))
	for _, ca := range p.args {
		val, provided := args[ca.spec.Name]
		if !provided || (ca.spec.Required && strings.TrimSpace(val) == "") {
			if ca.spec.Required {
				return "", invalidPromptErr(fmt.Sprintf("argumento obrigatório %q ausente ou vazio", ca.spec.Name))
			}
			val = ca.spec.Default
		}
		if val != "" || provided {
			if err := validateArgValue(ca, val); err != nil {
				return "", err
			}
		}
		values[ca.spec.Name] = val
	}
	var buf bytes.Buffer
	if err := p.tmpl.Execute(&buf, values); err != nil {
		return "", fmt.Errorf("mcpprompts: erro ao renderizar %q: %w", p.name, err)
	}
	if buf.Len() > p.maxContextBytes {
		return "", gwerrors.Wrap(gwerrors.ErrInvalidPayload, "CONTEXT_LIMIT_EXCEEDED",
			fmt.Sprintf("prompt %q excedeu o limite de contexto (%d > %d bytes)", p.name, buf.Len(), p.maxContextBytes),
			http.StatusBadRequest, jsonrpc.CodeInvalidParams)
	}
	return buf.String(), nil
}

func validateArgValue(ca compiledArg, val string) error {
	if !utf8.ValidString(val) {
		return invalidPromptErr(fmt.Sprintf("argumento %q contém UTF-8 inválido", ca.spec.Name))
	}
	if len(val) > ca.spec.MaxLength {
		return invalidPromptErr(fmt.Sprintf("argumento %q excede limite de %d bytes", ca.spec.Name, ca.spec.MaxLength))
	}
	if len(ca.spec.Allowed) > 0 && !slices.Contains(ca.spec.Allowed, val) {
		return invalidPromptErr(fmt.Sprintf("valor inválido para %q", ca.spec.Name))
	}
	if ca.re != nil && !ca.re.MatchString(val) {
		return invalidPromptErr(fmt.Sprintf("argumento %q não atende ao padrão esperado", ca.spec.Name))
	}
	return nil
}

func invalidPromptErr(msg string) error {
	return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PROMPT_ARGS", msg, http.StatusBadRequest, jsonrpc.CodeInvalidParams)
}

// Catalog gerencia um catálogo thread-safe de DynamicPrompt sincronizado opcionalmente a um pkgmcp.Registry.
type Catalog struct {
	mu      sync.RWMutex
	prompts map[string]*DynamicPrompt
	reg     pkgmcp.Registry
}

// NewCatalog cria um catálogo de prompts dinâmicos (reg pode ser nil para catálogo isolado).
func NewCatalog(reg pkgmcp.Registry) *Catalog {
	return &Catalog{prompts: make(map[string]*DynamicPrompt), reg: reg}
}

// Add valida, registra no catálogo e (quando configurado) no pkgmcp.Registry sem sobrescrever duplicatas.
func (c *Catalog) Add(spec TemplateSpec) (*DynamicPrompt, error) {
	p, err := NewPrompt(spec)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.prompts[p.name]; exists {
		return nil, fmt.Errorf("mcpprompts: prompt %q já existe no catálogo", p.name)
	}
	if c.reg != nil {
		if err := c.reg.RegisterPrompt(p); err != nil {
			return nil, err
		}
	}
	c.prompts[p.name] = p
	return p, nil
}

// Get recupera um DynamicPrompt pelo nome.
func (c *Catalog) Get(name string) (*DynamicPrompt, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p, ok := c.prompts[name]
	return p, ok
}

// List retorna as descrições de todos os prompts do catálogo ordenadas por nome.
func (c *Catalog) List() []pkgmcp.PromptDescription {
	c.mu.RLock()
	snapshot := make(map[string]*DynamicPrompt, len(c.prompts))
	maps.Copy(snapshot, c.prompts)
	c.mu.RUnlock()

	names := make([]string, 0, len(snapshot))
	for n := range snapshot {
		names = append(names, n)
	}
	slices.Sort(names)

	out := make([]pkgmcp.PromptDescription, 0, len(names))
	for _, n := range names {
		p := snapshot[n]
		out = append(out, pkgmcp.PromptDescription{
			Name: p.name, Description: p.description, Arguments: p.Arguments(),
		})
	}
	return out
}

// RegisterDefaults inicializa o catálogo com os templates canônicos do gateway no registry informado.
func RegisterDefaults(reg pkgmcp.Registry) (*Catalog, error) {
	cat := NewCatalog(reg)
	defaults := []TemplateSpec{
		{
			Name:        "rag_answer",
			Description: "Responde perguntas usando estritamente o contexto recuperado pelo RAG.",
			Body:        "Responda em {{.language}} com tom {{.tone}} usando apenas o contexto abaixo.\n\nContexto:\n{{.context}}\n\nPergunta:\n{{.query}}",
			Arguments: []ArgumentSpec{
				{Name: "query", Description: "Pergunta do usuário", Required: true},
				{Name: "context", Description: "Trechos recuperados pelo RAG", Required: true},
				{Name: "language", Description: "Idioma da resposta", Default: "pt-BR", MaxLength: 32},
				{Name: "tone", Description: "Tom desejado", Default: "didatico", Allowed: []string{"didatico", "conciso", "tecnico"}},
			},
		},
		{
			Name:        "summarize_context",
			Description: "Resume um documento ou conjunto de trechos em tópicos objetivos.",
			Body:        "Resuma o conteúdo abaixo em até {{.max_bullets}} tópicos claros:\n\n{{.content}}",
			Arguments: []ArgumentSpec{
				{Name: "content", Description: "Texto fonte", Required: true},
				{Name: "max_bullets", Description: "Máximo de tópicos", Default: "5", Pattern: `^[1-9][0-9]?$`},
			},
		},
		{
			Name:        "code_review_assistant",
			Description: "Analisa um diff de código com foco em corretude, segurança e contratos.",
			Body:        "Revise o diff em {{.language}} com foco em {{.focus}}:\n```diff\n{{.diff}}\n```",
			Arguments: []ArgumentSpec{
				{Name: "language", Description: "Linguagem do código", Required: true, MaxLength: 40},
				{Name: "diff", Description: "Patch/diff unificado", Required: true},
				{Name: "focus", Description: "Critérios de revisão", Default: "segurança, corretude e contratos"},
			},
		},
	}
	for _, spec := range defaults {
		if _, err := cat.Add(spec); err != nil {
			return nil, err
		}
	}
	return cat, nil
}
