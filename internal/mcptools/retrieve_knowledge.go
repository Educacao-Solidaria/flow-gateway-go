package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/rag"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

const (
	// ToolRetrieveKnowledge é o nome canônico da tool MCP de busca híbrida no RAG.
	ToolRetrieveKnowledge = "retrieve_knowledge"
	// DefaultRAGTopK é a quantidade padrão de chunks retornados quando top_k é omitido.
	DefaultRAGTopK = 5
	// MaxRAGTopK limita o número máximo de chunks retornados por consulta (contrato HybridSearchInput).
	MaxRAGTopK = 50
	// DefaultRAGAlpha é o peso padrão entre busca densa (1.0) e esparsa (0.0).
	DefaultRAGAlpha float32 = 0.5
)

// RetrieveKnowledgeOptions configura a tool retrieve_knowledge; campos zero assumem padrões seguros.
type RetrieveKnowledgeOptions struct {
	DefaultTopK    int
	DefaultAlpha   float32
	DegradeOnError bool
	Logger         *slog.Logger
}

// RetrieveKnowledgeOutput modela o resultado estruturado retornado por retrieve_knowledge.
type RetrieveKnowledgeOutput struct {
	Query           string         `json:"query"`
	Hits            []rag.ChunkHit `json:"hits"`
	TotalFound      int            `json:"total_found"`
	ExecutionTimeMs float64        `json:"execution_time_ms"`
	TopK            int            `json:"top_k"`
	Alpha           float32        `json:"alpha"`
	Degraded        bool           `json:"degraded,omitempty"`
}

// RetrieveKnowledgeTool implementa pkgmcp.Tool consultando um rag.Client por busca híbrida.
type RetrieveKnowledgeTool struct {
	client rag.Client
	opts   RetrieveKnowledgeOptions
	log    *slog.Logger
}

var _ pkgmcp.Tool = (*RetrieveKnowledgeTool)(nil)

// NewRetrieveKnowledgeTool valida as dependências e instancia a tool retrieve_knowledge.
func NewRetrieveKnowledgeTool(client rag.Client, opts RetrieveKnowledgeOptions) (*RetrieveKnowledgeTool, error) {
	if client == nil {
		return nil, errors.New("mcptools: rag client não pode ser nil")
	}
	if opts.DefaultTopK == 0 {
		opts.DefaultTopK = DefaultRAGTopK
	}
	if opts.DefaultTopK < 1 || opts.DefaultTopK > MaxRAGTopK {
		return nil, fmt.Errorf("mcptools: top_k padrão inválido (%d): esperado [1, %d]", opts.DefaultTopK, MaxRAGTopK)
	}
	if opts.DefaultAlpha == 0 {
		opts.DefaultAlpha = DefaultRAGAlpha
	}
	if !validThreshold(opts.DefaultAlpha) {
		return nil, fmt.Errorf("mcptools: alpha padrão inválido (%v): esperado [0, 1]", opts.DefaultAlpha)
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &RetrieveKnowledgeTool{client: client, opts: opts, log: opts.Logger}, nil
}

// Name retorna o identificador MCP da tool.
func (t *RetrieveKnowledgeTool) Name() string { return ToolRetrieveKnowledge }

// Description retorna a descrição da tool exibida em tools/list.
func (t *RetrieveKnowledgeTool) Description() string {
	return "Recupera documentos e trechos relevantes por busca híbrida (vetorial e lexical) no serviço de RAG."
}

// InputSchema retorna o JSON Schema compatível com internal/validator para validação dos argumentos.
func (t *RetrieveKnowledgeTool) InputSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"query"},
		"properties": map[string]any{
			"query": map[string]any{
				"type":        "string",
				"minLength":   1,
				"description": "Texto da consulta para busca híbrida no RAG.",
			},
			"top_k": map[string]any{
				"type":        "integer",
				"minimum":     1,
				"maximum":     MaxRAGTopK,
				"description": "Quantidade máxima de trechos retornados (1 a 50).",
			},
			"alpha": map[string]any{
				"type":        "number",
				"minimum":     0.0,
				"maximum":     1.0,
				"description": "Ponderação entre busca densa (1.0) e esparsa (0.0).",
			},
		},
	}
}

type retrieveKnowledgeInput struct {
	Query string   `json:"query"`
	TopK  *int     `json:"top_k,omitempty"`
	Alpha *float32 `json:"alpha,omitempty"`
}

// Execute valida os parâmetros e executa HybridSearch no rag.Client.
func (t *RetrieveKnowledgeTool) Execute(ctx context.Context, args json.RawMessage) (any, error) {
	in, topK, alpha, err := t.parseArgs(args)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	res, err := t.client.HybridSearch(ctx, in.Query, topK, alpha)
	if err != nil {
		return t.handleErr(ctx, in.Query, topK, alpha, start, err)
	}
	if res == nil {
		return RetrieveKnowledgeOutput{
			Query:           in.Query,
			Hits:            []rag.ChunkHit{},
			ExecutionTimeMs: float64(time.Since(start).Microseconds()) / 1000.0,
			TopK:            topK,
			Alpha:           alpha,
		}, nil
	}
	hits := res.Hits
	if hits == nil {
		hits = []rag.ChunkHit{}
	}
	t.log.DebugContext(ctx, "mcptools: retrieve_knowledge concluído",
		"total_found", res.TotalFound, "top_k", topK, "alpha", alpha, "exec_ms", res.ExecutionTimeMs)
	return RetrieveKnowledgeOutput{
		Query:           res.Query,
		Hits:            hits,
		TotalFound:      res.TotalFound,
		ExecutionTimeMs: res.ExecutionTimeMs,
		TopK:            topK,
		Alpha:           alpha,
	}, nil
}

func (t *RetrieveKnowledgeTool) parseArgs(raw json.RawMessage) (retrieveKnowledgeInput, int, float32, error) {
	var in retrieveKnowledgeInput
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return in, 0, 0, invalidArgsErr("argumentos inválidos para retrieve_knowledge")
	}
	if strings.TrimSpace(in.Query) == "" {
		return in, 0, 0, invalidArgsErr("campo query não pode ser vazio")
	}
	topK := t.opts.DefaultTopK
	if in.TopK != nil {
		if *in.TopK < 1 || *in.TopK > MaxRAGTopK {
			return in, 0, 0, invalidArgsErr(fmt.Sprintf("top_k deve estar entre 1 e %d", MaxRAGTopK))
		}
		topK = *in.TopK
	}
	alpha := t.opts.DefaultAlpha
	if in.Alpha != nil {
		if !validThreshold(*in.Alpha) {
			return in, 0, 0, invalidArgsErr("alpha deve estar entre 0 e 1")
		}
		alpha = *in.Alpha
	}
	return in, topK, alpha, nil
}

func (t *RetrieveKnowledgeTool) handleErr(ctx context.Context, query string, topK int, alpha float32, start time.Time, err error) (any, error) {
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return nil, context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, gwerrors.ErrUpstreamTimeout) {
		return nil, gwerrors.Wrap(gwerrors.ErrUpstreamTimeout, "RAG_TIMEOUT", "timeout em retrieve_knowledge", http.StatusGatewayTimeout, -32008)
	}
	if t.opts.DegradeOnError {
		t.log.WarnContext(ctx, "mcptools: retrieve_knowledge degradado", "top_k", topK, "alpha", alpha, "err", err)
		return RetrieveKnowledgeOutput{
			Query:           query,
			Hits:            []rag.ChunkHit{},
			ExecutionTimeMs: float64(time.Since(start).Microseconds()) / 1000.0,
			TopK:            topK,
			Alpha:           alpha,
			Degraded:        true,
		}, nil
	}
	return nil, fmt.Errorf("retrieve_knowledge: %w", err)
}
