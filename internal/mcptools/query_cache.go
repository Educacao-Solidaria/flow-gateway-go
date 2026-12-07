// Package mcptools implementa as ferramentas MCP do Flow Gateway sobre os
// contratos canônicos de pkg/mcp, pkg/client/*, pkg/domain e pkg/errors.
package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

const (
	// ToolQueryCache é o nome canônico da tool MCP de consulta ao cache semântico.
	ToolQueryCache = "query_cache"
	// DefaultCacheThreshold é o limiar padrão de similaridade cosseno quando omitido.
	DefaultCacheThreshold float32 = 0.85
)

// Embedder calcula o vetor de embedding de um prompt quando não enviado pelo cliente.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

// QueryCacheOptions configura a tool query_cache; campos zero assumem padrões seguros.
type QueryCacheOptions struct {
	DefaultThreshold float32
	Embedder         Embedder
	DegradeOnError   bool
	Logger           *slog.Logger
}

// QueryCacheOutput modela o resultado estruturado retornado por query_cache.
type QueryCacheOutput struct {
	Hit            bool    `json:"hit"`
	Score          float32 `json:"score"`
	Threshold      float32 `json:"threshold"`
	CachedResponse string  `json:"cached_response,omitempty"`
	LatencyMicros  int64   `json:"latency_micros"`
	Degraded       bool    `json:"degraded,omitempty"`
}

// QueryCacheTool implementa pkgmcp.Tool consultando um cache.Client por similaridade vetorial.
type QueryCacheTool struct {
	client cache.Client
	opts   QueryCacheOptions
	log    *slog.Logger
}

var _ pkgmcp.Tool = (*QueryCacheTool)(nil)

// NewQueryCacheTool valida as dependências e instancia a tool query_cache.
func NewQueryCacheTool(client cache.Client, opts QueryCacheOptions) (*QueryCacheTool, error) {
	if client == nil {
		return nil, errors.New("mcptools: cache client não pode ser nil")
	}
	if opts.DefaultThreshold == 0 {
		opts.DefaultThreshold = DefaultCacheThreshold
	}
	if !validThreshold(opts.DefaultThreshold) {
		return nil, fmt.Errorf("mcptools: threshold padrão inválido (%v): esperado [0, 1]", opts.DefaultThreshold)
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &QueryCacheTool{client: client, opts: opts, log: opts.Logger}, nil
}

// Name retorna o identificador MCP da tool.
func (t *QueryCacheTool) Name() string { return ToolQueryCache }

// Description retorna a descrição da tool exibida em tools/list.
func (t *QueryCacheTool) Description() string {
	return "Busca respostas cacheadas por correspondência exata ou similaridade vetorial no motor de cache semântico."
}

// InputSchema retorna o JSON Schema compatível com internal/validator para validação dos argumentos.
func (t *QueryCacheTool) InputSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"prompt"},
		"properties": map[string]any{
			"prompt": map[string]any{
				"type":        "string",
				"minLength":   1,
				"description": "Texto do prompt para consulta no cache semântico.",
			},
			"embedding": map[string]any{
				"type":        "array",
				"minItems":    1,
				"items":       map[string]any{"type": "number"},
				"description": "Vetor de embedding opcional pré-calculado do prompt.",
			},
			"threshold": map[string]any{
				"type":        "number",
				"minimum":     0.0,
				"maximum":     1.0,
				"description": "Limiar mínimo de similaridade cosseno entre 0 e 1.",
			},
		},
	}
}

type queryCacheInput struct {
	Prompt    string    `json:"prompt"`
	Embedding []float32 `json:"embedding,omitempty"`
	Threshold *float32  `json:"threshold,omitempty"`
}

// Execute valida os argumentos e consulta o cache.Client mantendo proteção contra pânico e degradação opcional.
func (t *QueryCacheTool) Execute(ctx context.Context, args json.RawMessage) (any, error) {
	in, threshold, err := t.parseArgs(args)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	emb := in.Embedding
	if len(emb) == 0 && t.opts.Embedder != nil {
		emb, err = t.opts.Embedder.Embed(ctx, in.Prompt)
		if err != nil {
			return t.handleBackendErr(ctx, "embed", threshold, start, err)
		}
	}
	res, err := t.client.Lookup(ctx, in.Prompt, emb, threshold)
	if err != nil {
		return t.handleBackendErr(ctx, "lookup", threshold, start, err)
	}
	if res == nil {
		return QueryCacheOutput{Threshold: threshold, LatencyMicros: time.Since(start).Microseconds()}, nil
	}
	t.log.DebugContext(ctx, "mcptools: query_cache concluído", "hit", res.Hit, "score", res.Score, "latency_micros", res.LatencyMicros)
	return QueryCacheOutput{
		Hit:            res.Hit,
		Score:          res.Score,
		Threshold:      threshold,
		CachedResponse: res.CachedResponse,
		LatencyMicros:  res.LatencyMicros,
	}, nil
}

func (t *QueryCacheTool) parseArgs(raw json.RawMessage) (queryCacheInput, float32, error) {
	var in queryCacheInput
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return in, 0, invalidArgsErr("argumentos inválidos para query_cache")
	}
	if strings.TrimSpace(in.Prompt) == "" {
		return in, 0, invalidArgsErr("campo prompt não pode ser vazio")
	}
	threshold := t.opts.DefaultThreshold
	if in.Threshold != nil {
		if !validThreshold(*in.Threshold) {
			return in, 0, invalidArgsErr("threshold deve estar entre 0 e 1")
		}
		threshold = *in.Threshold
	}
	for _, v := range in.Embedding {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return in, 0, invalidArgsErr("embedding contém valores não finitos")
		}
	}
	return in, threshold, nil
}

func (t *QueryCacheTool) handleBackendErr(ctx context.Context, stage string, threshold float32, start time.Time, err error) (any, error) {
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return nil, context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, gwerrors.Wrap(gwerrors.ErrUpstreamTimeout, "CACHE_TIMEOUT", fmt.Sprintf("timeout em query_cache (%s)", stage), http.StatusGatewayTimeout, -32008)
	}
	if t.opts.DegradeOnError {
		t.log.WarnContext(ctx, "mcptools: query_cache degradado para miss", "stage", stage, "err", err)
		return QueryCacheOutput{Hit: false, Threshold: threshold, LatencyMicros: time.Since(start).Microseconds(), Degraded: true}, nil
	}
	return nil, fmt.Errorf("query_cache (%s): %w", stage, err)
}

func invalidArgsErr(msg string) error {
	return gwerrors.Wrap(gwerrors.ErrInvalidPayload, "INVALID_PAYLOAD", msg, http.StatusBadRequest, jsonrpc.CodeInvalidParams)
}

func validThreshold(v float32) bool {
	f := float64(v)
	return !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0 && f <= 1
}
