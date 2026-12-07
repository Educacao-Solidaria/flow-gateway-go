package mcptools

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	internalmcp "github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/workerpool"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/pool"
)

const (
	// ToolEvaluateResponse é o nome canônico da tool MCP para disparo de evals assíncronos.
	ToolEvaluateResponse = "evaluate_response"
	// MethodNotificationEvalCompleted é emitida ao mcpws.Peer ao concluir avaliação assíncrona.
	MethodNotificationEvalCompleted = "notifications/eval_completed"
	// DefaultEvalTimeout limita cada execução de avaliação no backend Python.
	DefaultEvalTimeout = 15 * time.Second
)

// EvalMetric representa uma métrica retornada por brain-router-py (EvalMetric).
type EvalMetric struct {
	Name      string  `json:"name"`
	Score     float64 `json:"score"`
	Passed    bool    `json:"passed"`
	Reasoning string  `json:"reasoning,omitempty"`
}

// EvalRequest representa o payload enviado ao avaliador Python (EvalRunInput).
type EvalRequest struct {
	EvaluationID string   `json:"evaluation_id"`
	Query        string   `json:"query"`
	Response     string   `json:"response"`
	Contexts     []string `json:"contexts"`
	GroundTruth  string   `json:"ground_truth,omitempty"`
}

// EvalResult consolida a resposta de avaliação (EvalRunOutput).
type EvalResult struct {
	EvaluationID string       `json:"evaluation_id"`
	Metrics      []EvalMetric `json:"metrics"`
	OverallScore float64      `json:"overall_score"`
	PassedAll    bool         `json:"passed_all"`
}

// EvalClient define o contrato assíncrono/síncrono com o avaliador Python (RAGAS/faithfulness/relevance).
type EvalClient interface {
	Evaluate(ctx context.Context, req EvalRequest) (*EvalResult, error)
}

// EvaluateResponseOptions configura a tool evaluate_response.
type EvaluateResponseOptions struct {
	Pool    pool.WorkerPool
	Timeout time.Duration
	Logger  *slog.Logger
}

// EvaluateResponseOutput é o retorno estruturado de evaluate_response.
type EvaluateResponseOutput struct {
	EvaluationID string      `json:"evaluation_id"`
	Accepted     bool        `json:"accepted"`
	Status       string      `json:"status"`
	Result       *EvalResult `json:"result,omitempty"`
}

// EvaluateResponseTool implementa pkgmcp.Tool despachando avaliações com pool limitado.
type EvaluateResponseTool struct {
	client    EvalClient
	pool      pool.WorkerPool
	ownedPool bool
	timeout   time.Duration
	log       *slog.Logger
	seq       atomic.Uint64
}

var _ pkgmcp.Tool = (*EvaluateResponseTool)(nil)

// NewEvaluateResponseTool valida dependências e cria a tool evaluate_response.
func NewEvaluateResponseTool(client EvalClient, opts EvaluateResponseOptions) (*EvaluateResponseTool, error) {
	if client == nil {
		return nil, errors.New("mcptools: eval client não pode ser nil")
	}
	if opts.Timeout < 0 {
		return nil, fmt.Errorf("mcptools: eval timeout inválido (%s)", opts.Timeout)
	}
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = DefaultEvalTimeout
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	wp := opts.Pool
	owned := false
	if wp == nil {
		wp = workerpool.New(pool.Config{Workers: 2, QueueCapacity: 64}, log)
		owned = true
	}
	return &EvaluateResponseTool{client: client, pool: wp, ownedPool: owned, timeout: timeout, log: log}, nil
}

// Close encerra a worker pool apenas quando criada internamente pela tool.
func (t *EvaluateResponseTool) Close() {
	if t.ownedPool && t.pool != nil {
		t.pool.Stop()
	}
}

func (t *EvaluateResponseTool) Name() string { return ToolEvaluateResponse }
func (t *EvaluateResponseTool) Description() string {
	return "Despacha avaliação assíncrona (ou síncrona) de fidelidade e relevância de respostas para o backend Python."
}

// InputSchema retorna o JSON Schema compatível com internal/validator (alinhado ao EvalRunInput).
func (t *EvaluateResponseTool) InputSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"query", "response", "contexts"},
		"properties": map[string]any{
			"query":        map[string]any{"type": "string", "minLength": 1},
			"response":     map[string]any{"type": "string", "minLength": 1},
			"contexts":     map[string]any{"type": "array", "minItems": 1, "items": map[string]any{"type": "string", "minLength": 1}},
			"ground_truth": map[string]any{"type": "string"},
			"async":        map[string]any{"type": "boolean"},
		},
	}
}

type evaluateInput struct {
	Query       string   `json:"query"`
	Response    string   `json:"response"`
	Contexts    []string `json:"contexts"`
	GroundTruth string   `json:"ground_truth,omitempty"`
	Async       *bool    `json:"async,omitempty"`
}

// Execute valida o payload e enfileira a avaliação no pool (ou executa síncrono se async=false).
func (t *EvaluateResponseTool) Execute(ctx context.Context, args json.RawMessage) (any, error) {
	in, async, err := parseEvaluateInput(args)
	if err != nil {
		return nil, err
	}
	evalID := t.nextID()
	req := EvalRequest{
		EvaluationID: evalID,
		Query:        in.Query,
		Response:     in.Response,
		Contexts:     in.Contexts,
		GroundTruth:  in.GroundTruth,
	}
	if !async {
		return t.executeSync(ctx, req)
	}
	peer, hasPeer := internalmcp.PeerFromContext(ctx)
	err = t.pool.Submit(func(workerCtx context.Context) {
		ectx, cancel := context.WithTimeout(workerCtx, t.timeout)
		defer cancel()
		res, evalErr := t.client.Evaluate(ectx, req)
		if evalErr != nil {
			t.log.Warn("mcptools: avaliação assíncrona falhou", "evaluation_id", evalID, "err", evalErr)
			if hasPeer {
				_ = peer.Notify(workerCtx, MethodNotificationEvalCompleted, map[string]any{"evaluation_id": evalID, "status": "failed"})
			}
			return
		}
		res = withEvalID(res, evalID)
		t.log.Debug("mcptools: avaliação assíncrona concluída", "evaluation_id", evalID)
		if hasPeer {
			_ = peer.Notify(workerCtx, MethodNotificationEvalCompleted, map[string]any{"evaluation_id": evalID, "status": "completed", "result": res})
		}
	})
	if err != nil {
		if errors.Is(err, pool.ErrQueueFull) {
			return nil, gwerrors.NewRateLimitError(map[string]any{"reason": "eval_queue_full"})
		}
		return nil, fmt.Errorf("evaluate_response: %w", err)
	}
	return EvaluateResponseOutput{EvaluationID: evalID, Accepted: true, Status: "queued"}, nil
}

func (t *EvaluateResponseTool) executeSync(ctx context.Context, req EvalRequest) (any, error) {
	ectx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	res, err := t.client.Evaluate(ectx, req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
			return nil, context.Canceled
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ectx.Err(), context.DeadlineExceeded) {
			return nil, gwerrors.Wrap(gwerrors.ErrUpstreamTimeout, "EVAL_TIMEOUT", "timeout ao avaliar resposta", http.StatusGatewayTimeout, -32008)
		}
		return nil, fmt.Errorf("evaluate_response: %w", err)
	}
	return EvaluateResponseOutput{EvaluationID: req.EvaluationID, Accepted: true, Status: "completed", Result: withEvalID(res, req.EvaluationID)}, nil
}

func withEvalID(res *EvalResult, evalID string) *EvalResult {
	if res == nil || res.EvaluationID != "" {
		return res
	}
	cloned := *res
	cloned.EvaluationID = evalID
	return &cloned
}

func (t *EvaluateResponseTool) nextID() string {
	n := t.seq.Add(1)
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("eval-%d-%s", n, hex.EncodeToString(b[:]))
}

func parseEvaluateInput(raw json.RawMessage) (evaluateInput, bool, error) {
	var in evaluateInput
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return in, false, invalidArgsErr("argumentos inválidos para evaluate_response")
	}
	if strings.TrimSpace(in.Query) == "" || strings.TrimSpace(in.Response) == "" || len(in.Contexts) == 0 {
		return in, false, invalidArgsErr("query, response e contexts são obrigatórios")
	}
	for i, c := range in.Contexts {
		if strings.TrimSpace(c) == "" {
			return in, false, invalidArgsErr(fmt.Sprintf("contexts[%d] não pode ser vazio", i))
		}
	}
	async := true
	if in.Async != nil {
		async = *in.Async
	}
	return in, async, nil
}
