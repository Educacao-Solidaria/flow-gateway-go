package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	internalmcp "github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/rag"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type stubRAGClient struct {
	res   *rag.SearchResult
	err   error
	topK  int
	alpha float32
}

func (s *stubRAGClient) HybridSearch(_ context.Context, _ string, topK int, alpha float32) (*rag.SearchResult, error) {
	s.topK, s.alpha = topK, alpha
	return s.res, s.err
}
func (s *stubRAGClient) IndexDocument(context.Context, string, string, string) (*rag.IndexResult, error) {
	return nil, nil
}
func (s *stubRAGClient) Close() error { return nil }

func TestNewRetrieveKnowledgeTool_Validation(t *testing.T) {
	_, err := NewRetrieveKnowledgeTool(nil, RetrieveKnowledgeOptions{})
	require.Error(t, err)
	_, err = NewRetrieveKnowledgeTool(rag.NewInMemoryClient(), RetrieveKnowledgeOptions{DefaultTopK: -1})
	require.Error(t, err)
	_, err = NewRetrieveKnowledgeTool(rag.NewInMemoryClient(), RetrieveKnowledgeOptions{DefaultTopK: MaxRAGTopK + 1})
	require.Error(t, err)
	_, err = NewRetrieveKnowledgeTool(rag.NewInMemoryClient(), RetrieveKnowledgeOptions{DefaultAlpha: 1.2})
	require.Error(t, err)
	_, err = NewRetrieveKnowledgeTool(rag.NewInMemoryClient(), RetrieveKnowledgeOptions{DefaultAlpha: float32(math.NaN())})
	require.Error(t, err)

	tool, err := NewRetrieveKnowledgeTool(rag.NewInMemoryClient(), RetrieveKnowledgeOptions{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	assert.Equal(t, ToolRetrieveKnowledge, tool.Name())
	assert.Equal(t, DefaultRAGTopK, tool.opts.DefaultTopK)
	assert.Equal(t, DefaultRAGAlpha, tool.opts.DefaultAlpha)
	assert.NotEmpty(t, tool.Description())
}

func TestRetrieveKnowledgeTool_SearchAndDispatcherIntegration(t *testing.T) {
	ctx := context.Background()
	mem := rag.NewInMemoryClient()
	_, err := mem.IndexDocument(ctx, "Guia Go", "Go usa goroutines leves e canais.", "docs/go.md")
	require.NoError(t, err)
	_, err = mem.IndexDocument(ctx, "Guia Rust", "Rust garante segurança de memória.", "docs/rust.md")
	require.NoError(t, err)

	tool, err := NewRetrieveKnowledgeTool(mem, RetrieveKnowledgeOptions{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)

	reg := pkgmcp.NewInMemoryRegistry()
	require.NoError(t, reg.RegisterTool(tool))
	disp, err := internalmcp.NewDispatcher(reg, internalmcp.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)

	// 1. tools/list expõe retrieve_knowledge e schema é validado por internal/validator
	listOut, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	require.NoError(t, err)
	require.True(t, ok)
	assert.Contains(t, string(listOut), `"name":"retrieve_knowledge"`)

	// 2. Busca com match e top_k / alpha explícitos (inclusive alpha=0.0)
	hitOut, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"goroutines","top_k":3,"alpha":0.0}}}`))
	require.NoError(t, err)
	require.True(t, ok)
	var hitResp struct {
		Result struct {
			StructuredContent RetrieveKnowledgeOutput `json:"structuredContent"`
		} `json:"result"`
		Error *jsonrpc.Error `json:"error"`
	}
	require.NoError(t, json.Unmarshal(hitOut, &hitResp))
	require.Nil(t, hitResp.Error)
	assert.Equal(t, 1, hitResp.Result.StructuredContent.TotalFound)
	assert.Equal(t, "docs/go.md", hitResp.Result.StructuredContent.Hits[0].SourceURI)
	assert.Equal(t, 3, hitResp.Result.StructuredContent.TopK)
	assert.Equal(t, float32(0), hitResp.Result.StructuredContent.Alpha)

	// 3. Busca sem match retorna hits vazio (slice não nulo)
	emptyOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"cobol"}}}`))
	require.NoError(t, err)
	assert.Contains(t, string(emptyOut), `"hits":[]`)

	// 4. Validação de schema e entradas inválidas
	for _, raw := range []string{
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"ok","extra":true}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"ok","top_k":0}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"ok","top_k":51}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"ok","alpha":1.5}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"   "}}}`,
	} {
		out, _, err := disp.DispatchBytes(ctx, nil, []byte(raw))
		require.NoError(t, err, raw)
		assert.Contains(t, string(out), `"code":-32602`, raw)
	}
	_, err = tool.Execute(ctx, json.RawMessage(`{"query":"ok","alpha":1e40}`))
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	// 5. Concorrência com -race
	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			out, execErr := tool.Execute(ctx, json.RawMessage(`{"query":"goroutines"}`))
			assert.NoError(t, execErr)
			assert.Equal(t, 1, out.(RetrieveKnowledgeOutput).TotalFound)
		}()
	}
	wg.Wait()
}

func TestRetrieveKnowledgeTool_ErrorsAndDegradation(t *testing.T) {
	ctx := context.Background()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Timeout retorna ErrUpstreamTimeout (-32008) mesmo com DegradeOnError
	timeoutTool, err := NewRetrieveKnowledgeTool(&stubRAGClient{err: context.DeadlineExceeded}, RetrieveKnowledgeOptions{DegradeOnError: true, Logger: discard})
	require.NoError(t, err)
	_, err = timeoutTool.Execute(ctx, json.RawMessage(`{"query":"oi"}`))
	assert.ErrorIs(t, err, gwerrors.ErrUpstreamTimeout)

	// Cancelamento propaga sem mascarar
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = timeoutTool.Execute(cctx, json.RawMessage(`{"query":"oi"}`))
	assert.ErrorIs(t, err, context.Canceled)

	// Erro do backend degrada quando DegradeOnError=true e propaga quando false
	ragErr := errors.New("brain-router indisponível")
	degradedTool, err := NewRetrieveKnowledgeTool(&stubRAGClient{err: ragErr}, RetrieveKnowledgeOptions{DegradeOnError: true, Logger: discard})
	require.NoError(t, err)
	out, err := degradedTool.Execute(ctx, json.RawMessage(`{"query":"oi"}`))
	require.NoError(t, err)
	res := out.(RetrieveKnowledgeOutput)
	assert.True(t, res.Degraded)
	assert.Empty(t, res.Hits)
	assert.Equal(t, DefaultRAGTopK, res.TopK)
	assert.Equal(t, DefaultRAGAlpha, res.Alpha)

	strictTool, err := NewRetrieveKnowledgeTool(&stubRAGClient{err: ragErr}, RetrieveKnowledgeOptions{Logger: discard})
	require.NoError(t, err)
	_, err = strictTool.Execute(ctx, json.RawMessage(`{"query":"oi"}`))
	assert.ErrorIs(t, err, ragErr)

	// Client retornando (nil, nil) ou Hits nil produz slice vazia não-nula
	stub := &stubRAGClient{res: &rag.SearchResult{Query: "oi"}}
	nilHitsTool, err := NewRetrieveKnowledgeTool(stub, RetrieveKnowledgeOptions{Logger: discard})
	require.NoError(t, err)
	out, err = nilHitsTool.Execute(ctx, json.RawMessage(`{"query":"oi","alpha":0}`))
	require.NoError(t, err)
	assert.NotNil(t, out.(RetrieveKnowledgeOutput).Hits)
	assert.Equal(t, float32(0), stub.alpha)

	nilResTool, err := NewRetrieveKnowledgeTool(&stubRAGClient{}, RetrieveKnowledgeOptions{Logger: discard})
	require.NoError(t, err)
	out, err = nilResTool.Execute(ctx, json.RawMessage(`{"query":"oi"}`))
	require.NoError(t, err)
	assert.NotNil(t, out.(RetrieveKnowledgeOutput).Hits)
}
