package mcpprompts

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	internalmcp "github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

func TestNewPrompt_Validation(t *testing.T) {
	for _, spec := range []TemplateSpec{
		{Body: "x"},
		{Name: "empty_body"},
		{Name: "bad_tmpl", Body: "{{.a"},
		{Name: "neg_ctx", Body: "ok", MaxContextBytes: -1},
		{Name: "empty_arg", Body: "ok", Arguments: []ArgumentSpec{{}}},
		{Name: "dup_arg", Body: "{{.a}}", Arguments: []ArgumentSpec{{Name: "a"}, {Name: "a"}}},
		{Name: "neg_len", Body: "{{.a}}", Arguments: []ArgumentSpec{{Name: "a", MaxLength: -5}}},
		{Name: "bad_re", Body: "{{.a}}", Arguments: []ArgumentSpec{{Name: "a", Pattern: "["}}},
		{Name: "bad_def", Body: "{{.a}}", Arguments: []ArgumentSpec{{Name: "a", Allowed: []string{"x"}, Default: "y"}}},
	} {
		_, err := NewPrompt(spec)
		require.Error(t, err, spec.Name)
	}
}

func TestCatalogAndDispatcherIntegration(t *testing.T) {
	ctx := context.Background()
	reg := pkgmcp.NewInMemoryRegistry()
	cat, err := RegisterDefaults(reg)
	require.NoError(t, err)
	// Registro duplicado falha
	require.Error(t, func() error { _, e := cat.Add(TemplateSpec{Name: "rag_answer", Body: "x"}); return e }())

	list := cat.List()
	require.Len(t, list, 3)
	assert.Equal(t, "code_review_assistant", list[0].Name)
	assert.Equal(t, "rag_answer", list[1].Name)
	assert.Equal(t, "summarize_context", list[2].Name)
	_, ok := cat.Get("rag_answer")
	assert.True(t, ok)

	// Integração com internal/mcp.Dispatcher (prompts/list e prompts/get)
	disp, err := internalmcp.NewDispatcher(reg, internalmcp.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)

	listOut, ok, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":1,"method":"prompts/list"}`))
	require.NoError(t, err)
	require.True(t, ok)
	assert.Contains(t, string(listOut), `"name":"rag_answer"`)

	// Preenchimento usando defaults + argumentos obrigatórios
	getOut, _, err := disp.DispatchBytes(ctx, nil, []byte(`{"jsonrpc":"2.0","id":2,"method":"prompts/get","params":{"name":"rag_answer","arguments":{"query":"O que é RRF?","context":"RRF combina rankings."}}}`))
	require.NoError(t, err)
	var getResp struct {
		Result struct {
			Messages []struct {
				Content struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"messages"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal(getOut, &getResp))
	require.Len(t, getResp.Result.Messages, 1)
	rendered := getResp.Result.Messages[0].Content.Text
	assert.Contains(t, rendered, "pt-BR")
	assert.Contains(t, rendered, "didatico")
	assert.Contains(t, rendered, "O que é RRF?")

	// Argumento inválido (enum fora de Allowed, regex inválido, desconhecido, vazio) -> -32602
	for _, raw := range []string{
		`{"jsonrpc":"2.0","id":3,"method":"prompts/get","params":{"name":"rag_answer","arguments":{"query":"q","context":"c","tone":"agressivo"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"prompts/get","params":{"name":"summarize_context","arguments":{"content":"abc","max_bullets":"zero"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"prompts/get","params":{"name":"rag_answer","arguments":{"query":"q","context":"c","extra":"1"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"prompts/get","params":{"name":"rag_answer","arguments":{"query":"   ","context":"c"}}}`,
	} {
		out, _, derr := disp.DispatchBytes(ctx, nil, []byte(raw))
		require.NoError(t, derr, raw)
		assert.Contains(t, string(out), `"code":-32602`, raw)
	}
}

func TestDynamicPrompt_ContextGuardrailsAndConcurrency(t *testing.T) {
	ctx := context.Background()
	cat := NewCatalog(nil)
	p, err := cat.Add(TemplateSpec{
		Name:            "bounded",
		Description:     "Prompt com limite estrito de contexto",
		Body:            "prefixo:{{.body}}:{{.opt}}",
		MaxContextBytes: 30,
		Arguments: []ArgumentSpec{
			{Name: "body", Required: true, MaxLength: 25},
			{Name: "opt", MaxLength: 10},
		},
	})
	require.NoError(t, err)

	// Opcional omitido sem default vira string vazia
	out, err := p.Format(ctx, map[string]string{"body": "oi"})
	require.NoError(t, err)
	assert.Equal(t, "prefixo:oi:", out)

	// Exceder MaxLength do argumento -> ErrInvalidPayload
	_, err = p.Format(ctx, map[string]string{"body": strings.Repeat("a", 26)})
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	// Exceder MaxContextBytes após renderização -> ErrInvalidPayload
	_, err = p.Format(ctx, map[string]string{"body": strings.Repeat("a", 24)})
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	// UTF-8 inválido -> ErrInvalidPayload
	_, err = p.Format(ctx, map[string]string{"body": "\xff"})
	assert.ErrorIs(t, err, gwerrors.ErrInvalidPayload)

	// Cancelamento de contexto
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = p.Format(cctx, map[string]string{"body": "oi"})
	assert.ErrorIs(t, err, context.Canceled)

	// Injeção de sintaxe Go template nos argumentos é tratada como texto literal
	lit, err := p.Format(ctx, map[string]string{"body": "{{.secret}}"})
	require.NoError(t, err)
	assert.Equal(t, "prefixo:{{.secret}}:", lit)

	// Execução concorrente segura com -race
	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			res, ferr := p.Format(ctx, map[string]string{"body": "ok"})
			assert.NoError(t, ferr)
			assert.Equal(t, "prefixo:ok:", res)
		}()
	}
	wg.Wait()
}
