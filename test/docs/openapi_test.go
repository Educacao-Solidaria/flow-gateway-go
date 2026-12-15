package docs_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachepipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/middleware"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/openaiapi"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/routeadmin"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
)

type openAPIDoc struct {
	OpenAPI    string                            `yaml:"openapi"`
	Info       struct{ Title, Version string }   `yaml:"info"`
	Paths      map[string]map[string]any         `yaml:"paths"`
	Components map[string]map[string]interface{} `yaml:"components"`
}

func TestOpenAPI31SpecAndDriftGuard(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "openapi.yaml"))
	require.NoError(t, err)

	var doc openAPIDoc
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	assert.Equal(t, "3.1.0", doc.OpenAPI)
	assert.NotEmpty(t, doc.Info.Title)
	assert.NotEmpty(t, doc.Info.Version)

	expected := map[string][]string{
		"/livez":              {"get"},
		"/healthz":            {"get"},
		"/metrics":            {"get"},
		openaiapi.Path:        {"post"},
		routeadmin.Path:       {"get", "put"},
		routeadmin.ReloadPath: {"post"},
		"/mcp/ws":             {"get"},
		"/telemetry/spans":    {"get"},
	}
	for path, methods := range expected {
		item, ok := doc.Paths[path]
		require.True(t, ok, "path ausente no OpenAPI: %s", path)
		for _, m := range methods {
			_, has := item[m]
			assert.True(t, has, "método %s ausente em %s", m, path)
		}
	}

	// Drift-guard de cabeçalhos e escopos reais do código.
	txt := string(raw)
	for _, token := range []string{
		middleware.RequestIDHeader,
		tracing.TraceparentHeader,
		tracing.TracestateHeader,
		cachepipeline.HeaderCacheControl,
		cachepipeline.HeaderCacheThreshold,
		routeadmin.Scope,
		"include_usage",
	} {
		assert.Contains(t, txt, token)
	}

	// Verifica que toda referência $ref aponta para um componente existente.
	var tree any
	require.NoError(t, yaml.Unmarshal(raw, &tree))
	checkRefs(t, tree, doc.Components)

	readme, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	require.NoError(t, err)
	assert.Contains(t, string(readme), "docs/openapi.yaml")
}

func checkRefs(t *testing.T, node any, comps map[string]map[string]any) {
	t.Helper()
	switch v := node.(type) {
	case map[string]any:
		if ref, ok := v["$ref"].(string); ok {
			rest, ok := strings.CutPrefix(ref, "#/components/")
			require.True(t, ok, "ref inesperado: %s", ref)
			kind, name, found := strings.Cut(rest, "/")
			require.True(t, found, "ref malformado: %s", ref)
			_, exists := comps[kind][name]
			assert.True(t, exists, "componente não encontrado para %s", ref)
		}
		for _, child := range v {
			checkRefs(t, child, comps)
		}
	case []any:
		for _, child := range v {
			checkRefs(t, child, comps)
		}
	}
}
