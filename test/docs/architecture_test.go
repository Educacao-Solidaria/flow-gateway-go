package docs_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArchitectureDocsAndPackageDriftGuard(t *testing.T) {
	root := filepath.Join("..", "..")
	raw, err := os.ReadFile(filepath.Join(root, "docs", "architecture.md"))
	require.NoError(t, err)
	doc := string(raw)

	assert.GreaterOrEqual(t, strings.Count(doc, "```mermaid"), 3, "esperados ao menos 3 diagramas Mermaid")
	assert.Equal(t, strings.Count(doc, "```mermaid"), strings.Count(doc, "sequenceDiagram"), "diagramas devem ser sequenceDiagram")
	assert.Zero(t, strings.Count(doc, "```")%2, "cercas markdown devem estar balanceadas")

	// Todo pacote internal/* citado na documentação deve existir no repositório.
	rePkg := regexp.MustCompile(`internal/[a-z0-9]+`)
	seen := make(map[string]bool)
	for _, pkg := range rePkg.FindAllString(doc, -1) {
		if seen[pkg] {
			continue
		}
		seen[pkg] = true
		info, serr := os.Stat(filepath.Join(root, pkg))
		require.NoError(t, serr, "pacote citado em architecture.md não existe: %s", pkg)
		assert.True(t, info.IsDir(), "%s deve ser um diretório", pkg)
	}
	assert.GreaterOrEqual(t, len(seen), 15)

	// Contratos essenciais documentados.
	for _, contract := range []string{
		"SCIP", "/v1/chat/completions", "/admin/routes", "/mcp/ws",
		"/telemetry/spans", "traceparent", "X-Request-Id", "800 ms",
	} {
		assert.Contains(t, doc, contract)
	}

	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	require.NoError(t, err)
	assert.Contains(t, string(readme), "docs/architecture.md")
}
