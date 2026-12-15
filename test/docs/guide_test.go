package docs_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cachepipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/middleware"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/openaiapi"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
)

func TestClientIntegrationGuideDriftGuard(t *testing.T) {
	root := filepath.Join("..", "..")
	raw, err := os.ReadFile(filepath.Join(root, "docs", "guides", "client-integration.md"))
	require.NoError(t, err)
	doc := string(raw)

	for _, lang := range []string{"```bash", "```python", "```ts"} {
		assert.Contains(t, doc, lang)
	}
	for _, token := range []string{
		openaiapi.Path,
		"/livez",
		"/healthz",
		middleware.RequestIDHeader,
		tracing.TraceparentHeader,
		tracing.TracestateHeader,
		cachepipeline.HeaderCacheControl,
		cachepipeline.HeaderCacheThreshold,
		"include_usage",
		"Retry-After",
		"429",
		"FLOW_API_KEY",
	} {
		assert.Contains(t, doc, token)
	}

	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	require.NoError(t, err)
	assert.Contains(t, string(readme), "docs/guides/client-integration.md")
}
