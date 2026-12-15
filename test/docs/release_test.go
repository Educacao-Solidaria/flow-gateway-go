package docs_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestReleaseV100Consistency(t *testing.T) {
	root := filepath.Join("..", "..")

	changelog, err := os.ReadFile(filepath.Join(root, "CHANGELOG.md"))
	require.NoError(t, err)
	cl := string(changelog)
	assert.Contains(t, cl, "## [1.0.0]")
	for _, phase := range []string{"Fase 1", "Fase 2", "Fase 3", "Fase 4", "Fase 5"} {
		assert.Contains(t, cl, phase)
	}

	notes, err := os.ReadFile(filepath.Join(root, "docs", "releases", "v1.0.0.md"))
	require.NoError(t, err)
	rn := string(notes)
	for _, token := range []string{"v1.0.0", "100 PRs", "git tag -a v1.0.0", "gh release create v1.0.0"} {
		assert.Contains(t, rn, token)
	}

	rawAPI, err := os.ReadFile(filepath.Join(root, "docs", "openapi.yaml"))
	require.NoError(t, err)
	var doc openAPIDoc
	require.NoError(t, yaml.Unmarshal(rawAPI, &doc))
	assert.Equal(t, "1.0.0", doc.Info.Version)

	gomod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	require.NoError(t, err)
	assert.Contains(t, string(gomod), "go 1.23.0")

	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	require.NoError(t, err)
	rm := string(readme)
	assert.Contains(t, rm, "CHANGELOG.md")
	assert.Contains(t, rm, "docs/releases/v1.0.0.md")
}
