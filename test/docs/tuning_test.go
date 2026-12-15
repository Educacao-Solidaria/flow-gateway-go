package docs_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/config"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/evallog"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/slaalerts"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/telemetrybridge"
)

func TestProductionTuningGuideDriftGuard(t *testing.T) {
	root := filepath.Join("..", "..")
	raw, err := os.ReadFile(filepath.Join(root, "docs", "guides", "production-tuning.md"))
	require.NoError(t, err)
	doc := string(raw)

	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	config.RegisterFlags(fs)
	cfg, err := config.Load(fs)
	require.NoError(t, err)

	envVars := []string{
		"FLOW_ENV", "FLOW_SERVER_ADDR", "FLOW_SERVER_READ_TIMEOUT", "FLOW_SERVER_WRITE_TIMEOUT",
		"FLOW_SERVER_SHUTDOWN_TIMEOUT", "FLOW_SERVER_HEALTH_TIMEOUT", "FLOW_SERVER_TRUSTED_PROXIES",
		"FLOW_SERVER_METRICS_USERNAME", "FLOW_SERVER_METRICS_PASSWORD",
		"FLOW_SERVER_PPROF_ENABLED", "FLOW_SERVER_PPROF_ADDR",
		"FLOW_LOG_LEVEL", "FLOW_LOG_FORMAT",
		"FLOW_OPENROUTER_BASE_URL", "FLOW_OPENROUTER_API_KEY",
		"FLOW_OPENROUTER_DIAL_TIMEOUT", "FLOW_OPENROUTER_TLS_HANDSHAKE_TIMEOUT",
		"FLOW_OPENROUTER_RESPONSE_HEADER_TIMEOUT", "FLOW_OPENROUTER_IDLE_CONN_TIMEOUT",
		"FLOW_OPENROUTER_TCP_KEEP_ALIVE", "FLOW_OPENROUTER_MAX_IDLE_CONNS_PER_HOST",
		"FLOW_OPENROUTER_MAX_CONNS_PER_HOST",
		"FLOW_CACHE_SOCKET_PATH", "FLOW_CACHE_SOCKET_OWNER_UID",
		"GOMAXPROCS", "GOMEMLIMIT",
	}
	for _, v := range envVars {
		assert.Contains(t, doc, v)
	}

	// Defaults reais de internal/config e pacotes de observabilidade.
	for _, def := range []string{
		cfg.Server.Addr,
		cfg.Server.ReadTimeout.String(),
		cfg.Server.PprofAddr,
		cfg.OpenRouter.BaseURL,
		cfg.OpenRouter.ResponseHeaderTimeout.String(),
		strconv.Itoa(cfg.OpenRouter.MaxIdleConnsPerHost),
		cfg.Cache.SocketPath,
		strconv.Itoa(int(slaalerts.DefaultTTFTThreshold / time.Millisecond)),
		strconv.Itoa(slaalerts.DefaultMinSamples),
		strconv.Itoa(evallog.DefaultQueueCapacity),
		strconv.Itoa(telemetrybridge.DefaultSubscriberBuffer),
	} {
		assert.Contains(t, doc, def)
	}

	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	require.NoError(t, err)
	assert.Contains(t, string(readme), "docs/guides/production-tuning.md")
}
