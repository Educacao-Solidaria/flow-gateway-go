package routeadmin

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/auth"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/router"
)

type muxRegistrar struct{ *http.ServeMux }

func (m muxRegistrar) Handle(method, pattern string, h http.Handler) {
	m.ServeMux.Handle(method+" "+pattern, h)
}

const tableJSON = `{"policy":"cost","profiles":[{"id":"x/a","context_window":8192,"base_latency_ms":100,"input_cost_per_1m":0.1,"output_cost_per_1m":0.2,"supports_tools":true}]}`

func setup(t *testing.T, opts Options, mws ...func(http.Handler) http.Handler) (*router.Reloadable, http.Handler) {
	t.Helper()
	rt, err := router.NewReloadable(router.Options{})
	require.NoError(t, err)
	opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	h, err := New(rt, opts)
	require.NoError(t, err)
	mux := muxRegistrar{http.NewServeMux()}
	h.Register(mux, mws...)
	return rt, mux
}

func do(t *testing.T, h http.Handler, method, target, body string, hdr ...string) (int, map[string]any) {
	t.Helper()
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var out map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out), w.Body.String())
	if w.Code != http.StatusUnauthorized && w.Code != http.StatusForbidden { // esses vêm do auth
		assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	}
	return w.Code, out
}

func errCode(out map[string]any) string {
	e, _ := out["error"].(map[string]any)
	s, _ := e["code"].(string)
	return s
}

func TestGetAndPut(t *testing.T) {
	rt, h := setup(t, Options{})
	code, out := do(t, h, http.MethodGet, Path, "")
	require.Equal(t, http.StatusOK, code)
	assert.EqualValues(t, 1, out["version"])
	assert.Equal(t, "balanced", out["policy"])
	assert.Len(t, out["profiles"], len(router.DefaultProfiles()))

	code, out = do(t, h, http.MethodPut, Path, tableJSON)
	require.Equal(t, http.StatusOK, code, out)
	assert.EqualValues(t, 2, out["version"])
	assert.Equal(t, "cost", out["policy"])
	assert.NotEmpty(t, out["loaded_at"])
	s := rt.Snapshot()
	require.Len(t, s.Profiles, 1)
	assert.Equal(t, router.ModelProfile{ID: "x/a", ContextWindow: 8192, BaseLatencyMs: 100, InputCostPer1M: 0.1, OutputCostPer1M: 0.2, SupportsTools: true}, s.Profiles[0])
}

func TestPutRejectsInvalid(t *testing.T) {
	rt, h := setup(t, Options{})
	for _, body := range []string{
		`{`,
		`{"profiles":[]}`,
		`{"profiles":[{"id":"a","context_window":1,"base_latency_ms":1}],"extra":1}`,
		`{"profiles":[{"id":"a","context_window":0,"base_latency_ms":1}]}`,
		`{"weights":{"cost":-1,"latency":0,"complexity":0},"profiles":[{"id":"a","context_window":1,"base_latency_ms":1}]}`,
		`{"profiles":[{"id":"` + strings.Repeat("a", maxBodyBytes) + `","context_window":1,"base_latency_ms":1}]}`,
	} {
		code, out := do(t, h, http.MethodPut, Path, body)
		assert.Equal(t, http.StatusBadRequest, code, body[:min(len(body), 80)])
		assert.Equal(t, "INVALID_ROUTES", errCode(out))
	}
	assert.Equal(t, uint64(1), rt.Snapshot().Version, "tabela ativa intacta")
}

func TestReloadFromSource(t *testing.T) {
	_, h := setup(t, Options{})
	code, out := do(t, h, http.MethodPost, ReloadPath, "")
	assert.Equal(t, http.StatusNotImplemented, code)
	assert.Equal(t, "NOT_IMPLEMENTED", errCode(out))

	var srcErr error
	src := func() (router.Options, error) {
		return router.Options{Policy: router.PolicyLatency}, srcErr
	}
	rt, h := setup(t, Options{Source: src})
	code, out = do(t, h, http.MethodPost, ReloadPath, "")
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, "latency", out["policy"])
	assert.EqualValues(t, 2, out["version"])

	srcErr = errors.New("arquivo ilegível")
	code, out = do(t, h, http.MethodPost, ReloadPath, "")
	assert.Equal(t, http.StatusInternalServerError, code)
	assert.Equal(t, "ROUTES_SOURCE_ERROR", errCode(out))
	assert.NotContains(t, out["error"].(map[string]any)["message"], "ilegível")
	assert.Equal(t, uint64(2), rt.Snapshot().Version)
}

func TestAuthAndScope(t *testing.T) {
	store, err := auth.NewStaticStore([]auth.KeyConfig{
		{KeyID: "admin", TenantID: "ops", Token: "tok-admin-0123456789", Scopes: []string{Scope}},
		{KeyID: "user", TenantID: "t1", Token: "tok-user-0123456789"},
	})
	require.NoError(t, err)
	_, h := setup(t, Options{}, auth.Middleware(store, auth.Options{}), auth.RequireScope(Scope))
	code, _ := do(t, h, http.MethodGet, Path, "")
	assert.Equal(t, http.StatusUnauthorized, code)
	code, _ = do(t, h, http.MethodPut, Path, tableJSON, "Authorization", "Bearer tok-user-0123456789")
	assert.Equal(t, http.StatusForbidden, code)
	code, out := do(t, h, http.MethodPut, Path, tableJSON, "Authorization", "Bearer tok-admin-0123456789")
	assert.Equal(t, http.StatusOK, code)
	assert.EqualValues(t, 2, out["version"])
}
