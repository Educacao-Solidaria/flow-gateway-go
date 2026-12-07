package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ratelimit"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

func shaHex(tok string) string {
	s := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(s[:])
}

func TestStaticStoreValidationAndAuth(t *testing.T) {
	const tokA, tokB = "tok-alpha-001", "tok-beta-002"
	for _, bad := range [][]KeyConfig{
		{{TenantID: " ", Token: tokA}}, {{TenantID: "tenant\na", Token: tokA}}, {{TenantID: "tenant-a"}},
		{{TenantID: "tenant-a", Token: tokA, TokenSHA256: shaHex(tokA)}}, {{TenantID: "tenant-a", TokenSHA256: "deadbeef"}},
		{{TenantID: "tenant-a", Token: "bad tok"}}, {{TenantID: "tenant-a", KeyID: "bad key", Token: tokA}},
		{{TenantID: "tenant-a", Token: tokA}, {TenantID: "tenant-b", TokenSHA256: shaHex(tokA)}},
	} {
		_, err := NewStaticStore(bad)
		require.Error(t, err)
	}

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, err := NewStaticStore([]KeyConfig{
		{KeyID: "k-a", TenantID: "tenant-a", Token: tokA, Scopes: []string{"chat:write"}, AllowedModels: []string{domain.ModelDeepSeekV3}},
		{TenantID: "tenant-b", TokenSHA256: shaHex(tokB), Scopes: []string{"*"}},
		{KeyID: "k-dis", TenantID: "tenant-c", Token: "tok-disabled-003", Disabled: true},
		{KeyID: "k-exp", TenantID: "tenant-d", Token: "tok-expired-004", ExpiresAt: now.Add(-time.Minute)},
	})
	require.NoError(t, err)
	store.now = func() time.Time { return now }

	idA, err := store.Authenticate(context.Background(), tokA)
	require.NoError(t, err)
	assert.Equal(t, "k-a", idA.KeyID)
	assert.Equal(t, "tenant-a", idA.TenantID)
	idA.Scopes[0] = "mutated"
	idA2, _ := store.Authenticate(context.Background(), tokA)
	assert.Equal(t, []string{"chat:write"}, idA2.Scopes)

	idB, err := store.Authenticate(context.Background(), tokB)
	require.NoError(t, err)
	assert.Len(t, idB.KeyID, 12)
	assert.True(t, idB.HasScope("anything") && idB.AllowsModel("any/model"))
	var nilStore *StaticStore
	_, err = nilStore.Authenticate(context.Background(), tokA)
	require.ErrorIs(t, err, ErrInvalidToken)
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = store.Authenticate(cctx, tokA)
	require.ErrorIs(t, err, context.Canceled)
	for tok, want := range map[string]error{"": ErrInvalidToken, "tok-desconhecido": ErrInvalidToken, "tok-disabled-003": ErrDisabledKey, "tok-expired-004": ErrExpiredToken} {
		_, err = store.Authenticate(context.Background(), tok)
		require.ErrorIs(t, err, want)
	}
}

func TestMiddlewareTenantIsolationAndAccessRules(t *testing.T) {
	const tokA, tokB = "tok-alpha-001", "tok-beta-002"
	store, err := NewStaticStore([]KeyConfig{
		{KeyID: "key-a", TenantID: "tenant-a", Token: tokA, Scopes: []string{"chat:write"}, AllowedModels: []string{domain.ModelDeepSeekV3}},
		{KeyID: "key-b", TenantID: "tenant-b", Token: tokB, Scopes: []string{"*"}},
	})
	require.NoError(t, err)
	var logBuf bytes.Buffer
	plain204 := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant, ok := TenantID(r.Context())
		require.True(t, ok)
		rk, ok := ratelimit.ByAPIKey(KeyIDFromRequest)(r)
		require.True(t, ok && len(rk) > 4)
		resolved, rerr := ResolveTenant(r.Context(), "")
		require.NoError(t, rerr)
		assert.Equal(t, tenant, resolved)
		w.WriteHeader(http.StatusNoContent)
	})
	mw := Middleware(store, Options{Realm: "gw", Logger: slog.New(slog.NewTextHandler(&logBuf, nil)), Skip: func(r *http.Request) bool { return r.URL.Path == "/livez" }})
	chain := mw(RequireScope("chat:write")(RequireModel(func(r *http.Request) string { return r.Header.Get("X-Model") })(okHandler)))

	for name, tc := range map[string]struct {
		authHdr, model string
		tenantHdrs     []string
		want           int
		wantCode       string
	}{
		"sem header":          {"", "", nil, http.StatusUnauthorized, "UNAUTHORIZED"},
		"esquema basic":       {"Basic abc", "", nil, http.StatusUnauthorized, "UNAUTHORIZED"},
		"token vazio":         {"Bearer ", "", nil, http.StatusUnauthorized, "UNAUTHORIZED"},
		"token invalido":      {"Bearer tok-errado", "", nil, http.StatusUnauthorized, "UNAUTHORIZED"},
		"bearer minusculo":    {"bearer " + tokA, domain.ModelDeepSeekV3, nil, http.StatusNoContent, ""},
		"tenant igual":        {"Bearer " + tokA, domain.ModelDeepSeekV3, []string{"tenant-a"}, http.StatusNoContent, ""},
		"cross-tenant":        {"Bearer " + tokA, domain.ModelDeepSeekV3, []string{"tenant-b"}, http.StatusForbidden, "TENANT_FORBIDDEN"},
		"tenant duplicado":    {"Bearer " + tokA, "", []string{"tenant-a", "tenant-b"}, http.StatusForbidden, "TENANT_FORBIDDEN"},
		"modelo nao listado":  {"Bearer " + tokA, "openai/gpt-4o", nil, http.StatusForbidden, "MODEL_FORBIDDEN"},
		"tenant-b irrestrito": {"Bearer " + tokB, "openai/gpt-4o", []string{"tenant-b"}, http.StatusNoContent, ""},
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat", nil)
		if tc.authHdr != "" {
			req.Header.Set("Authorization", tc.authHdr)
		}
		for _, tv := range tc.tenantHdrs {
			req.Header.Add(DefaultTenantHeader, tv)
		}
		if tc.model != "" {
			req.Header.Set("X-Model", tc.model)
		}
		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)
		require.Equal(t, tc.want, rec.Code, name)
		if tc.wantCode != "" {
			var gerr gwerrors.GatewayError
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &gerr))
			assert.Equal(t, tc.wantCode, gerr.Code, name)
		}
		if tc.want == http.StatusUnauthorized {
			assert.Equal(t, `Bearer realm="gw"`, rec.Header().Get("WWW-Authenticate"), name)
		}
	}
	assert.NotContains(t, logBuf.String(), tokA)
	assert.NotContains(t, logBuf.String(), "tok-errado")

	serve := func(h http.Handler, r *http.Request) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	assert.Equal(t, http.StatusNoContent, serve(mw(plain204), httptest.NewRequest(http.MethodGet, "/livez", nil)))
	rScope := httptest.NewRequest(http.MethodPost, "/admin", nil)
	rScope.Header.Set("Authorization", "Bearer "+tokA)
	assert.Equal(t, http.StatusForbidden, serve(mw(RequireScope("admin:write")(plain204)), rScope))
	rDup := httptest.NewRequest(http.MethodPost, "/v1/chat", nil)
	rDup.Header.Add("Authorization", "Bearer "+tokA)
	rDup.Header.Add("Authorization", "Bearer "+tokB)
	assert.Equal(t, http.StatusUnauthorized, serve(mw(plain204), rDup))
	assert.Equal(t, http.StatusUnauthorized, serve(Middleware(nil, Options{})(plain204), httptest.NewRequest(http.MethodGet, "/", nil)))
	assert.Equal(t, http.StatusUnauthorized, serve(RequireScope("x")(plain204), httptest.NewRequest(http.MethodGet, "/", nil)))
	assert.Equal(t, http.StatusUnauthorized, serve(RequireModel(func(*http.Request) string { return "m" })(plain204), httptest.NewRequest(http.MethodGet, "/", nil)))
	assert.Equal(t, http.StatusNoContent, serve(RequireModel(nil)(plain204), httptest.NewRequest(http.MethodGet, "/", nil)))

	_, err = ResolveTenant(context.Background(), "tenant-a")
	require.ErrorIs(t, err, gwerrors.ErrUnauthorized)
	require.ErrorIs(t, CheckModel(context.Background(), domain.ModelDeepSeekV3), gwerrors.ErrUnauthorized)
	ctxA := WithIdentity(context.Background(), Identity{KeyID: "key-a", TenantID: "tenant-a", AllowedModels: []string{domain.ModelDeepSeekV3}})
	_, err = ResolveTenant(ctxA, "tenant-b")
	require.ErrorIs(t, err, ErrTenantForbidden)
	require.ErrorIs(t, CheckModel(ctxA, "other/model"), ErrModelForbidden)
	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodPost, "/v1/chat", nil)
			r.Header.Set("Authorization", "Bearer "+tokA)
			r.Header.Set("X-Model", domain.ModelDeepSeekV3)
			assert.Equal(t, http.StatusNoContent, serve(chain, r))
		}()
	}
	wg.Wait()
}
