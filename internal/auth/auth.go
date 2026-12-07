// Package auth implementa autenticação de API keys via Bearer token (RFC 6750),
// extração e isolamento de tenant_id e regras de acesso por escopo e modelo.
package auth

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
)

const (
	DefaultRealm        = "flow-gateway"
	DefaultTenantHeader = "X-Tenant-Id"
	maxTokenLen         = 512
	maxIdentLen         = 128
)

var (
	ErrMissingToken    = errors.New("auth: token Bearer ausente ou malformado")
	ErrInvalidToken    = errors.New("auth: api key inválida ou desconhecida")
	ErrExpiredToken    = errors.New("auth: api key expirada")
	ErrDisabledKey     = errors.New("auth: api key desativada")
	ErrTenantForbidden = errors.New("auth: acesso negado para o tenant solicitado")
	ErrScopeForbidden  = errors.New("auth: escopo insuficiente para esta operação")
	ErrModelForbidden  = errors.New("auth: modelo não permitido para este tenant")
)

type (
	// Identity representa o principal autenticado vinculado a exatamente um tenant.
	Identity struct {
		KeyID, TenantID       string
		Scopes, AllowedModels []string
	}
	// KeyConfig define uma API key para o StaticStore (Token em claro ou TokenSHA256 hex).
	KeyConfig struct {
		KeyID, TenantID, Token, TokenSHA256 string
		Scopes, AllowedModels               []string
		Disabled                            bool
		ExpiresAt                           time.Time
	}
	Store interface {
		Authenticate(ctx context.Context, token string) (Identity, error)
	}
	storedKey struct {
		hash      [32]byte
		id        Identity
		disabled  bool
		expiresAt time.Time
	}
	StaticStore struct {
		entries []storedKey
		now     func() time.Time
	}
	Options struct {
		Realm, TenantHeader string
		Skip                func(r *http.Request) bool
		Logger              *slog.Logger
	}
	identityCtxKey struct{}
)

func (id Identity) HasScope(scope string) bool {
	return scope == "" || slices.Contains(id.Scopes, "*") || slices.Contains(id.Scopes, scope)
}

func (id Identity) AllowsModel(model string) bool {
	return len(id.AllowedModels) == 0 || slices.Contains(id.AllowedModels, "*") || slices.Contains(id.AllowedModels, model)
}

func (id Identity) clone() Identity {
	id.Scopes, id.AllowedModels = slices.Clone(id.Scopes), slices.Clone(id.AllowedModels)
	return id
}

// NewStaticStore valida as credenciais e armazena apenas digests SHA-256.
func NewStaticStore(keys []KeyConfig) (*StaticStore, error) {
	entries := make([]storedKey, 0, len(keys))
	seen := make(map[[32]byte]struct{}, len(keys))
	for i, k := range keys {
		if !validIdent(k.TenantID) {
			return nil, fmt.Errorf("auth: tenant_id inválido no índice %d", i)
		}
		h, err := parseKeyDigest(k, i)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[h]; dup {
			return nil, fmt.Errorf("auth: api key duplicada no índice %d", i)
		}
		seen[h] = struct{}{}
		keyID := cmp.Or(k.KeyID, hex.EncodeToString(h[:6]))
		if !validIdent(keyID) {
			return nil, fmt.Errorf("auth: key_id inválido no índice %d", i)
		}
		entries = append(entries, storedKey{
			hash: h, disabled: k.Disabled, expiresAt: k.ExpiresAt,
			id: Identity{KeyID: keyID, TenantID: k.TenantID, Scopes: slices.Clone(k.Scopes), AllowedModels: slices.Clone(k.AllowedModels)},
		})
	}
	return &StaticStore{entries: entries, now: time.Now}, nil
}

func parseKeyDigest(k KeyConfig, idx int) ([32]byte, error) {
	var h [32]byte
	switch {
	case k.Token != "" && k.TokenSHA256 != "":
		return h, fmt.Errorf("auth: informe Token ou TokenSHA256, não ambos (índice %d)", idx)
	case k.TokenSHA256 != "":
		raw, err := hex.DecodeString(strings.TrimSpace(k.TokenSHA256))
		if err != nil || len(raw) != sha256.Size {
			return h, fmt.Errorf("auth: TokenSHA256 inválido no índice %d", idx)
		}
		copy(h[:], raw)
		return h, nil
	case validToken(k.Token):
		return sha256.Sum256([]byte(k.Token)), nil
	default:
		return h, fmt.Errorf("auth: token ausente ou malformado no índice %d", idx)
	}
}

func (s *StaticStore) Authenticate(ctx context.Context, token string) (Identity, error) {
	if ctx != nil && ctx.Err() != nil {
		return Identity{}, ctx.Err()
	}
	if s == nil || !validToken(token) {
		return Identity{}, ErrInvalidToken
	}
	sum := sha256.Sum256([]byte(token))
	matchIdx, found := 0, 0
	for i := range s.entries {
		eq := subtle.ConstantTimeCompare(sum[:], s.entries[i].hash[:])
		matchIdx = subtle.ConstantTimeSelect(eq, i, matchIdx)
		found |= eq
	}
	if found != 1 {
		return Identity{}, ErrInvalidToken
	}
	e := s.entries[matchIdx]
	if e.disabled {
		return Identity{}, ErrDisabledKey
	}
	if !e.expiresAt.IsZero() && !s.now().Before(e.expiresAt) {
		return Identity{}, ErrExpiredToken
	}
	return e.id.clone(), nil
}

func WithIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityCtxKey{}, id.clone())
}

func FromContext(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityCtxKey{}).(Identity)
	return id.clone(), ok
}

func TenantID(ctx context.Context) (string, bool) {
	id, ok := FromContext(ctx)
	return id.TenantID, ok && id.TenantID != ""
}

// KeyIDFromRequest encaixa em ratelimit.ByAPIKey sem expor o token bruto.
func KeyIDFromRequest(r *http.Request) (string, bool) {
	id, ok := FromContext(r.Context())
	if !ok || id.KeyID == "" {
		return "", false
	}
	return id.TenantID + ":" + id.KeyID, true
}

// ResolveTenant garante isolamento de tenant: vazio adota o tenant autenticado;
// valor diferente recusa com ErrTenantForbidden.
func ResolveTenant(ctx context.Context, requested string) (string, error) {
	tenant, ok := TenantID(ctx)
	if !ok {
		return "", gwerrors.ErrUnauthorized
	}
	if req := strings.TrimSpace(requested); req != "" && req != tenant {
		return "", ErrTenantForbidden
	}
	return tenant, nil
}

// CheckModel valida se o tenant autenticado pode usar model.
func CheckModel(ctx context.Context, model string) error {
	id, ok := FromContext(ctx)
	if !ok {
		return gwerrors.ErrUnauthorized
	}
	if !id.AllowsModel(model) {
		return ErrModelForbidden
	}
	return nil
}

// Middleware exige Authorization: Bearer <token>, injeta Identity no contexto e
// bloqueia divergência com o cabeçalho de tenant (X-Tenant-Id).
func Middleware(store Store, opts Options) func(http.Handler) http.Handler {
	realm, tenantHdr, log := cmp.Or(opts.Realm, DefaultRealm), cmp.Or(opts.TenantHeader, DefaultTenantHeader), cmp.Or(opts.Logger, slog.Default())
	challenge := `Bearer realm="` + realm + `"`
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if opts.Skip != nil && opts.Skip(r) {
				next.ServeHTTP(w, r)
				return
			}
			tok, ok := extractBearer(r)
			if !ok || store == nil {
				writeAuthError(w, challenge, http.StatusUnauthorized, "UNAUTHORIZED", -32001, ErrMissingToken)
				return
			}
			id, err := store.Authenticate(r.Context(), tok)
			if err != nil {
				log.WarnContext(r.Context(), "auth: falha na autenticação", "path", r.URL.Path, "err", err)
				writeAuthError(w, challenge, http.StatusUnauthorized, "UNAUTHORIZED", -32001, gwerrors.ErrUnauthorized)
				return
			}
			tVals := r.Header.Values(tenantHdr)
			if len(tVals) > 1 || (len(tVals) == 1 && tVals[0] != "" && tVals[0] != id.TenantID) {
				log.WarnContext(r.Context(), "auth: tentativa de acesso cross-tenant", "path", r.URL.Path, "tenant_id", id.TenantID)
				writeAuthError(w, "", http.StatusForbidden, "TENANT_FORBIDDEN", -32003, ErrTenantForbidden)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithIdentity(r.Context(), id)))
		})
	}
}

// RequireScope impõe que a Identity autenticada possua scope.
func RequireScope(scope string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, ok := FromContext(r.Context())
			if !ok {
				writeAuthError(w, `Bearer realm="`+DefaultRealm+`"`, http.StatusUnauthorized, "UNAUTHORIZED", -32001, gwerrors.ErrUnauthorized)
				return
			}
			if !id.HasScope(scope) {
				writeAuthError(w, "", http.StatusForbidden, "FORBIDDEN", -32003, ErrScopeForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequireModel impõe que o modelo extraído por modelFn seja permitido ao tenant.
func RequireModel(modelFn func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if modelFn != nil {
				if err := CheckModel(r.Context(), modelFn(r)); errors.Is(err, gwerrors.ErrUnauthorized) {
					writeAuthError(w, `Bearer realm="`+DefaultRealm+`"`, http.StatusUnauthorized, "UNAUTHORIZED", -32001, err)
					return
				} else if err != nil {
					writeAuthError(w, "", http.StatusForbidden, "MODEL_FORBIDDEN", -32003, err)
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}

func writeAuthError(w http.ResponseWriter, challenge string, status int, code string, rpc int, err error) {
	if challenge != "" {
		w.Header().Set("WWW-Authenticate", challenge)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(gwerrors.Wrap(err, code, err.Error(), status, rpc))
}

func extractBearer(r *http.Request) (string, bool) {
	hdrs := r.Header.Values("Authorization")
	if len(hdrs) != 1 {
		return "", false
	}
	scheme, rest, ok := strings.Cut(hdrs[0], " ")
	return rest, ok && strings.EqualFold(scheme, "Bearer") && validToken(rest)
}

func validToken(s string) bool {
	if s == "" || len(s) > maxTokenLen {
		return false
	}
	for _, b := range []byte(s) {
		if b <= 0x20 || b >= 0x7f {
			return false
		}
	}
	return true
}

func validIdent(s string) bool {
	if s == "" || len(s) > maxIdentLen {
		return false
	}
	for _, c := range []byte(s) {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == ':' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}
