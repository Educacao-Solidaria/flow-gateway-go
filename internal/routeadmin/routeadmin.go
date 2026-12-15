// Package routeadmin expõe endpoints REST administrativos para inspecionar e
// recarregar em tempo de execução a tabela de rotas de modelos (router.Reloadable):
//
//	GET  /admin/routes         tabela ativa (versão, política, pesos e perfis)
//	PUT  /admin/routes         substitui a tabela pelo corpo JSON
//	POST /admin/routes/reload  recarrega da Source configurada (ex.: arquivo de config)
//
// A troca é atômica (requisições em voo terminam na tabela antiga) e uma
// configuração inválida nunca é publicada. Os endpoints devem ser montados
// atrás de auth.Middleware + auth.RequireScope(Scope).
package routeadmin

import (
	"cmp"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/auth"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/router"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
)

const (
	Path, ReloadPath = "/admin/routes", "/admin/routes/reload"
	// Scope é o escopo de API key exigido para os endpoints.
	Scope        = "admin:routes"
	maxBodyBytes = 1 << 20
)

type (
	// Source produz a configuração para POST ReloadPath (ex.: relê o arquivo de config).
	Source func() (router.Options, error)
	// Options configura o Handler; Source nil faz ReloadPath responder 501.
	Options struct {
		Source Source
		Logger *slog.Logger
	}
	Handler struct {
		rt   *router.Reloadable
		opts Options
		log  *slog.Logger
	}
	// Registrar é satisfeito por *server.Server.
	Registrar interface {
		Handle(method, pattern string, h http.Handler)
	}
	// Profile é a forma JSON de router.ModelProfile.
	Profile struct {
		ID              string  `json:"id"`
		Tier            string  `json:"tier,omitempty"`
		ContextWindow   int     `json:"context_window"`
		InputCostPer1M  float64 `json:"input_cost_per_1m"`
		OutputCostPer1M float64 `json:"output_cost_per_1m"`
		BaseLatencyMs   float64 `json:"base_latency_ms"`
		MinComplexity   float64 `json:"min_complexity,omitempty"`
		SupportsTools   bool    `json:"supports_tools,omitempty"`
	}
	// Weights é a forma JSON de router.Weights.
	Weights struct {
		Cost       float64 `json:"cost"`
		Latency    float64 `json:"latency"`
		Complexity float64 `json:"complexity"`
	}
	// Table é o corpo de PUT Path e a resposta dos três endpoints.
	Table struct {
		Version  uint64    `json:"version,omitempty"`
		LoadedAt string    `json:"loaded_at,omitempty"`
		Policy   string    `json:"policy,omitempty"`
		Weights  *Weights  `json:"weights,omitempty"`
		Profiles []Profile `json:"profiles"`
	}
)

// New cria o Handler sobre rt.
func New(rt *router.Reloadable, opts Options) (*Handler, error) {
	if rt == nil {
		return nil, errors.New("routeadmin: router.Reloadable obrigatório")
	}
	return &Handler{rt: rt, opts: opts, log: cmp.Or(opts.Logger, slog.Default())}, nil
}

// Register monta os endpoints em r envolvendo-os com mws (ex.: auth.Middleware, auth.RequireScope(Scope)).
func (h *Handler) Register(r Registrar, mws ...func(http.Handler) http.Handler) {
	wrap := func(f http.HandlerFunc) http.Handler {
		var hh http.Handler = f
		for i := len(mws) - 1; i >= 0; i-- {
			hh = mws[i](hh)
		}
		return hh
	}
	r.Handle(http.MethodGet, Path, wrap(h.Get))
	r.Handle(http.MethodPut, Path, wrap(h.Put))
	r.Handle(http.MethodPost, ReloadPath, wrap(h.Reload))
}

// Get devolve a tabela ativa.
func (h *Handler) Get(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, fromSnapshot(h.rt.Snapshot()))
}

// Put substitui a tabela pelo corpo JSON.
func (h *Handler) Put(w http.ResponseWriter, r *http.Request) {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	var t Table
	if err := dec.Decode(&t); err != nil || dec.More() {
		writeError(w, invalid("corpo JSON inválido", err))
		return
	}
	if len(t.Profiles) == 0 {
		writeError(w, invalid("profiles não pode ser vazio", nil))
		return
	}
	h.apply(w, r, t.options(), "put")
}

// Reload recarrega da Source configurada.
func (h *Handler) Reload(w http.ResponseWriter, r *http.Request) {
	if h.opts.Source == nil {
		writeError(w, gwerrors.New("NOT_IMPLEMENTED", "nenhuma fonte de rotas configurada", http.StatusNotImplemented, jsonrpc.CodeInternalError))
		return
	}
	opts, err := h.opts.Source()
	if err != nil {
		h.log.ErrorContext(r.Context(), "routeadmin: falha ao ler a fonte de rotas", "err", err)
		writeError(w, gwerrors.Wrap(err, "ROUTES_SOURCE_ERROR", "falha ao ler a fonte de rotas", http.StatusInternalServerError, jsonrpc.CodeInternalError))
		return
	}
	h.apply(w, r, opts, "source")
}

func (h *Handler) apply(w http.ResponseWriter, r *http.Request, opts router.Options, origin string) {
	snap, err := h.rt.Reload(opts)
	if err != nil {
		writeError(w, invalid(err.Error(), err))
		return
	}
	keyID := ""
	if id, ok := auth.FromContext(r.Context()); ok {
		keyID = id.KeyID
	}
	h.log.InfoContext(r.Context(), "routeadmin: tabela de rotas recarregada", "version", snap.Version, "origin", origin, "profiles", len(snap.Profiles), "key_id", keyID)
	writeJSON(w, http.StatusOK, fromSnapshot(snap))
}

func (t Table) options() router.Options {
	o := router.Options{Policy: router.Policy(t.Policy), Profiles: make([]router.ModelProfile, len(t.Profiles))}
	for i, p := range t.Profiles {
		o.Profiles[i] = router.ModelProfile(p)
	}
	if t.Weights != nil {
		o.Weights = &router.Weights{Cost: t.Weights.Cost, Latency: t.Weights.Latency, Complexity: t.Weights.Complexity}
	}
	return o
}

func fromSnapshot(s router.Snapshot) Table {
	t := Table{Version: s.Version, LoadedAt: s.LoadedAt.UTC().Format(time.RFC3339), Policy: string(s.Policy),
		Weights: &Weights{Cost: s.Weights.Cost, Latency: s.Weights.Latency, Complexity: s.Weights.Complexity}, Profiles: make([]Profile, len(s.Profiles))}
	for i, p := range s.Profiles {
		t.Profiles[i] = Profile(p)
	}
	return t
}

func invalid(msg string, cause error) error {
	return gwerrors.Wrap(cmp.Or(cause, gwerrors.ErrInvalidPayload), "INVALID_ROUTES", msg, http.StatusBadRequest, jsonrpc.CodeInvalidParams)
}

func writeError(w http.ResponseWriter, err error) {
	code, msg := "INTERNAL_ERROR", "erro interno no gateway"
	var ge *gwerrors.GatewayError
	if errors.As(err, &ge) {
		code, msg = ge.Code, ge.Message
	}
	writeJSON(w, gwerrors.ToHTTPStatus(err), map[string]map[string]string{"error": {"code": code, "message": msg}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
