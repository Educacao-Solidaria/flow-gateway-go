package mcp

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpws"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
)

const (
	// ProtocolVersion20241105 é a revisão anterior do MCP aceita na negociação.
	ProtocolVersion20241105 = "2024-11-05"
	maxSessions             = 10000
)

// SupportedProtocolVersions lista as versões MCP aceitas em ordem de preferência.
var SupportedProtocolVersions = []string{DefaultProtocolVersion, ProtocolVersion20241105}

type SessionPhase uint8

const (
	PhaseUninitialized SessionPhase = iota
	PhaseInitializing
	PhaseInitialized
)

type (
	Implementation struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	}
	RootsCapability struct {
		ListChanged bool `json:"listChanged,omitempty"`
	}
	ListCapability struct {
		ListChanged bool `json:"listChanged,omitempty"`
	}
	ResourcesCapability struct {
		Subscribe   bool `json:"subscribe,omitempty"`
		ListChanged bool `json:"listChanged,omitempty"`
	}
	ClientCapabilities struct {
		Roots        *RootsCapability `json:"roots,omitempty"`
		Sampling     map[string]any   `json:"sampling,omitempty"`
		Elicitation  map[string]any   `json:"elicitation,omitempty"`
		Experimental map[string]any   `json:"experimental,omitempty"`
	}
	ServerCapabilities struct {
		Tools        *ListCapability      `json:"tools,omitempty"`
		Resources    *ResourcesCapability `json:"resources,omitempty"`
		Prompts      *ListCapability      `json:"prompts,omitempty"`
		Logging      map[string]any       `json:"logging,omitempty"`
		Experimental map[string]any       `json:"experimental,omitempty"`
	}
	InitializeParams struct {
		ProtocolVersion *string            `json:"protocolVersion,omitempty"`
		Capabilities    ClientCapabilities `json:"capabilities,omitempty"`
		ClientInfo      *Implementation    `json:"clientInfo,omitempty"`
	}
	InitializeResult struct {
		ProtocolVersion string             `json:"protocolVersion"`
		Capabilities    ServerCapabilities `json:"capabilities"`
		ServerInfo      Implementation     `json:"serverInfo"`
		Instructions    string             `json:"instructions,omitempty"`
	}
	Session struct {
		Phase                  SessionPhase
		ProtocolVersion        string
		ClientRequestedVersion string
		ClientInfo             *Implementation
		ClientCapabilities     ClientCapabilities
		ServerCapabilities     ServerCapabilities
		InitializedAt          time.Time
		bound                  bool
	}
	defaultSessionKey struct{}
	sessionStore      struct {
		mu   sync.RWMutex
		byID map[any]*Session
	}
)

// DefaultCapabilities devolve as capacidades padrão anunciadas pelo gateway.
func DefaultCapabilities() ServerCapabilities {
	return ServerCapabilities{
		Tools:     &ListCapability{ListChanged: true},
		Resources: &ResourcesCapability{ListChanged: true},
		Prompts:   &ListCapability{ListChanged: true},
		Logging:   map[string]any{},
	}
}

func (c ServerCapabilities) clone() ServerCapabilities {
	out := ServerCapabilities{Logging: maps.Clone(c.Logging), Experimental: maps.Clone(c.Experimental)}
	if c.Tools != nil {
		t := *c.Tools
		out.Tools = &t
	}
	if c.Resources != nil {
		r := *c.Resources
		out.Resources = &r
	}
	if c.Prompts != nil {
		p := *c.Prompts
		out.Prompts = &p
	}
	return out
}

func (s Session) clone() Session {
	s.ServerCapabilities = s.ServerCapabilities.clone()
	if s.ClientInfo != nil {
		ci := *s.ClientInfo
		s.ClientInfo = &ci
	}
	if s.ClientCapabilities.Roots != nil {
		rc := *s.ClientCapabilities.Roots
		s.ClientCapabilities.Roots = &rc
	}
	s.ClientCapabilities.Sampling = maps.Clone(s.ClientCapabilities.Sampling)
	s.ClientCapabilities.Elicitation = maps.Clone(s.ClientCapabilities.Elicitation)
	s.ClientCapabilities.Experimental = maps.Clone(s.ClientCapabilities.Experimental)
	return s
}

func normalizeSupported(defaultVer string, list []string) []string {
	out := []string{defaultVer}
	src := list
	if len(src) == 0 {
		src = SupportedProtocolVersions
	}
	for _, v := range src {
		if v = strings.TrimSpace(v); v != "" && !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

// NegotiateVersion seleciona a versão do protocolo segundo a spec do MCP:
// devolve a versão pedida quando suportada ou a mais recente do servidor
// (recusando com -32602 se strict for verdadeiro).
func NegotiateVersion(requested string, supported []string, strict bool) (string, error) {
	if len(supported) == 0 {
		supported = SupportedProtocolVersions
	}
	req := strings.TrimSpace(requested)
	if req == "" {
		if strict {
			return "", &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "protocolVersion é obrigatório", Data: map[string]any{"supported": supported}}
		}
		return supported[0], nil
	}
	if slices.Contains(supported, req) {
		return req, nil
	}
	if strict {
		return "", &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "versão de protocolo MCP não suportada", Data: map[string]any{"requested": req, "supported": supported}}
	}
	return supported[0], nil
}

func sessionKey(peer mcpws.Peer) any {
	if peer == nil {
		return defaultSessionKey{}
	}
	if t := reflect.TypeOf(peer); t != nil && t.Comparable() {
		return peer
	}
	return defaultSessionKey{}
}

func (d *Dispatcher) Session(peer mcpws.Peer) (Session, bool) {
	d.sessions.mu.RLock()
	defer d.sessions.mu.RUnlock()
	s, ok := d.sessions.byID[sessionKey(peer)]
	if !ok {
		return Session{}, false
	}
	return s.clone(), true
}

func (d *Dispatcher) RemoveSession(peer mcpws.Peer) {
	d.sessions.mu.Lock()
	delete(d.sessions.byID, sessionKey(peer))
	d.sessions.mu.Unlock()
}

func (d *Dispatcher) checkHandshake(peer mcpws.Peer, req *jsonrpc.Request) bool {
	if !d.opts.RequireHandshake {
		return true
	}
	switch req.Method {
	case MethodInitialize, MethodPing, MethodNotificationInitialized:
		return true
	}
	s, ok := d.Session(peer)
	return ok && s.Phase == PhaseInitialized
}

func (d *Dispatcher) handleInitialize(ctx context.Context, raw json.RawMessage) (any, error) {
	var p InitializeParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	if p.ClientInfo != nil && len(p.ClientInfo.Name) > 256 {
		return nil, rpcErr(jsonrpc.CodeInvalidParams, "clientInfo.name excede o limite")
	}
	reqVer := ""
	if p.ProtocolVersion != nil {
		if strings.TrimSpace(*p.ProtocolVersion) == "" {
			return nil, rpcErr(jsonrpc.CodeInvalidParams, "protocolVersion não pode ser vazio")
		}
		reqVer = *p.ProtocolVersion
	}
	negotiated, err := NegotiateVersion(reqVer, d.opts.SupportedVersions, d.opts.StrictProtocolVersion)
	if err != nil {
		return nil, err
	}
	peer, _ := PeerFromContext(ctx)
	key := sessionKey(peer)
	caps := d.opts.Capabilities.clone()

	d.sessions.mu.Lock()
	cur := d.sessions.byID[key]
	if cur != nil && cur.Phase == PhaseInitialized && (peer != nil || d.opts.RequireHandshake) {
		d.sessions.mu.Unlock()
		return nil, rpcErr(jsonrpc.CodeInvalidRequest, "sessão MCP já inicializada")
	}
	if cur == nil && len(d.sessions.byID) >= maxSessions {
		d.sessions.mu.Unlock()
		return nil, rpcErr(jsonrpc.CodeInternalError, "limite de sessões MCP atingido")
	}
	sess := &Session{
		Phase: PhaseInitializing, ProtocolVersion: negotiated, ClientRequestedVersion: reqVer,
		ClientInfo: p.ClientInfo, ClientCapabilities: p.Capabilities, ServerCapabilities: caps,
		bound: cur != nil && cur.bound,
	}
	if peer != nil && ctx != nil && !sess.bound {
		sess.bound = true
		context.AfterFunc(ctx, func() { d.RemoveSession(peer) })
	}
	d.sessions.byID[key] = sess
	d.sessions.mu.Unlock()

	return InitializeResult{
		ProtocolVersion: negotiated,
		Capabilities:    caps,
		ServerInfo:      Implementation{Name: d.opts.ServerName, Version: d.opts.ServerVersion},
		Instructions:    d.opts.Instructions,
	}, nil
}

func (d *Dispatcher) handleInitialized(ctx context.Context, raw json.RawMessage) (any, error) {
	if err := decodeParams(raw, new(map[string]any)); err != nil {
		return nil, err
	}
	peer, _ := PeerFromContext(ctx)
	d.sessions.mu.Lock()
	if s := d.sessions.byID[sessionKey(peer)]; s != nil && s.Phase == PhaseInitializing {
		s.Phase = PhaseInitialized
		s.InitializedAt = time.Now()
	}
	d.sessions.mu.Unlock()
	return nil, nil
}
