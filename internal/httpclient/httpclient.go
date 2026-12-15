// Package httpclient monta o cliente HTTP do upstream (OpenRouter): um pool de
// conexões keep-alive reaproveitadas entre chamadas, com prazo em cada fase.
package httpclient

import (
	"cmp"
	"net"
	"net/http"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/config"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/logger"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/tracing"
)

// New devolve o *http.Client do upstream; crie um por processo, porque o pool
// mora no Transport dele.
//
// Não há Client.Timeout de propósito: ele conta até o fim do corpo e cortaria
// no meio um stream SSE longo. Cada fase tem o próprio prazo (conectar, TLS,
// esperar os cabeçalhos), e a duração total de uma chamada fica com o ctx da
// requisição (http.NewRequestWithContext; a janela do resilience.Fallback).
func New(cfg config.OpenRouterConfig) *http.Client {
	dialer := &net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: cfg.TCPKeepAlive}
	base := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true, // com DialContext próprio, o HTTP/2 só vem se pedido
		TLSHandshakeTimeout:   cfg.TLSHandshakeTimeout,
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
		ExpectContinueTimeout: time.Second,
		IdleConnTimeout:       cfg.IdleConnTimeout,
		MaxIdleConns:          cfg.MaxIdleConnsPerHost, // um upstream só: o total acompanha o por host
		MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
		MaxConnsPerHost:       cfg.MaxConnsPerHost,
	}
	return &http.Client{Transport: WrapTransport(base)}
}

// WrapTransport envolve base propagando traceparent, tracestate e X-Request-Id
// do contexto em toda requisição HTTP de saída sem mutar a requisição original.
func WrapTransport(base http.RoundTripper) http.RoundTripper {
	base = cmp.Or(base, http.DefaultTransport)
	return propagationTransport{base: base}
}

type propagationTransport struct{ base http.RoundTripper }

func (t propagationTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx := r.Context()
	req := r.Clone(ctx)
	if req.Header.Get(tracing.TraceparentHeader) == "" {
		tracing.Inject(ctx, req.Header)
	}
	if req.Header.Get("X-Request-Id") == "" {
		if id := logger.TraceID(ctx); id != "" {
			req.Header.Set("X-Request-Id", id)
		}
	}
	return t.base.RoundTrip(req)
}

func (t propagationTransport) CloseIdleConnections() {
	if c, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}
