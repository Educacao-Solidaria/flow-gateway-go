# Arquitetura do Flow Gateway Go

O **flow-gateway-go** atua como plano de dados em tempo real do ecossistema Educação Solidária, orquestrando autenticação, cache semântico (`semantic-cache-rs` via IPC UDS `SCIP` v1), recuperação híbrida (`brain-router-py` via HTTP), roteamento com fallback (`OpenRouter`), servidor MCP (`JSON-RPC 2.0` sobre WebSocket) e observabilidade OpenTelemetry + Prometheus.

## 1. Fluxo Completo de Requisição (`POST /v1/chat/completions`)

O pacote `internal/workflow` compõe `internal/cachepipeline`, `internal/ragadapter`, `internal/pipeline`, `internal/tooluse`, `internal/fallback` e `internal/postprocess` sobre `internal/openaiapi` e `internal/sse`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Studio TS / Cliente
    participant MW as internal/middleware + auth
    participant WF as internal/workflow
    participant CP as internal/cachepipeline
    participant RAG as internal/ragadapter
    participant FB as internal/fallback
    participant OR as OpenRouter API
    participant PP as internal/postprocess

    C->>MW: POST /v1/chat/completions (Bearer, traceparent, X-Request-Id)
    MW->>WF: Contexto validado (SpanContext + TenantID)
    WF->>CP: PreInterceptor (cache.lookup)
    alt Cache Hit
        CP-->>C: Resposta imediata ou SSE chunk (CacheStatus=HIT)
    else Cache Miss ou Bypass
        WF->>RAG: PreInterceptor (rag.search -> brain-router-py)
        RAG-->>WF: Chunks injetados via internal/contextinject
        WF->>FB: StreamChatCompletion / CreateChatCompletion (openrouter.chat)
        FB->>OR: POST /chat/completions (internal/httpclient + WrapTransport)
        OR-->>FB: Stream SSE + Usage final (include_usage)
        FB-->>C: Chunks SSE via internal/sse + internal/ssemux
        WF->>PP: PostInterceptor (TokenReport real -> Prometheus)
        WF->>CP: Gravação assíncrona via internal/cachewriter
    end
```

## 2. Protocolo IPC UDS (`SCIP` v1) e Contratos RAG/MCP

A comunicação com o `semantic-cache-rs` ocorre por Unix Domain Socket (`internal/ipc` + `internal/udscache`), usando framing binário `SCIP` v1 (magic `SCIP`, versão `1`, flags, `Kind` e payload), eliminando overhead de HTTP no caminho quente. O `internal/raghttp` consulta o `brain-router-py` com circuit breaker (`internal/circuitbreaker`) e propagação W3C. O servidor MCP (`internal/mcp` + `internal/mcpws`) atende `/mcp/ws` com subprotocolo `mcp` e extrai `_meta.traceparent`/`_meta.request_id`.

```mermaid
sequenceDiagram
    autonumber
    participant GW as flow-gateway-go
    participant UDS as internal/udscache (SCIP v1)
    participant RAG as internal/raghttp
    participant MCP as internal/mcpws + internal/mcp

    GW->>UDS: Frame SCIP v1 Lookup (embedding/prompt, threshold)
    UDS-->>GW: Cache Hit/Miss + score + latency_micros
    GW->>RAG: POST /api/v1/search (traceparent, X-Request-Id, tenant_id)
    RAG-->>GW: SearchResult + X-Search-Degraded
    GW->>MCP: WS /mcp/ws (JSON-RPC 2.0 + params._meta)
    MCP-->>GW: Response / notifications/progress / notifications/llm_chunk
```

## 3. Observabilidade Fase 4, Telemetry Bridge e SLAs

A Fase 4 unifica rastreamento distribuído (`internal/tracing`), bridge SSE em tempo real (`internal/telemetrybridge`), exportação OTLP/gRPC em protobuf (`internal/otlpgrpc`), feedback de UI (`internal/uifeedback`), detecção de violação de SLA (`internal/slaalerts`: `TTFT > 800 ms` e `error_rate > 1%`) e logs estruturados de avaliação (`internal/evallog` com `prompt_hash` SHA-256).

```mermaid
sequenceDiagram
    autonumber
    participant WF as internal/workflow
    participant TR as internal/tracing (Provider)
    participant BR as internal/telemetrybridge
    participant OTLP as internal/otlpgrpc (Jaeger/Tempo)
    participant UI as Studio TS (/telemetry/spans)
    participant SLA as internal/slaalerts + evallog

    WF->>TR: Start/End spans (workflow, cache.lookup, rag.search, openrouter.chat)
    TR->>BR: ExportSpans (RecordedSpan sanitizado)
    BR->>UI: SSE event: span (?trace_id=...)
    BR->>OTLP: POST /opentelemetry.proto.collector.trace.v1.TraceService/Export
    WF->>SLA: ObserveTTFT / LLMRequest / Record (sem prompts ou segredos)
```

## 4. Segurança, Autenticação, Sessão e Hot-Reload

- **Autenticação e Escopos (`internal/auth`, `internal/ratelimit`)**: Bearer tokens validados por tenant com escopos (`chat:write`, `admin:routes`) e rate limiting por chave/tenant.
- **Privacidade e Sanitização (`internal/sanitizer`, `internal/tracing`, `internal/evallog`)**: PII e chaves (`prompt`, `api_key`, `authorization`, `secret`, `embedding`) são redigidos (`[REDACTED]`) antes de logs, spans e eventos SSE; `test/security` audita exceções `#nosec`.
- **Sessão e Cancelamento (`internal/session`, `internal/cancellation`)**: janela de contexto ajustada por estimativa de tokens e propagação imediata de cancelamento até o upstream.
- **Roteamento Dinâmico (`internal/router`, `internal/routeadmin`)**: `GET/PUT /admin/routes` e `POST /admin/routes/reload` realizam troca atômica da tabela de modelos sem interromper requisições em voo.
- **Servidor Base (`internal/server`)**: expõe `/livez`, `/healthz` e `/metrics` (Basic Auth), além de `pprof` administrativo isolado em loopback.
