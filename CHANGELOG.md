# Changelog

Todas as mudanças notáveis do **flow-gateway-go** estão documentadas neste arquivo.
O formato segue [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/) e este projeto adere ao [Versionamento Semântico](https://semver.org/lang/pt-BR/).

## [1.0.0] - 2026-12-15

Marco de fechamento dos **100 PRs** (Fases 1 a 5) do `flow-gateway-go`.

### Adicionado

- **Fase 1 — Fundação, CI/CD e Contratos**:
  - Configuração tipada (`internal/config`), logger estruturado com redação de segredos (`internal/logger`), autenticação Bearer com escopos e isolamento de tenant (`internal/auth`), servidor HTTP base (`internal/server` com `/livez`, `/healthz`, `/metrics` e `pprof` em loopback) e métricas Prometheus (`internal/metrics`).
- **Fase 2 — Core Engine e Protocolo MCP**:
  - Roteamento dinâmico e recarregamento atômico (`internal/router`, `internal/routeadmin` em `/admin/routes`), fallback multi-modelo (`internal/fallback`), circuit breaker (`internal/circuitbreaker`), rate limiting (`internal/ratelimit`), pipeline extensível (`internal/pipeline`) e servidor MCP JSON-RPC 2.0 sobre WebSocket (`internal/mcp`, `internal/mcpws` em `/mcp/ws`).
- **Fase 3 — Adaptadores, Conectores e Streaming**:
  - Cliente IPC UDS binário `SCIP` v1 (`internal/ipc`, `internal/udscache`), adaptador e cliente HTTP RAG (`internal/ragadapter`, `internal/raghttp`), cache semântico pré-LLM com gravação assíncrona (`internal/cachepipeline`, `internal/cachewriter`), streaming SSE zero-alloc (`internal/sse`, `internal/ssemux`), API compatível OpenAI (`internal/openaiapi`), contabilização exata de tokens em stream (`internal/postprocess`) e feedback de UI (`internal/uifeedback`).
- **Fase 4 — Observabilidade OTel, SLAs e Validação**:
  - Provider OpenTelemetry stdlib-only e propagação W3C/MCP (`internal/tracing`, `internal/httpclient`), bridge SSE de telemetria (`internal/telemetrybridge` em `/telemetry/spans`), exportador OTLP/gRPC protobuf (`internal/otlpgrpc`), detector de violações de SLA (`internal/slaalerts`: `TTFT > 800 ms`, `error_rate > 1%`), gravador de logs de avaliação (`internal/evallog`) e suíte ponta a ponta (`test/observability`).
- **Fase 5 — Documentação e Release v1.0.0**:
  - Especificação OpenAPI 3.1 (`docs/openapi.yaml`), documentação arquitetural com diagramas Mermaid (`docs/architecture.md`), guias de integração (`docs/guides/client-integration.md`) e tuning de produção (`docs/guides/production-tuning.md`), e notas de release `v1.0.0` (`docs/releases/v1.0.0.md`).
