# Guia de Configuração de Produção e Tuning de Variáveis

Este guia consolida as variáveis de ambiente reais do **flow-gateway-go** (`FLOW_<SEÇÃO>_<CHAVE>`, definidas em `internal/config`), ajustes do runtime Go (`GOMAXPROCS`/`GOMEMLIMIT`), perfis de carga (pequena, média e alta) e checklist operacional de produção.

## Precedência de Configuração

Da maior para a menor: **flags CLI** > **variáveis de ambiente (`FLOW_*`)** > **`.env`** > **arquivo YAML** > **padrões (`defaults`)**. Segredos (`FLOW_OPENROUTER_API_KEY`, `FLOW_SERVER_METRICS_PASSWORD`) não possuem flag CLI para evitar exposição em `ps` e histórico de shell.

## Variáveis de Ambiente e Padrões

| Variável | Padrão | Descrição e Recomendação de Produção |
|---|---|---|
| `FLOW_ENV` | `development` | Use `production` em produção |
| `FLOW_SERVER_ADDR` | `:8080` | Endereço HTTP de escuta |
| `FLOW_SERVER_READ_TIMEOUT` | `15s` | Prazo de leitura de cabeçalho/corpo |
| `FLOW_SERVER_WRITE_TIMEOUT` | `0s` | Manter `0s` para não cortar streams SSE longos |
| `FLOW_SERVER_SHUTDOWN_TIMEOUT` | `15s` | Janela de drenagem graciosa (`SIGTERM`) |
| `FLOW_SERVER_HEALTH_TIMEOUT` | `2s` | Timeout por rodada de probes em `/healthz` |
| `FLOW_SERVER_TRUSTED_PROXIES` | `""` | CIDRs/IPs confiáveis (separados por vírgula) para `X-Request-Id` e `traceparent` |
| `FLOW_SERVER_METRICS_USERNAME` | `""` | Usuário Basic Auth para `GET /metrics` (vazio = rota 404) |
| `FLOW_SERVER_METRICS_PASSWORD` | `""` | Senha Basic Auth para `GET /metrics` |
| `FLOW_SERVER_PPROF_ENABLED` | `false` | Habilita listener isolado de `pprof` |
| `FLOW_SERVER_PPROF_ADDR` | `127.0.0.1:6060` | Manter em loopback em produção |
| `FLOW_LOG_LEVEL` | `info` | `info` ou `warn` sob alta carga |
| `FLOW_LOG_FORMAT` | `json` | Manter `json` para ingestão estruturada |
| `FLOW_OPENROUTER_BASE_URL` | `https://openrouter.ai/api/v1` | Endpoint base do provedor OpenRouter |
| `FLOW_OPENROUTER_API_KEY` | `""` | Chave Bearer da OpenRouter (obrigatória em produção) |
| `FLOW_OPENROUTER_DIAL_TIMEOUT` | `5s` | Timeout de conexão TCP |
| `FLOW_OPENROUTER_TLS_HANDSHAKE_TIMEOUT` | `10s` | Timeout de handshake TLS |
| `FLOW_OPENROUTER_RESPONSE_HEADER_TIMEOUT` | `60s` (`1m0s`) | Cobre fila/cold-start do provedor antes do 1º token |
| `FLOW_OPENROUTER_IDLE_CONN_TIMEOUT` | `90s` | Tempo máximo de reuso de conexões keep-alive |
| `FLOW_OPENROUTER_TCP_KEEP_ALIVE` | `30s` | Intervalo de keep-alive TCP |
| `FLOW_OPENROUTER_MAX_IDLE_CONNS_PER_HOST` | `64` | Pool HTTP/2 keep-alive (padrão Go seria 2) |
| `FLOW_OPENROUTER_MAX_CONNS_PER_HOST` | `0` | `0` = sem teto; limitar se upstream impuser teto rígido |
| `FLOW_CACHE_SOCKET_PATH` | `/tmp/semantic-cache.sock` | Socket UDS do `semantic-cache-rs` (`SCIP` v1) |
| `FLOW_CACHE_SOCKET_OWNER_UID` | `-1` | UID esperado do dono do socket (`-1` = UID do gateway) |

## Runtime Go e Sub-sistemas

- **`GOMAXPROCS`**: em containers com quota de CPU (`cfs_quota`), alinhe ao limite de vCPUs (ou deixe o Go 1.25+ / `automaxprocs` ajustar).
- **`GOMEMLIMIT`**: defina para ~80–85% do `memory.limit` do container (ex.: `GOMEMLIMIT=1700MiB` em pod de 2 GiB) para evitar OOM kills mantendo GC suave.
- **Cache Semântico (`SCIP` v1) & RAG**: limiar padrão `0.85`; circuit breaker RAG abre após 5 falhas (`OpenTimeout = 10s`).
- **Observabilidade & SLAs**: `slaalerts` monitora `TTFT > 800 ms` (p95) e `error_rate > 1%` (`MinSamples = 20`); `evallog` usa fila limitada (`128`); `telemetrybridge` usa buffer de `32` eventos por assinante SSE.

## Perfis de Carga

| Parâmetro | Carga Pequena (< 100 RPS) | Carga Média (100–1k RPS) | Carga Alta (> 1k RPS / SSE intenso) |
|---|---|---|---|
| `GOMEMLIMIT` | `400MiB` | `1700MiB` | `3400MiB` |
| `FLOW_OPENROUTER_MAX_IDLE_CONNS_PER_HOST` | `32` | `64` | `256` |
| `FLOW_OPENROUTER_MAX_CONNS_PER_HOST` | `0` | `256` | `1024` |
| `FLOW_SERVER_SHUTDOWN_TIMEOUT` | `15s` | `30s` | `45s` |
| `FLOW_LOG_LEVEL` | `info` | `info` | `warn` |

## Checklist Operacional

1. Definir `FLOW_ENV=production`, `FLOW_OPENROUTER_API_KEY` e `FLOW_SERVER_METRICS_USERNAME`/`PASSWORD`.
2. Configurar `FLOW_SERVER_TRUSTED_PROXIES` com os CIDRs exatos do ingress/proxy reverso.
3. Verificar permissões e UID do socket `FLOW_CACHE_SOCKET_PATH` (`SCIP` v1).
4. Manter `FLOW_SERVER_WRITE_TIMEOUT=0s` e `FLOW_SERVER_PPROF_ENABLED=false` (ou loopback).
5. Validar `/livez`, `/healthz`, `/metrics` (Basic Auth) e alertas `TTFT > 800ms` / `error_rate > 1%`.
