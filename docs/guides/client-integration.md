# Guia de Integração para Clientes Externos

Este guia mostra como integrar aplicações externas (`curl`, `Python` e `TypeScript`) ao **flow-gateway-go**, cobrindo autenticação, execução síncrona e streaming SSE, propagação de tracing W3C, controle de cache, rate limit (`429` / `Retry-After`) e tratamento de erros. Veja também a [especificação OpenAPI 3.1](../openapi.yaml).

## Autenticação e Cabeçalhos

| Cabeçalho | Uso |
|---|---|
| `Authorization: Bearer <FLOW_API_KEY>` | Obrigatório quando autenticação estiver ativa (`chat:write`, `admin:routes`) |
| `Content-Type: application/json` | Obrigatório em `POST /v1/chat/completions` |
| `X-Request-Id` | Correlação opcional (`[A-Za-z0-9._:-]{1,128}`) |
| `traceparent` / `tracestate` | Trace context W3C (`00-<32hex>-<16hex>-01`) |
| `Cache-Control` | `no-cache` (ignora lookup) ou `no-store` (não grava no cache) |
| `X-Cache-Threshold` | Limiar semântico na requisição (`0.0` a `1.0`) |

## 1. `curl` (Síncrono, SSE e Health)

```bash
# Probes de saúde
curl -fsS http://localhost:8080/livez
curl -fsS http://localhost:8080/healthz

# Chamada síncrona com correlação W3C
curl -sS -X POST http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer ${FLOW_API_KEY}" \
  -H "Content-Type: application/json" \
  -H "X-Request-Id: req-curl-01" \
  -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
  -d '{"model":"deepseek/deepseek-chat","messages":[{"role":"user","content":"Explique frações."}]}'

# Streaming SSE com contagem exata de tokens (stream_options.include_usage)
curl -N -sS -X POST http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer ${FLOW_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek/deepseek-chat","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Olá!"}]}'
```

## 2. Python (`httpx` + Retry em `429` + SSE)

```python
import json, os, time
import httpx

GATEWAY = os.getenv("FLOW_GATEWAY_URL", "http://localhost:8080")
API_KEY = os.environ["FLOW_API_KEY"]

def chat_with_retry(prompt: str, traceparent: str | None = None) -> dict:
    headers = {"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"}
    if traceparent:
        headers["traceparent"] = traceparent
    payload = {"model": "deepseek/deepseek-chat", "messages": [{"role": "user", "content": prompt}]}
    for attempt in range(3):
        resp = httpx.post(f"{GATEWAY}/v1/chat/completions", headers=headers, json=payload, timeout=30.0)
        if resp.status_code == 429 and attempt < 2:
            time.sleep(float(resp.headers.get("Retry-After", "1")))
            continue
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError("rate limit excedido")

def stream_chat(prompt: str) -> None:
    headers = {"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"}
    payload = {
        "model": "deepseek/deepseek-chat",
        "stream": True,
        "stream_options": {"include_usage": True},
        "messages": [{"role": "user", "content": prompt}],
    }
    with httpx.stream("POST", f"{GATEWAY}/v1/chat/completions", headers=headers, json=payload, timeout=60.0) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if not line.startswith("data: "):
                continue
            data = line[6:]
            if data == "[DONE]":
                break
            chunk = json.loads(data)
            delta = (chunk.get("choices") or [{}])[0].get("delta", {}).get("content", "")
            if delta:
                print(delta, end="", flush=True)
```

## 3. TypeScript (`fetch` + SSE + Tratamento de Erros)

```ts
export async function streamChat(baseUrl: string, apiKey: string, prompt: string, traceparent?: string) {
  const headers: Record<string, string> = {
    Authorization: `Bearer ${apiKey}`,
    "Content-Type": "application/json",
  };
  if (traceparent) headers.traceparent = traceparent;

  const res = await fetch(`${baseUrl}/v1/chat/completions`, {
    method: "POST",
    headers,
    body: JSON.stringify({
      model: "deepseek/deepseek-chat",
      stream: true,
      stream_options: { include_usage: true },
      messages: [{ role: "user", content: prompt }],
    }),
  });
  if (res.status === 429) {
    const retryAfter = Number(res.headers.get("Retry-After") ?? "1");
    throw new Error(`Rate limit (429): aguarde ${retryAfter}s`);
  }
  if (!res.ok || !res.body) {
    const err = await res.json().catch(() => ({}));
    throw new Error(err?.error?.message ?? `Erro HTTP ${res.status}`);
  }
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    process.stdout.write(decoder.decode(value, { stream: true }));
  }
}
```

## Tratamento de Erros

| Status | Significado | Ação recomendada |
|---|---|---|
| `400` | Payload ou `X-Cache-Threshold` inválido | Corrigir requisição (não repetir) |
| `401` / `403` | Token ausente/inválido ou escopo insuficiente | Verificar `FLOW_API_KEY` |
| `429` | Rate limit por chave/tenant | Respeitar `Retry-After` com backoff |
| `502` / `503` | Falha upstream ou dependência indisponível | Retry com backoff exponencial |
