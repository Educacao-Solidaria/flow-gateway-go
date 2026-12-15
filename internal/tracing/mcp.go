package tracing

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"strings"
)

// ExtractMCPParams lê _meta.traceparent e _meta.tracestate de params JSON-RPC.
// Valores ausentes ou inválidos retornam (SpanContext{}, false).
func ExtractMCPParams(params json.RawMessage) (SpanContext, bool) {
	meta := readMeta(params)
	if len(meta) == 0 {
		return SpanContext{}, false
	}
	tp, _ := meta[TraceparentHeader].(string)
	if tp == "" {
		return SpanContext{}, false
	}
	h := make(http.Header, 2)
	h.Set(TraceparentHeader, tp)
	if ts, ok := meta[TracestateHeader].(string); ok && ts != "" {
		h.Set(TracestateHeader, ts)
	}
	tid, flags, ok := parseParent(tp)
	if !ok {
		return SpanContext{}, false
	}
	sc := SpanContext{TraceID: tid, Sampled: flags&1 != 0, State: parseState(h.Values(TracestateHeader))}
	randomID(sc.SpanID[:])
	return sc, true
}

// ExtractMCPRequestID lê e valida _meta.request_id ([A-Za-z0-9._:-]{1,128}).
func ExtractMCPRequestID(params json.RawMessage) string {
	id, _ := readMeta(params)["request_id"].(string)
	id = strings.TrimSpace(id)
	if id == "" || len(id) > 128 {
		return ""
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == ':' || c == '-'
		if !ok {
			return ""
		}
	}
	return id
}

// InjectMCPParams injeta _meta.traceparent, _meta.tracestate (se houver) e
// _meta.request_id opcional em um objeto JSON params preservando campos existentes.
func InjectMCPParams(ctx context.Context, params json.RawMessage, requestID string) (json.RawMessage, error) {
	_, hasTrace := FromContext(ctx)
	if !hasTrace && requestID == "" {
		return params, nil
	}
	obj := make(map[string]any)
	if trimmed := bytes.TrimSpace(params); len(trimmed) > 0 {
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return nil, err
		}
	}
	meta := make(map[string]any)
	if existing, ok := obj["_meta"].(map[string]any); ok {
		maps.Copy(meta, existing)
	}
	if hasTrace {
		h := make(http.Header, 2)
		Inject(ctx, h)
		if tp := h.Get(TraceparentHeader); tp != "" {
			meta[TraceparentHeader] = tp
		}
		if ts := h.Get(TracestateHeader); ts != "" {
			meta[TracestateHeader] = ts
		}
	}
	if requestID != "" {
		meta["request_id"] = requestID
	}
	obj["_meta"] = meta
	return json.Marshal(obj)
}

func readMeta(params json.RawMessage) map[string]any {
	trimmed := bytes.TrimSpace(params)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil
	}
	var obj struct {
		Meta map[string]any `json:"_meta"`
	}
	if json.Unmarshal(trimmed, &obj) != nil {
		return nil
	}
	return obj.Meta
}
