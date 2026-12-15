package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// SSEEvent representa um evento individual no protocolo Server-Sent Events (SSE).
type SSEEvent struct {
	ID    string      `json:"id,omitempty"`
	Event string      `json:"event,omitempty"`
	Data  interface{} `json:"data"`
	Retry int         `json:"retry,omitempty"`
}

// Format serializa o evento no padrão canônico SSE ("data: ...\n\n").
func (e *SSEEvent) Format() ([]byte, error) {
	var buf bytes.Buffer

	if e.ID != "" {
		fmt.Fprintf(&buf, "id: %s\n", e.ID)
	}
	if e.Event != "" {
		fmt.Fprintf(&buf, "event: %s\n", e.Event)
	}
	if e.Retry > 0 {
		fmt.Fprintf(&buf, "retry: %d\n", e.Retry)
	}

	dataBytes, err := json.Marshal(e.Data)
	if err != nil {
		return nil, fmt.Errorf("falha ao serializar SSE data: %w", err)
	}

	fmt.Fprintf(&buf, "data: %s\n\n", dataBytes)
	return buf.Bytes(), nil
}

// StreamChunk encapsula uma fração de texto recebida durante o streaming do LLM.
type StreamChunk struct {
	ID           string          `json:"id"`
	Model        string          `json:"model"`
	DeltaContent string          `json:"delta_content"`
	ToolCalls    []ToolCallDelta `json:"tool_calls,omitempty"`
	FinishReason string          `json:"finish_reason,omitempty"`
	IsLast       bool            `json:"is_last"`
	Usage        *Usage          `json:"usage,omitempty"`
}

// ToolCallDelta representa um fragmento incremental de tool_call no stream SSE da OpenRouter.
type ToolCallDelta struct {
	Index    int          `json:"index"`
	ID       string       `json:"id,omitempty"`
	Type     string       `json:"type,omitempty"`
	Function FunctionCall `json:"function,omitempty"`
}

// StreamToolCall modela o evento SSE "tool_call" emitido para o cliente do gateway.
type StreamToolCall struct {
	Index          int    `json:"index"`
	ID             string `json:"id"`
	Name           string `json:"name"`
	ArgumentsDelta string `json:"arguments_delta"`
}

// ProgressEvent modela o evento SSE "progress" emitido para o Studio TS.
type ProgressEvent struct {
	Stage      string  `json:"stage"`
	Status     string  `json:"status"`
	Message    string  `json:"message,omitempty"`
	Progress   float64 `json:"progress,omitempty"`
	DurationMs float64 `json:"duration_ms,omitempty"`
	TraceID    string  `json:"trace_id,omitempty"`
	SpanID     string  `json:"span_id,omitempty"`
}

// SpanEvent modela o evento SSE "span" com telemetria sanitizada de estágio.
type SpanEvent struct {
	TraceID    string            `json:"trace_id"`
	SpanID     string            `json:"span_id"`
	ParentID   string            `json:"parent_id,omitempty"`
	Name       string            `json:"name"`
	Status     string            `json:"status"`
	StartUnix  int64             `json:"start_unix_ms"`
	DurationMs float64           `json:"duration_ms"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// StreamMetadata modela o evento SSE "metadata" alinhado ao StreamMetadataSchema do Studio TS.
type StreamMetadata struct {
	TTFTMs           float64 `json:"ttft_ms"`
	TotalDurationMs  float64 `json:"total_duration_ms"`
	PromptTokens     int     `json:"prompt_tokens"`
	CompletionTokens int     `json:"completion_tokens"`
	TotalTokens      int     `json:"total_tokens"`
	Cached           bool    `json:"cached"`
	Model            string  `json:"model"`
}
