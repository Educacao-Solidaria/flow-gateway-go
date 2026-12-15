package tracing

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMCPParamsInjectAndExtract(t *testing.T) {
	sc := New()
	sc.State = "edu=1"
	ctx := WithContext(context.Background(), sc)

	raw, err := InjectMCPParams(ctx, json.RawMessage(`{"name":"echo","arguments":{"x":1},"_meta":{"caller":"studio"}}`), "req-123")
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))
	assert.Equal(t, "echo", decoded["name"])
	meta := decoded["_meta"].(map[string]any)
	assert.Equal(t, "studio", meta["caller"])
	assert.Equal(t, "req-123", meta["request_id"])

	got, ok := ExtractMCPParams(raw)
	require.True(t, ok)
	assert.Equal(t, sc.TraceID, got.TraceID)
	assert.NotEqual(t, sc.SpanID, got.SpanID)
	assert.Equal(t, "edu=1", got.State)
	assert.Equal(t, "req-123", ExtractMCPRequestID(raw))
}

func TestMCPParamsValidationRejectsMalformed(t *testing.T) {
	_, ok := ExtractMCPParams(json.RawMessage(`{"_meta":{"traceparent":"invalid"}}`))
	assert.False(t, ok)
	_, ok = ExtractMCPParams(json.RawMessage(`not-json`))
	assert.False(t, ok)
	assert.Empty(t, ExtractMCPRequestID(json.RawMessage(`{"_meta":{"request_id":"bad id with spaces"}}`)))
	assert.Empty(t, ExtractMCPRequestID(json.RawMessage(`{"_meta":{"request_id":"ok\nnewline"}}`)))
	assert.Equal(t, "ok-1.2:3_4", ExtractMCPRequestID(json.RawMessage(`{"_meta":{"request_id":"ok-1.2:3_4"}}`)))
}
