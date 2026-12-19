package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/config"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/httpclient"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

const (
	chatPath         = "/v1/chat/completions"
	maxChatBodyBytes = 2 << 20
	maxSSELineBytes  = 1 << 20
)

type chatRequest struct {
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	Stream      *bool         `json:"stream,omitempty"`
	Temperature *float64      `json:"temperature,omitempty"`
	MaxTokens   *int          `json:"max_tokens,omitempty"`
}

type chatMessage struct {
	Role       string `json:"role"`
	Content    string `json:"content"`
	ToolCallID string `json:"tool_call_id,omitempty"`
}

type upstreamChatPayload struct {
	Model         string        `json:"model"`
	Messages      []chatMessage `json:"messages"`
	Stream        bool          `json:"stream"`
	StreamOptions struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	Temperature *float64 `json:"temperature,omitempty"`
	MaxTokens   *int     `json:"max_tokens,omitempty"`
}

func newChatHandler(cfg config.OpenRouterConfig, log *slog.Logger) http.Handler {
	client := httpclient.New(cfg)
	endpoint := strings.TrimRight(cfg.BaseURL, "/") + "/chat/completions"

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		r.Body = http.MaxBytesReader(w, r.Body, maxChatBodyBytes)
		defer r.Body.Close()

		var req chatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_JSON", "corpo JSON inválido")
			return
		}
		req.Model = strings.TrimSpace(req.Model)
		if req.Model == "" || len(req.Messages) == 0 {
			writeJSONError(w, http.StatusBadRequest, "INVALID_REQUEST", "model e messages são obrigatórios")
			return
		}
		if strings.TrimSpace(cfg.APIKey) == "" {
			writeJSONError(w, http.StatusServiceUnavailable, "MISSING_API_KEY", "FLOW_OPENROUTER_API_KEY não configurada no servidor")
			return
		}

		payload := upstreamChatPayload{
			Model:       req.Model,
			Messages:    req.Messages,
			Stream:      true,
			Temperature: req.Temperature,
			MaxTokens:   req.MaxTokens,
		}
		payload.StreamOptions.IncludeUsage = true

		body, err := json.Marshal(payload)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "ENCODE_ERROR", "falha ao serializar requisição")
			return
		}

		upReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "UPSTREAM_REQUEST_ERROR", "falha ao criar requisição upstream")
			return
		}
		upReq.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		upReq.Header.Set("Content-Type", "application/json")
		upReq.Header.Set("Accept", "text/event-stream")

		started := time.Now()
		resp, err := client.Do(upReq)
		if err != nil {
			log.ErrorContext(ctx, "falha ao conectar ao OpenRouter", "error", err)
			writeJSONError(w, http.StatusBadGateway, "UPSTREAM_UNREACHABLE", "falha ao conectar ao OpenRouter")
			return
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			defer resp.Body.Close()
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			msg := strings.TrimSpace(string(raw))
			var parsed struct {
				Error struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if json.Unmarshal(raw, &parsed) == nil && parsed.Error.Message != "" {
				msg = parsed.Error.Message
			}
			if msg == "" {
				msg = fmt.Sprintf("OpenRouter retornou status %d", resp.StatusCode)
			}
			log.WarnContext(ctx, "erro upstream OpenRouter", "status", resp.StatusCode, "model", req.Model)
			writeJSONError(w, resp.StatusCode, "UPSTREAM_ERROR", msg)
			return
		}

		sw := sse.NewWriter(w)
		defer sw.Close()

		chunks, errc := sse.Decode(ctx, resp.Body, maxSSELineBytes)
		var (
			seq          uint64
			ttftMS       float64
			gotFirst     bool
			finishReason = "stop"
			lastModel    = req.Model
			usage        domain.Usage
		)

		for c := range chunks {
			if !gotFirst {
				ttftMS = float64(time.Since(started).Microseconds()) / 1000.0
				gotFirst = true
			}
			if c.Model != "" {
				lastModel = c.Model
			}
			if c.FinishReason != "" {
				finishReason = c.FinishReason
			}
			if c.Usage != nil {
				usage = *c.Usage
			}
			if c.ID == "" {
				c.ID = fmt.Sprintf("chunk-%d", seq+1)
			}
			if c.Model == "" {
				c.Model = lastModel
			}
			seq++
			if err := sw.Chunk(seq, c); err != nil {
				return
			}
		}

		if err := <-errc; err != nil && ctx.Err() == nil {
			log.WarnContext(ctx, "erro durante stream OpenRouter", "error", err, "model", req.Model)
			_ = sw.Event("error", map[string]any{
				"code":      "STREAM_ERROR",
				"message":   err.Error(),
				"retryable": false,
			})
			return
		}

		totalMS := float64(time.Since(started).Microseconds()) / 1000.0
		_ = sw.Event("metadata", map[string]any{
			"ttft_ms":           ttftMS,
			"total_duration_ms": totalMS,
			"prompt_tokens":     usage.PromptTokens,
			"completion_tokens": usage.CompletionTokens,
			"total_tokens":      usage.TotalTokens,
			"cached":            false,
			"model":             lastModel,
		})
		_ = sw.Event("done", map[string]any{
			"finish_reason": finishReason,
			"total_tokens":  usage.TotalTokens,
			"duration_ms":   totalMS,
		})
	})
}

func writeJSONError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"code":    code,
			"message": message,
			"type":    "gateway_error",
		},
	})
}
