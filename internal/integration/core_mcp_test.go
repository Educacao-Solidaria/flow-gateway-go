package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/auth"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/cancellation"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/circuitbreaker"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/health"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcp"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpprompts"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpresources"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcptools"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/mcpws"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/metrics"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/middleware"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ratelimit"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/router"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sanitizer"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/sse"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/ssemux"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/cache"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/client/rag"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/jsonrpc"
	pkgmcp "github.com/Educacao-Solidaria/flow-gateway-go/pkg/mcp"
)

type captureUpstream struct {
	mu       sync.Mutex
	reqs     []*domain.ChatCompletionRequest
	chunks   []string
	gate     chan struct{}
	canceled atomic.Bool
}

func (u *captureUpstream) record(req *domain.ChatCompletionRequest) {
	cp := *req
	cp.Messages = slices.Clone(req.Messages)
	u.mu.Lock()
	u.reqs = append(u.reqs, &cp)
	u.mu.Unlock()
}

func (u *captureUpstream) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	u.record(req)
	return &domain.ChatCompletionResponse{
		ID: "up-1", Object: "chat.completion", Model: req.Model,
		Choices: []domain.Choice{{Message: &domain.ChatMessage{Role: domain.RoleAssistant, Content: "reply:" + req.Model}, FinishReason: "stop"}},
		Usage:   &domain.Usage{PromptTokens: 12, CompletionTokens: 4, TotalTokens: 16},
	}, nil
}

func (u *captureUpstream) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	u.record(req)
	ch, errs := make(chan domain.StreamChunk, 4), make(chan error, 1)
	go func() {
		defer close(ch)
		defer close(errs)
		for i, txt := range u.chunks {
			if i > 0 && u.gate != nil {
				select {
				case <-u.gate:
				case <-ctx.Done():
					u.canceled.Store(true)
					errs <- ctx.Err()
					return
				}
			}
			select {
			case ch <- domain.StreamChunk{ID: "st-1", Model: req.Model, DeltaContent: txt, IsLast: i == len(u.chunks)-1}:
			case <-ctx.Done():
				u.canceled.Store(true)
				errs <- ctx.Err()
				return
			}
		}
	}()
	return ch, errs, nil
}

type breakerLookup map[string]*circuitbreaker.Breaker

func (b breakerLookup) Breaker(model string) *circuitbreaker.Breaker { return b[model] }

type stubEval struct {
	mu   sync.Mutex
	reqs []mcptools.EvalRequest
}

func (s *stubEval) Evaluate(ctx context.Context, req mcptools.EvalRequest) (*mcptools.EvalResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.reqs = append(s.reqs, req)
	s.mu.Unlock()
	return &mcptools.EvalResult{
		EvaluationID: req.EvaluationID,
		Metrics:      []mcptools.EvalMetric{{Name: "faithfulness", Score: 0.96, Passed: true}},
		OverallScore: 0.96, PassedAll: true,
	}, nil
}

type memPeer struct{ id int }

func (*memPeer) Notify(context.Context, string, any) error { return nil }

func TestCoreEngine_AuthRateLimitSanitizerRouterPipeline(t *testing.T) {
	log, logBuf := testutil.NewLogger(t)
	tokA, tokB := "tok-tenant-a-alpha-001", "tok-tenant-b-beta-002"
	store, err := auth.NewStaticStore([]auth.KeyConfig{
		{KeyID: "k-a", TenantID: "tenant-a", Token: tokA, Scopes: []string{"chat:write"}, AllowedModels: []string{domain.ModelDeepSeekV3, domain.ModelLlama33, domain.ModelQwen25}},
		{KeyID: "k-b", TenantID: "tenant-b", Token: tokB, Scopes: []string{"chat:read"}, AllowedModels: []string{domain.ModelDeepSeekV3}},
	})
	require.NoError(t, err)
	lim, err := ratelimit.New(ratelimit.Config{Rate: 1, Burst: 1, MaxKeys: 32})
	require.NoError(t, err)

	openBr, err := circuitbreaker.New(domain.ModelLlama33, circuitbreaker.Settings{FailureThreshold: 1, OpenTimeout: time.Minute, HalfOpenProbes: 1})
	require.NoError(t, err)
	done, err := openBr.Allow()
	require.NoError(t, err)
	done(errors.New("falha simulada"))
	rt, err := router.New(router.Options{Policy: router.PolicyCost, Breakers: breakerLookup{domain.ModelLlama33: openBr}})
	require.NoError(t, err)

	ragCli := rag.NewInMemoryClient()
	_, err = ragCli.IndexDocument(context.Background(), "Guia", "Fale com docente@escola.edu.br sobre matricula", "uri://guia")
	require.NoError(t, err)
	san, err := sanitizer.New(sanitizer.Options{Logger: log})
	require.NoError(t, err)
	up := &captureUpstream{}
	pipe, err := pipeline.New(up, pipeline.Options{
		Logger: log,
		Pre: []pipeline.PreHook{
			{Name: "rag", Fn: func(ctx context.Context, cc *pipeline.CallContext) error {
				res, serr := ragCli.HybridSearch(ctx, "matricula", 2, 0.5)
				if serr != nil || len(res.Hits) == 0 {
					return serr
				}
				cc.RetrievedContext = append(cc.RetrievedContext, res.Hits[0].Content)
				cc.Request.Messages = append([]domain.ChatMessage{{Role: domain.RoleSystem, Content: res.Hits[0].Content}}, cc.Request.Messages...)
				return nil
			}},
			{Name: "pii", Fn: san.PreInterceptor()},
		},
	})
	require.NoError(t, err)

	core := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req domain.ChatCompletionRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		tenant, terr := auth.ResolveTenant(r.Context(), req.TenantID)
		if terr != nil {
			http.Error(w, terr.Error(), http.StatusForbidden)
			return
		}
		dec, derr := rt.Select(&req, router.SelectOptions{})
		require.NoError(t, derr)
		req.Model = dec.Model
		require.NoError(t, auth.CheckModel(r.Context(), req.Model))
		cc, perr := pipe.Execute(r.Context(), &req)
		require.NoError(t, perr)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"tenant": tenant, "model": dec.Model, "reply": cc.Response.Choices[0].Message.Content, "pii": cc.Metadata["pii_redacted"]})
	})
	chain := middleware.RealIP(nil)(auth.Middleware(store, auth.Options{Logger: log})(auth.RequireScope("chat:write")(ratelimit.Middleware(lim, ratelimit.ByAPIKey(auth.KeyIDFromRequest))(core))))

	doReq := func(tok, tenantHdr string, body any) *httptest.ResponseRecorder {
		r := testutil.NewRequest(t, http.MethodPost, "/v1/chat/completions", body)
		if tok != "" {
			r.Header.Set("Authorization", "Bearer "+tok)
		}
		if tenantHdr != "" {
			r.Header.Set("X-Tenant-Id", tenantHdr)
		}
		return testutil.Serve(chain, r)
	}

	rawSecret := "sk-or-v1-" + "secretkey12345"
	payload := domain.ChatCompletionRequest{Model: router.ModelAuto, TenantID: "tenant-a", Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "matricula CPF 123.456.789-09 key " + rawSecret}}}
	assert.Equal(t, http.StatusUnauthorized, doReq("", "", payload).Code)
	assert.Equal(t, http.StatusForbidden, doReq(tokB, "", payload).Code)
	assert.Equal(t, http.StatusForbidden, doReq(tokA, "tenant-b", payload).Code)

	rec := doReq(tokA, "tenant-a", payload)
	require.Equal(t, http.StatusOK, rec.Code)
	got := testutil.DecodeJSON[map[string]any](t, rec)
	assert.True(t, got["tenant"] == "tenant-a" && got["model"] == domain.ModelQwen25 && got["reply"] == "reply:"+domain.ModelQwen25 && got["pii"] == true)
	require.Len(t, up.reqs, 1)
	assert.Equal(t, "Fale com [REDACTED:EMAIL] sobre matricula", up.reqs[0].Messages[0].Content)
	assert.Equal(t, "matricula CPF [REDACTED:CPF] key [REDACTED:TOKEN]", up.reqs[0].Messages[1].Content)
	assert.Equal(t, http.StatusTooManyRequests, doReq(tokA, "tenant-a", payload).Code)
	assert.Len(t, up.reqs, 1)
	st := san.Stats()
	assert.True(t, st.Redacted == 3 && st.CPFMatches == 1 && st.EmailMatches == 2 && st.TokenMatches == 1)
	for _, secret := range []string{tokA, tokB, "123.456.789-09", "docente@escola.edu.br", rawSecret} {
		assert.NotContains(t, logBuf.String(), secret)
	}
}

func TestCoreEngine_StreamingPipelineSSEMuxReplayAndCancellation(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })

	log, _ := testutil.NewLogger(t)
	san, err := sanitizer.New(sanitizer.Options{Logger: log})
	require.NoError(t, err)
	up := &captureUpstream{chunks: []string{"um ", "dois ", "tres"}, gate: make(chan struct{})}
	wrapped, err := sanitizer.WrapClient(up, san)
	require.NoError(t, err)
	pipe, err := pipeline.New(wrapped, pipeline.Options{Pre: []pipeline.PreHook{{Name: "pii", Fn: san.PreInterceptor()}}, Logger: log})
	require.NoError(t, err)

	mux, err := ssemux.NewMuxer(ssemux.Options{RingCapacity: 16, BufferSize: 8})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mux.Shutdown(context.Background()) })

	guard := cancellation.NewUpstreamGuard(context.Background())
	ch, errs, err := pipe.StreamChatCompletion(guard.Context(), &domain.ChatCompletionRequest{
		Model: domain.ModelDeepSeekV3, Stream: true, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: "CPF 123.456.789-09"}},
	})
	require.NoError(t, err)
	_, err = mux.Open(guard.Context(), "stream-1", ch, errs)
	require.NoError(t, err)

	auditCtx, auditCancel := context.WithCancel(context.Background())
	defer auditCancel()
	_, leaveAudit := guard.Join(auditCtx, false)
	defer leaveAudit()
	auditSub, err := mux.Subscribe(auditCtx, "stream-1", ssemux.SubscribeOptions{SlowPolicy: ssemux.SlowDropNewest})
	require.NoError(t, err)
	defer auditSub.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cctx, leave := guard.Join(r.Context(), true)
		defer leave()
		sub, serr := mux.Subscribe(cctx, "stream-1", ssemux.SubscribeOptions{})
		if serr != nil {
			http.Error(w, serr.Error(), http.StatusNotFound)
			return
		}
		_ = cancellation.RelaySubscription(cctx, w, sub, cancellation.PumpOptions{OnCancel: func(cause error) { guard.Cancel(cause) }})
	}))
	hc := &http.Client{}
	t.Cleanup(func() { srv.Close(); hc.CloseIdleConnections() })

	resp, err := hc.Get(srv.URL)
	require.NoError(t, err)
	ev, err := sse.NewReader(resp.Body, 1<<20).Next()
	require.NoError(t, err)
	assert.Contains(t, ev.Data, "um ")
	assert.Equal(t, "um ", (<-auditSub.Chunks()).Chunk.DeltaContent)
	require.NoError(t, resp.Body.Close())

	for deadline := time.Now().Add(5 * time.Second); !up.canceled.Load(); time.Sleep(5 * time.Millisecond) {
		require.True(t, time.Now().Before(deadline), "upstream não foi cancelado após disconnect do consumidor obrigatório")
	}
	assert.True(t, guard.Stats().Cancelled && up.reqs[0].Messages[0].Content == "CPF [REDACTED:CPF]")

	upDone := &captureUpstream{chunks: []string{"a", "b", "c"}}
	ch2, errs2, err := upDone.StreamChatCompletion(context.Background(), &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Stream: true})
	require.NoError(t, err)
	st2, err := mux.Open(context.Background(), "stream-2", ch2, errs2)
	require.NoError(t, err)
	subAll, err := st2.Subscribe(context.Background(), ssemux.SubscribeOptions{})
	require.NoError(t, err)
	for range subAll.Chunks() {
	}
	require.NoError(t, <-subAll.Err())

	replay, err := st2.Subscribe(context.Background(), ssemux.SubscribeOptions{AfterSeq: 1})
	require.NoError(t, err)
	var replayed []string
	for ev := range replay.Chunks() {
		replayed = append(replayed, ev.Chunk.DeltaContent)
	}
	assert.Equal(t, []string{"b", "c"}, replayed)
}

func TestMCP_WebSocketHandshakeToolsPromptsAndResources(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Cleanup(func() { testutil.NoGoroutineLeak(t, before) })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	log, logBuf := testutil.NewLogger(t)
	tok := "tok-mcp-studio-001"
	store, err := auth.NewStaticStore([]auth.KeyConfig{{KeyID: "k-mcp", TenantID: "t1", Token: tok, Scopes: []string{"*"}}})
	require.NoError(t, err)

	reg := pkgmcp.NewInMemoryRegistry()
	cacheCli, ragCli := cache.NewInMemoryClient(), rag.NewInMemoryClient()
	_, err = ragCli.IndexDocument(ctx, "Arquitetura", "Gateway roteia DeepSeek e Qwen", "uri://arch")
	require.NoError(t, err)
	san, err := sanitizer.New(sanitizer.Options{Logger: log})
	require.NoError(t, err)
	up := &captureUpstream{chunks: []string{"ola ", "mcp"}}
	pipe, err := pipeline.New(up, pipeline.Options{Pre: []pipeline.PreHook{{Name: "pii", Fn: san.PreInterceptor()}}, Logger: log})
	require.NoError(t, err)

	qcTool, err := mcptools.NewQueryCacheTool(cacheCli, mcptools.QueryCacheOptions{Logger: log})
	require.NoError(t, err)
	rkTool, err := mcptools.NewRetrieveKnowledgeTool(ragCli, mcptools.RetrieveKnowledgeOptions{Logger: log})
	require.NoError(t, err)
	llmTool, err := mcptools.NewDispatchLLMTool(pipe, mcptools.DispatchLLMOptions{Logger: log})
	require.NoError(t, err)
	evalTool, err := mcptools.NewEvaluateResponseTool(&stubEval{}, mcptools.EvaluateResponseOptions{Logger: log})
	require.NoError(t, err)
	t.Cleanup(evalTool.Close)

	for _, tl := range []pkgmcp.Tool{qcTool, rkTool, llmTool, evalTool} {
		require.NoError(t, reg.RegisterTool(tl))
	}
	_, err = mcpprompts.RegisterDefaults(reg)
	require.NoError(t, err)
	br, err := circuitbreaker.New("deepseek", circuitbreaker.Settings{FailureThreshold: 2, OpenTimeout: time.Second, HalfOpenProbes: 1})
	require.NoError(t, err)
	require.NoError(t, mcpresources.Register(reg, mcpresources.Options{
		Probes: []health.Probe{health.NewProbe("rag", func(context.Context) error { return nil })}, Breakers: map[string]*circuitbreaker.Breaker{"deepseek": br},
		Metrics: new(metrics.Gateway), Cache: cacheCli, Logger: log,
	}))

	caps := mcp.DefaultCapabilities()
	disp, err := mcp.NewDispatcher(reg, mcp.Options{RequireHandshake: true, StrictProtocolVersion: true, Capabilities: &caps, Logger: log})
	require.NoError(t, err)
	ws := mcpws.New(disp, mcpws.Options{}, log)
	srv := httptest.NewServer(auth.Middleware(store, auth.Options{Logger: log})(ws))
	t.Cleanup(func() { srv.Close(); _ = ws.Shutdown(context.Background()) })
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	_, unauthResp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"mcp"}})
	require.Error(t, err)
	require.Equal(t, http.StatusUnauthorized, unauthResp.StatusCode)
	_ = unauthResp.Body.Close()

	conn, dialResp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"mcp"}, HTTPHeader: http.Header{"Authorization": {"Bearer " + tok}}})
	require.NoError(t, err)
	if dialResp != nil && dialResp.Body != nil {
		_ = dialResp.Body.Close()
	}
	t.Cleanup(func() { _ = conn.CloseNow() })

	send := func(msg string) { require.NoError(t, conn.Write(ctx, websocket.MessageText, []byte(msg))) }
	read := func() string { _, b, rerr := conn.Read(ctx); require.NoError(t, rerr); return string(b) }
	readUntilID := func(id string) (out string, notes []string) {
		for {
			msg := read()
			if strings.Contains(msg, `"id":`+id) {
				return msg, notes
			}
			notes = append(notes, msg)
		}
	}

	send(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	assert.Contains(t, read(), `"code":-32600`)
	send(`{"jsonrpc":"2.0","id":2,"method":"ping"}`)
	assert.Contains(t, read(), `"result":{}`)
	send(`{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":"2099-01-01"}}`)
	assert.Contains(t, read(), `"code":-32602`)
	send(`{"jsonrpc":"2.0","id":4,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"agent-studio-ts","version":"1.0"}}}`)
	assert.Contains(t, read(), `"protocolVersion":"2025-03-26"`)
	send(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)

	send(`{"jsonrpc":"2.0","id":5,"method":"tools/list"}`)
	toolsMsg := read()
	for _, name := range []string{mcptools.ToolQueryCache, mcptools.ToolRetrieveKnowledge, mcptools.ToolDispatchLLM, mcptools.ToolEvaluateResponse} {
		assert.Contains(t, toolsMsg, name)
	}
	send(`{"jsonrpc":"2.0","id":6,"method":"prompts/list"}`)
	assert.Contains(t, read(), `"rag_answer"`)
	send(`{"jsonrpc":"2.0","id":7,"method":"resources/list"}`)
	assert.Contains(t, read(), mcpresources.URIMeshStatus)
	send(`{"jsonrpc":"2.0","id":8,"method":"prompts/get","params":{"name":"rag_answer","arguments":{"query":"q","context":"c","tone":"tecnico"}}}`)
	assert.Contains(t, read(), "tom tecnico")
	send(`{"jsonrpc":"2.0","id":9,"method":"prompts/get","params":{"name":"rag_answer","arguments":{"query":"q","context":"c","tone":"invalido"}}}`)
	assert.Contains(t, read(), `"code":-32602`)

	send(`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"retrieve_knowledge","arguments":{"query":"DeepSeek"}}}`)
	assert.Contains(t, read(), "Gateway roteia DeepSeek")
	send(`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"query_cache","arguments":{"prompt":"o que e mcp"}}}`)
	assert.Contains(t, read(), `"hit":false`)
	require.NoError(t, cacheCli.Store(ctx, "o que e mcp", "Model Context Protocol", nil, 0))
	send(`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"query_cache","arguments":{"prompt":"o que e mcp"}}}`)
	assert.Contains(t, read(), `"cached_response":"Model Context Protocol"`)

	send(`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"dispatch_llm","arguments":{"model":"deepseek/deepseek-chat","stream":true,"messages":[{"role":"user","content":"CPF 123.456.789-09"}]}}}`)
	llmResp, llmNotes := readUntilID("13")
	assert.Contains(t, llmResp, `"content":"ola mcp"`)
	assert.GreaterOrEqual(t, len(llmNotes), 2)
	assert.Equal(t, "CPF [REDACTED:CPF]", up.reqs[0].Messages[0].Content)

	send(`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"evaluate_response","arguments":{"query":"q","response":"ola mcp","contexts":["Gateway roteia DeepSeek"],"async":true}}}`)
	evalResp, evalNotes := readUntilID("14")
	assert.Contains(t, evalResp, `"status":"queued"`)
	if len(evalNotes) == 0 {
		evalNotes = append(evalNotes, read())
	}
	assert.True(t, strings.Contains(evalNotes[0], mcptools.MethodNotificationEvalCompleted) && strings.Contains(evalNotes[0], `"overall_score":0.96`))

	for i, uri := range []string{mcpresources.URIMeshStatus, mcpresources.URIGatewayMetrics, mcpresources.URICacheStats} {
		send(`{"jsonrpc":"2.0","id":` + strconv.Itoa(15+i) + `,"method":"resources/read","params":{"uri":"` + uri + `"}}`)
		assert.Contains(t, read(), uri)
	}
	assert.True(t, !strings.Contains(logBuf.String(), tok) && !strings.Contains(logBuf.String(), "123.456.789-09"))
	_ = conn.Close(websocket.StatusNormalClosure, "done")
}

func TestCoreEngine_ConcurrentMCPDispatch(t *testing.T) {
	ctx := context.Background()
	reg := pkgmcp.NewInMemoryRegistry()
	ragCli := rag.NewInMemoryClient()
	_, err := ragCli.IndexDocument(ctx, "Doc", "concorrencia segura", "uri://c")
	require.NoError(t, err)
	rk, err := mcptools.NewRetrieveKnowledgeTool(ragCli, mcptools.RetrieveKnowledgeOptions{})
	require.NoError(t, err)
	require.NoError(t, reg.RegisterTool(rk))
	_, err = mcpprompts.RegisterDefaults(reg)
	require.NoError(t, err)
	disp, err := mcp.NewDispatcher(reg, mcp.Options{RequireHandshake: true})
	require.NoError(t, err)

	var wg sync.WaitGroup
	for p := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			peer := &memPeer{id: idx}
			initID, listID, callID := jsonrpc.NewIntID(1), jsonrpc.NewIntID(2), jsonrpc.NewIntID(3)
			assert.Nil(t, disp.Dispatch(ctx, peer, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &initID, Method: mcp.MethodInitialize, Params: json.RawMessage(`{"protocolVersion":"2025-03-26"}`)}).Error)
			assert.Nil(t, disp.Dispatch(ctx, peer, &jsonrpc.Request{JSONRPC: jsonrpc.Version, Method: mcp.MethodNotificationInitialized}))
			sess, ok := disp.Session(peer)
			assert.True(t, ok && sess.Phase == mcp.PhaseInitialized)
			assert.Nil(t, disp.Dispatch(ctx, peer, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &listID, Method: mcp.MethodToolsList}).Error)
			assert.Nil(t, disp.Dispatch(ctx, peer, &jsonrpc.Request{JSONRPC: jsonrpc.Version, ID: &callID, Method: mcp.MethodToolsCall, Params: json.RawMessage(`{"name":"retrieve_knowledge","arguments":{"query":"concorrencia"}}`)}).Error)
			disp.RemoveSession(peer)
		}(p)
	}
	wg.Wait()
}
