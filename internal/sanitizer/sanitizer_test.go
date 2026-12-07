package sanitizer

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/internal/pipeline"
	"github.com/Educacao-Solidaria/flow-gateway-go/internal/testutil"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
	gwerrors "github.com/Educacao-Solidaria/flow-gateway-go/pkg/errors"
	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/openrouter"
)

type captureClient struct {
	mu   sync.Mutex
	reqs []*domain.ChatCompletionRequest
	next openrouter.Client
}

func (c *captureClient) push(r *domain.ChatCompletionRequest) {
	c.mu.Lock()
	c.reqs = append(c.reqs, r)
	c.mu.Unlock()
}
func (c *captureClient) CreateChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (*domain.ChatCompletionResponse, error) {
	c.push(req)
	return c.next.CreateChatCompletion(ctx, req)
}
func (c *captureClient) StreamChatCompletion(ctx context.Context, req *domain.ChatCompletionRequest) (<-chan domain.StreamChunk, <-chan error, error) {
	c.push(req)
	return c.next.StreamChatCompletion(ctx, req)
}

func TestNewValidation(t *testing.T) {
	s, err := New(Options{})
	require.NoError(t, err)
	for _, opt := range []Options{{Mode: Mode(99)}, {Masks: map[Kind]string{"": "x"}}, {Masks: map[Kind]string{KindCPF: " "}}, {CustomRules: []Rule{{Kind: "phone"}}}, {CustomRules: []Rule{{Kind: "", Pattern: regexp.MustCompile("x")}}}, {CustomRules: []Rule{{Kind: "phone", Pattern: regexp.MustCompile("x"), Group: 1}}}} {
		_, err = New(opt)
		require.Error(t, err)
	}
	_, e1 := WrapClient(nil, s)
	_, e2 := WrapClient(openrouter.NewMockClient("ok"), nil)
	require.True(t, e1 != nil && e2 != nil)
}

func TestSanitizeDetectorsBoundariesAndOptions(t *testing.T) {
	s, err := New(Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	orKey, ghKey, awsKey, jwtTok := "sk-or-v1-"+strings.Repeat("a1", 12), "ghp_"+strings.Repeat("Z9", 18), "AKIA"+"0123456789ABCDEF", "eyJhbGciOiJIUzI1NiJ9."+"eyJzdWIiOiIxMjMifQ."+"sig_987654"
	pem := "-----BEGIN RSA " + "PRIVATE KEY-----\r\nMIIEowIBAAKCAQEA\r\n-----END RSA " + "PRIVATE KEY-----"
	for _, tc := range []struct {
		name, in, want string
		total          int
		counts         map[Kind]int
	}{
		{"texto limpo", "Explique deepseek/deepseek-chat para @coordinator com max_tokens=1024 e Bearer authentication.", "Explique deepseek/deepseek-chat para @coordinator com max_tokens=1024 e Bearer authentication.", 0, nil},
		{"cpf formatado", "CPF 123.456.789-09.", "CPF [REDACTED:CPF].", 1, map[Kind]int{KindCPF: 1}},
		{"cpf sem pontuacao", "cpf=52998224725 e 11144477735", "cpf=[REDACTED:CPF] e [REDACTED:CPF]", 2, map[Kind]int{KindCPF: 2}},
		{"nao-cpf preservado", "tel 11987654321 id 529982247250 v1.123.456.789-09 123.456.789-099 11111111111 52998224720", "tel 11987654321 id 529982247250 v1.123.456.789-09 123.456.789-099 11111111111 52998224720", 0, nil},
		{"emails adjacentes", "a@b.co, Joao.Silva+tag@escola.edu.br.", "[REDACTED:EMAIL], [REDACTED:EMAIL].", 2, map[Kind]int{KindEmail: 2}},
		{"nao-email preservado", "pkg@1.2.3 @worker-go-2 _a@b.com", "pkg@1.2.3 @worker-go-2 _a@b.com", 0, nil},
		{"tokens provedores", orKey + " " + ghKey + " " + awsKey + " " + jwtTok, "[REDACTED:TOKEN] [REDACTED:TOKEN] [REDACTED:TOKEN] [REDACTED:TOKEN]", 4, map[Kind]int{KindToken: 4}},
		{"auth header e ponto", "Authorization: Bearer " + orKey + ".", "Authorization: Bearer [REDACTED:TOKEN].", 1, map[Kind]int{KindToken: 1}},
		{"bearer e json secrets", `Bearer tok-alpha-01. api_key=mysecret99. {"api_key":"mysecret99","password":"required"}`, `Bearer [REDACTED:TOKEN]. api_key=[REDACTED:TOKEN]. {"api_key":"[REDACTED:TOKEN]","password":"required"}`, 3, map[Kind]int{KindToken: 3}},
		{"chave privada pem", "key:\n" + pem + "\nfim", "key:\n[REDACTED:TOKEN]\nfim", 1, map[Kind]int{KindToken: 1}},
	} {
		res := s.Sanitize(tc.in)
		assert.Equal(t, Result{Text: tc.want, Redacted: tc.total > 0, Total: tc.total, Counts: tc.counts}, res, tc.name)
		if res.Redacted {
			assert.Equal(t, Result{Text: res.Text}, s.Sanitize(res.Text), tc.name)
		}
	}
	strict, err := New(Options{RequireCPFChecksum: true})
	require.NoError(t, err)
	assert.True(t, !strict.Sanitize("doc 123.456.789-00").Redacted && strict.Sanitize("doc 123.456.789-09").Redacted)
	custom, err := New(Options{DisableCPF: true, DisableEmail: true, DisableToken: true, Masks: map[Kind]string{"phone": "[TEL]"}, CustomRules: []Rule{{Name: "phone", Kind: "phone", Pattern: regexp.MustCompile(`tel=(\+55-\d{2}-\d{5}-\d{4})`), Group: 1}}})
	require.NoError(t, err)
	assert.Equal(t, "123.456.789-09 a@b.com tel=[TEL]", custom.Sanitize("123.456.789-09 a@b.com tel=+55-11-98888-7777").Text)
	assert.Equal(t, uint64(1), custom.Stats().Other)
}

func TestRejectModePipelineClientAndConcurrency(t *testing.T) {
	ctx, secretEmail := context.Background(), "sigiloso@escola.edu.br"
	userReq := func(s string) *domain.ChatCompletionRequest {
		return &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: s}}}
	}
	log, logBuf := testutil.NewLogger(t)
	rej, err := New(Options{Mode: ModeReject, Logger: log})
	require.NoError(t, err)
	_, err = rej.Filter("ok")
	require.NoError(t, err)
	_, err = rej.Filter("contato " + secretEmail)
	require.ErrorIs(t, err, ErrPIIDetected)
	require.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	assert.True(t, gwerrors.ToHTTPStatus(err) == http.StatusBadRequest && gwerrors.ToJSONRPCCode(err) == -32602 && !strings.Contains(err.Error(), secretEmail))

	capMock := &captureClient{next: openrouter.NewMockClient("ok")}
	pRej, err := pipeline.New(capMock, pipeline.Options{Pre: []pipeline.PreHook{{Name: "pii", Fn: rej.PreInterceptor()}}, Logger: log})
	require.NoError(t, err)
	rejWrap, err := WrapClient(capMock, rej)
	require.NoError(t, err)
	badReq := userReq("email " + secretEmail)
	var nilCtx context.Context
	for _, rErr := range []error{
		func() error { _, e := pRej.CreateChatCompletion(ctx, badReq); return e }(),
		rej.PreInterceptor()(nilCtx, &pipeline.CallContext{Request: userReq("ok"), RetrievedContext: []string{"123.456.789-09"}}),
		func() error { _, e := rejWrap.CreateChatCompletion(ctx, badReq); return e }(),
		func() error { _, _, e := rejWrap.StreamChatCompletion(ctx, badReq); return e }(),
	} {
		require.ErrorIs(t, rErr, ErrPIIDetected)
	}
	require.ErrorIs(t, rej.PreInterceptor()(ctx, nil), gwerrors.ErrInvalidPayload)
	assert.True(t, len(capMock.reqs) == 0 && rej.Stats().Rejected == 5)

	mask, err := New(Options{Logger: log})
	require.NoError(t, err)
	_, _, err = mask.SanitizeRequest(nil)
	require.ErrorIs(t, err, gwerrors.ErrInvalidPayload)
	origReq := &domain.ChatCompletionRequest{Model: domain.ModelDeepSeekV3, Messages: []domain.ChatMessage{{Role: domain.RoleSystem}, {Role: domain.RoleAssistant, Content: "CPF 123.456.789-09 e " + secretEmail, ToolCalls: []domain.ToolCall{{ID: "c1", Type: "function", Function: domain.FunctionCall{Name: "f", Arguments: `{"api_key":"tok-xyz-12345"}`}}}}}}
	ccMask := &pipeline.CallContext{Request: origReq, RetrievedContext: []string{"", "ctx " + secretEmail}}
	require.NoError(t, mask.PreInterceptor()(ctx, ccMask))
	assert.True(t, ccMask.Metadata["pii_redacted"] == true && ccMask.RetrievedContext[1] == "ctx [REDACTED:EMAIL]")
	pMask, err := pipeline.New(capMock, pipeline.Options{Pre: []pipeline.PreHook{{Name: "pii", Fn: mask.PreInterceptor()}}, Logger: log})
	require.NoError(t, err)
	_, err = pMask.CreateChatCompletion(ctx, origReq)
	require.NoError(t, err)
	assert.True(t, strings.Contains(origReq.Messages[1].Content, "123.456.789-09") && capMock.reqs[0].Messages[1].Content == "CPF [REDACTED:CPF] e [REDACTED:EMAIL]" && capMock.reqs[0].Messages[1].ToolCalls[0].Function.Arguments == `{"api_key":"[REDACTED:TOKEN]"}`)

	wrapped, err := WrapClient(capMock, mask)
	require.NoError(t, err)
	ch, errs, err := wrapped.StreamChatCompletion(ctx, origReq)
	require.NoError(t, err)
	for range ch {
	}
	require.NoError(t, <-errs)
	assert.True(t, len(capMock.reqs) == 2 && !regexp.MustCompile(`123\.456\.789-09|`+regexp.QuoteMeta(secretEmail)+`|tok-xyz-12345`).MatchString(logBuf.String()))
	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			_, cerr := wrapped.CreateChatCompletion(ctx, origReq)
			assert.NoError(t, cerr)
		}()
	}
	wg.Wait()
	st := mask.Stats()
	assert.True(t, st.Redacted > 0 && st.CPFMatches > 0 && st.EmailMatches > 0 && st.TokenMatches > 0)
}
