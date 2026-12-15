package router

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

func reqText(s string) *domain.ChatCompletionRequest {
	return &domain.ChatCompletionRequest{Model: ModelAuto, Messages: []domain.ChatMessage{{Role: domain.RoleUser, Content: s}}}
}

func TestReloadableSwapAndVersion(t *testing.T) {
	r, err := NewReloadable(Options{Policy: PolicyCost, Latency: fixedLatency(5 * time.Second)})
	require.NoError(t, err)
	s := r.Snapshot()
	assert.Equal(t, uint64(1), s.Version)
	assert.Equal(t, PolicyCost, s.Policy)
	assert.Len(t, s.Profiles, len(DefaultProfiles()))

	only := ModelProfile{ID: "x/only", ContextWindow: 8192, BaseLatencyMs: 100, SupportsTools: true}
	s2, err := r.Reload(Options{Profiles: []ModelProfile{only}})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), s2.Version)
	assert.Equal(t, PolicyBalanced, s2.Policy)
	d, err := r.Select(reqText("oi"), SelectOptions{})
	require.NoError(t, err)
	assert.Equal(t, "x/only", d.Model)
	assert.Equal(t, 5*time.Second, d.EffectiveLatency, "LatencyOracle original preservado após reload")
}

func TestReloadableRejectsInvalidKeepsActive(t *testing.T) {
	r, err := NewReloadable(Options{})
	require.NoError(t, err)
	bad := []Options{
		{Profiles: []ModelProfile{{ID: "", ContextWindow: 1, BaseLatencyMs: 1}}},
		{Profiles: []ModelProfile{{ID: "a", ContextWindow: 1, BaseLatencyMs: 1}, {ID: "a", ContextWindow: 1, BaseLatencyMs: 1}}},
		{Policy: "nope"},
		{Weights: &Weights{Cost: -1}},
	}
	for _, o := range bad {
		_, err := r.Reload(o)
		require.Error(t, err)
	}
	assert.Equal(t, uint64(1), r.Snapshot().Version)
	_, err = NewReloadable(Options{Policy: "nope"})
	require.Error(t, err)
}

type fixedLatency time.Duration

func (f fixedLatency) Timeout(string, bool) time.Duration { return time.Duration(f) }

func TestReloadableConcurrent(t *testing.T) {
	r, err := NewReloadable(Options{})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = r.Reload(Options{Policy: []Policy{PolicyCost, PolicyLatency}[i%2]})
		}()
		go func() {
			defer wg.Done()
			for range 20 {
				_, err := r.Select(reqText("oi"), SelectOptions{})
				assert.NoError(t, err)
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, uint64(9), r.Snapshot().Version)
}
