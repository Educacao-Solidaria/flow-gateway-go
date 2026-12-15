package slaalerts

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Educacao-Solidaria/flow-gateway-go/pkg/domain"
)

func TestNewValidation(t *testing.T) {
	_, err := New(Options{Window: -1})
	require.Error(t, err)
	_, err = New(Options{TTFTPercentile: 1.5})
	require.Error(t, err)
	_, err = New(Options{MaxErrorRate: -0.1})
	require.Error(t, err)
}

func TestDetector_TTFTWindowSingleBreachAndCooldown(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var fired []Alert
	d, err := New(Options{
		Window:         time.Minute,
		TTFTThreshold:  800 * time.Millisecond,
		TTFTPercentile: 0.95,
		MinSamples:     5,
		Cooldown:       30 * time.Second,
		Now:            func() time.Time { return now },
		OnAlert:        func(a Alert) { fired = append(fired, a) },
	})
	require.NoError(t, err)

	// Abaixo de MinSamples (5) não dispara alerta p95.
	for range 4 {
		d.ObserveTTFT(domain.ModelDeepSeekV3, 950*time.Millisecond)
	}
	assert.Empty(t, fired)

	// 5ª amostra > 800ms dispara alerta; 6ª dentro do cooldown é suprimida.
	d.ObserveTTFT(domain.ModelDeepSeekV3, 900*time.Millisecond)
	d.ObserveTTFT(domain.ModelDeepSeekV3, 910*time.Millisecond)
	require.Len(t, fired, 1)
	assert.Equal(t, ViolationTTFT, fired[0].Kind)
	assert.Greater(t, fired[0].Observed, 800.0)

	// Após cooldown, dispara novamente.
	now = now.Add(31 * time.Second)
	d.ObserveTTFT(domain.ModelDeepSeekV3, 920*time.Millisecond)
	require.Len(t, fired, 2)

	// Modo SingleBreachTTFT dispara na primeira violação.
	var single []Alert
	ds, err := New(Options{SingleBreachTTFT: true, Now: func() time.Time { return now }, OnAlert: func(a Alert) { single = append(single, a) }})
	require.NoError(t, err)
	ds.ObserveTTFT(domain.ModelQwen25, 850*time.Millisecond)
	require.Len(t, single, 1)
	assert.Equal(t, ViolationTTFT, single[0].Kind)
}

func TestDetector_ErrorRateWindowExpiryAndCanceledIgnored(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var fired []Alert
	d, err := New(Options{
		Window:       time.Minute,
		MaxErrorRate: 0.01,
		MinSamples:   20,
		Cooldown:     10 * time.Second,
		Now:          func() time.Time { return now },
		OnAlert:      func(a Alert) { fired = append(fired, a) },
	})
	require.NoError(t, err)

	// context.Canceled não conta como erro de SLA.
	for range 19 {
		d.LLMRequest(domain.ModelDeepSeekV3, nil)
	}
	d.LLMRequest(domain.ModelDeepSeekV3, context.Canceled)
	assert.Empty(t, fired)
	assert.Zero(t, d.Snapshot(domain.ModelDeepSeekV3).Errors)

	// 1 erro em 21 amostras (~4.76% > 1%) dispara ViolationErrorRate.
	d.LLMRequest(domain.ModelDeepSeekV3, errors.New("upstream 502"))
	require.Len(t, fired, 1)
	assert.Equal(t, ViolationErrorRate, fired[0].Kind)
	assert.Greater(t, fired[0].Observed, 0.01)

	// Após expirar a janela, amostras antigas saem e novo tráfego saudável não alerta.
	now = now.Add(61 * time.Second)
	for range 20 {
		d.LLMRequest(domain.ModelDeepSeekV3, nil)
	}
	assert.Len(t, fired, 1)
	assert.Zero(t, d.Snapshot(domain.ModelDeepSeekV3).Errors)
}

func TestDetector_Concurrency(t *testing.T) {
	d, err := New(Options{MinSamples: 5, Cooldown: time.Millisecond})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 25 {
				d.ObserveTTFT(domain.ModelDeepSeekV3, time.Duration(i*50)*time.Millisecond)
				if i%5 == 0 {
					d.LLMRequest(domain.ModelDeepSeekV3, errors.New("err"))
				} else {
					d.LLMRequest(domain.ModelDeepSeekV3, nil)
				}
				_ = d.Snapshot(domain.ModelDeepSeekV3)
			}
		}()
	}
	wg.Wait()
	assert.NotEmpty(t, d.Alerts())
}
