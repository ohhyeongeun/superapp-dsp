package resilience

import (
	"sync"
	"time"
)

type bucket struct {
	tokens     float64
	lastRefill time.Time
}

// CallerRateLimiter enforces per-caller token-bucket QPS limits to prevent
// noisy-neighbor services from starving shared Online Feature Store capacity.
type CallerRateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]*bucket
}

func NewCallerRateLimiter(ratePerSec float64, burst int) *CallerRateLimiter {
	if ratePerSec <= 0 {
		ratePerSec = 1000
	}
	if burst <= 0 {
		burst = 100
	}
	return &CallerRateLimiter{
		rate:    ratePerSec,
		burst:   float64(burst),
		buckets: make(map[string]*bucket),
	}
}

func (rl *CallerRateLimiter) Allow(caller string) bool {
	now := time.Now()
	rl.mu.Lock()
	defer rl.mu.Unlock()

	b, ok := rl.buckets[caller]
	if !ok {
		rl.buckets[caller] = &bucket{
			tokens:     rl.burst - 1,
			lastRefill: now,
		}
		return true
	}

	elapsed := now.Sub(b.lastRefill).Seconds()
	b.tokens += elapsed * rl.rate
	if b.tokens > rl.burst {
		b.tokens = rl.burst
	}
	b.lastRefill = now

	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}
