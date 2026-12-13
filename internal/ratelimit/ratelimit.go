// Package ratelimit is a small per-key token bucket limiter.
package ratelimit

import (
	"math"
	"sync"
	"time"
)

// DefaultMaxKeys caps the keys a Limiter tracks (a few MB at most).
const DefaultMaxKeys = 50_000

// overflowKey is the bucket shared by new keys once the cap is reached.
const overflowKey = "\x00overflow"

// Limiter allows Rate events per second per key, with bursts of up to
// Burst. Idle keys are forgotten, and at most maxKeys are tracked: once
// the cap is reached, keys without a bucket share one overflow bucket.
// Known keys keep their own buckets, and a flood of new keys is limited
// as if it were a single client instead of being let through.
type Limiter struct {
	rate    float64
	burst   float64
	maxKeys int
	now     func() time.Time

	mu        sync.Mutex
	buckets   map[string]*bucket
	lastSweep time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// New returns a limiter. rate is in events per second.
func New(rate float64, burst int) *Limiter {
	return &Limiter{rate: rate, burst: float64(burst), maxKeys: DefaultMaxKeys, now: time.Now, buckets: map[string]*bucket{}}
}

// Allow takes one token for key. When none is left it returns false and how
// long until one will be.
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweep(now)

	b, ok := l.buckets[key]
	if !ok && len(l.buckets) >= l.maxKeys {
		key = overflowKey
		b, ok = l.buckets[key]
	}
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	b.tokens = math.Min(l.burst, b.tokens+now.Sub(b.last).Seconds()*l.rate)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	wait := time.Duration((1 - b.tokens) / l.rate * float64(time.Second))
	return false, wait
}

// sweep drops buckets that have refilled completely: they behave exactly
// like a new bucket, so forgetting them changes nothing.
func (l *Limiter) sweep(now time.Time) {
	full := time.Duration(l.burst / l.rate * float64(time.Second))
	if now.Sub(l.lastSweep) < max(full, time.Minute) {
		return
	}
	l.lastSweep = now
	for k, b := range l.buckets {
		if now.Sub(b.last) >= full {
			delete(l.buckets, k)
		}
	}
}

// Len reports how many keys are tracked.
func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}
