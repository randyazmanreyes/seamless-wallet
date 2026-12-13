package ratelimit

import (
	"fmt"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTest(rate float64, burst int) (*Limiter, *clock) {
	c := &clock{t: time.Unix(1_000_000, 0)}
	l := New(rate, burst)
	l.now = c.now
	l.lastSweep = c.t
	return l, c
}

func TestBurstThenRefill(t *testing.T) {
	l, c := newTest(10, 20)
	for i := range 20 {
		if ok, _ := l.Allow("a"); !ok {
			t.Fatalf("request %d of the burst was refused", i)
		}
	}
	ok, wait := l.Allow("a")
	if ok || wait != 100*time.Millisecond {
		t.Fatalf("21st: ok=%v wait=%v, want refused with 100ms", ok, wait)
	}
	if ok, _ := l.Allow("b"); !ok {
		t.Fatal("another key was limited")
	}
	c.advance(100 * time.Millisecond)
	if ok, _ := l.Allow("a"); !ok {
		t.Fatal("token did not refill")
	}
}

func TestSlowLimiter(t *testing.T) {
	l, c := newTest(0.1, 1) // one per 10 s
	if ok, _ := l.Allow("ip"); !ok {
		t.Fatal("first refused")
	}
	if ok, wait := l.Allow("ip"); ok || wait != 10*time.Second {
		t.Fatalf("second: ok=%v wait=%v", ok, wait)
	}
	c.advance(10 * time.Second)
	if ok, _ := l.Allow("ip"); !ok {
		t.Fatal("refused after the interval")
	}
}

func TestIdleBucketsAreForgotten(t *testing.T) {
	l, c := newTest(10, 20)
	for i := range 1000 {
		l.Allow(string(rune('a'+i%26)) + string(rune(i)))
	}
	if l.Len() != 1000 {
		t.Fatalf("tracked %d keys", l.Len())
	}
	c.advance(2 * time.Minute)
	l.Allow("fresh")
	if l.Len() != 1 {
		t.Fatalf("idle keys kept: %d", l.Len())
	}
}

func TestKeyCap(t *testing.T) {
	l, c := newTest(1, 2)
	l.maxKeys = 3
	for _, k := range []string{"a", "b", "c"} {
		l.Allow(k)
	}
	// New keys past the cap share one bucket: two get through, then the
	// rest are refused, however many distinct keys are used.
	allowed := 0
	for i := range 100 {
		if ok, _ := l.Allow(fmt.Sprintf("new-%d", i)); ok {
			allowed++
		}
	}
	if allowed != 2 {
		t.Fatalf("new keys past the cap: %d allowed, want 2", allowed)
	}
	// Known keys keep their own buckets.
	if ok, _ := l.Allow("a"); !ok {
		t.Fatal("an existing client was locked out at the cap")
	}
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("an existing client escaped its own limit at the cap")
	}
	if n := l.Len(); n > 4 {
		t.Fatalf("tracked %d keys, cap is 3 plus the overflow bucket", n)
	}
	// Once idle keys are swept, new keys get their own buckets again.
	c.advance(2 * time.Minute)
	if ok, _ := l.Allow("later"); !ok {
		t.Fatal("new key refused after the sweep")
	}
	if ok, _ := l.Allow("later"); !ok {
		t.Fatal("new key did not get its own bucket after the sweep")
	}
}
