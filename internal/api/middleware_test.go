package api

import (
	"testing"
	"time"
)

func TestSamplerLogsOncePerPeriod(t *testing.T) {
	s := &sampler{every: time.Minute}
	t0 := time.Unix(1_000_000, 0)
	if n, ok := s.take(t0); !ok || n != 0 {
		t.Fatalf("first: %d %v", n, ok)
	}
	for i := range 500 {
		if _, ok := s.take(t0.Add(time.Duration(i) * 100 * time.Millisecond)); ok {
			t.Fatalf("event %d logged within the period", i)
		}
	}
	if n, ok := s.take(t0.Add(time.Minute)); !ok || n != 500 {
		t.Fatalf("after the period: skipped=%d ok=%v, want 500 true", n, ok)
	}
}
