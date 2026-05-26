package fraud

import (
	"testing"
	"time"
)

func TestIPRateLimiterBlocksAfterThresholdAllowsAfterCooldown(t *testing.T) {
	limiter := NewIPRateLimiter(10, 2)
	e := &Event{IP: "127.0.0.1"}

	if !limiter.Allow(e) || !limiter.Allow(e) {
		t.Fatal("initial burst should be allowed")
	}

	if limiter.Allow(e) {
		t.Fatal("third immediate event should be blocked")
	}

	time.Sleep(120 * time.Millisecond)
	if !limiter.Allow(e) {
		t.Fatal("event after token refill should be allowed")
	}
}

func TestBurstDetectorAllowsNormalTrafficBlocksBurst(t *testing.T) {
	d := NewBurstDetector(2)
	e := &Event{QueryNorm: "nike"}

	for i := 0; i < 11; i++ {
		if !d.Allow(e) {
			t.Fatal("baseline warmup should be allowed")
		}
	}

	d.Shift()
	for i := 0; i < 22; i++ {
		if !d.Allow(e) {
			t.Fatalf("event %d should still be allowed", i)
		}
	}

	if d.Allow(e) {
		t.Fatal("burst event should be blocked")
	}
}

func TestSessionBloomFilterDeduplicatesSameSessionQuery(t *testing.T) {
	f := NewSessionBloomFilter(1000, 0.01)
	e := &Event{SessionID: "s1", QueryNorm: "nike"}

	if !f.Allow(e) {
		t.Fatal("first event should be allowed")
	}
	if f.Allow(e) {
		t.Fatal("duplicate event should be blocked")
	}
	if !f.Allow(&Event{SessionID: "s1", QueryNorm: "dress"}) {
		t.Fatal("different query should be allowed")
	}
}
