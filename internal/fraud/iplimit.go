package fraud

import (
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type IPRateLimiter struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
	lastSeen map[string]time.Time
	rps      float64
	burst    int
}

func NewIPRateLimiter(rps float64, burst int) *IPRateLimiter {
	if rps <= 0 {
		rps = 10
	}
	if burst <= 0 {
		burst = 20
	}

	return &IPRateLimiter{
		limiters: make(map[string]*rate.Limiter),
		lastSeen: make(map[string]time.Time),
		rps:      rps,
		burst:    burst,
	}
}

func (l *IPRateLimiter) Name() string { return "fraud_ip" }

func (l *IPRateLimiter) Allow(e *Event) bool {
	if e.IP == "" {
		return false
	}

	now := time.Now()

	l.mu.Lock()
	lim := l.limiters[e.IP]

	if lim == nil {
		lim = rate.NewLimiter(rate.Limit(l.rps), l.burst)
		l.limiters[e.IP] = lim
	}

	l.lastSeen[e.IP] = now
	l.mu.Unlock()

	return lim.Allow()
}

func (l *IPRateLimiter) StartEviction(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			l.evict(now)
		}
	}
}

func (l *IPRateLimiter) evict(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for ip, seen := range l.lastSeen {
		if now.Sub(seen) > 10*time.Minute {
			delete(l.lastSeen, ip)
			delete(l.limiters, ip)
		}
	}
}
