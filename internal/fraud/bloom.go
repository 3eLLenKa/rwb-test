package fraud

import (
	"context"
	"sync"
	"time"

	"trending/pkg/bloom"
)

type SessionBloomFilter struct {
	mu  sync.Mutex
	bf  *bloom.Filter
	ttl time.Duration
}

func NewSessionBloomFilter(capacity uint64, fpRate float64) *SessionBloomFilter {
	return &SessionBloomFilter{
		bf:  bloom.New(capacity, fpRate),
		ttl: 5 * time.Minute,
	}
}

func (f *SessionBloomFilter) Name() string { return "fraud_dedup" }

func (f *SessionBloomFilter) Allow(e *Event) bool {
	if e.SessionID == "" || e.QueryNorm == "" {
		return false
	}
	key := e.SessionID + "|" + e.QueryNorm
	f.mu.Lock()
	existed := f.bf.TestAndAdd(key)
	f.mu.Unlock()

	return !existed
}

func (f *SessionBloomFilter) StartReset(ctx context.Context) {
	ticker := time.NewTicker(f.ttl)

	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			f.mu.Lock()
			f.bf.Reset()
			f.mu.Unlock()
		}
	}
}

func (f *SessionBloomFilter) Reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bf.Reset()
}
