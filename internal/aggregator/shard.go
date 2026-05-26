// Package aggregator keeps rolling per-query counters and cached top snapshots.
package aggregator

import "sync"

const (
	// NumShards is the number of independent counter shards.
	NumShards = 256
	// NumBuckets is the number of ring-buffer buckets per query.
	NumBuckets = 30
	// BucketSeconds is the duration represented by each bucket.
	BucketSeconds = 10
)

type cacheLine [64]byte

// Shard stores query counters for one hash shard.
type Shard struct {
	_      cacheLine
	mu     sync.RWMutex
	counts map[string]*[NumBuckets]int64
	curIdx int
	_      cacheLine
}

func (s *Shard) init() {
	if s.counts == nil {
		s.counts = make(map[string]*[NumBuckets]int64)
	}
}

// Increment adds one count for query in the current bucket.
func (s *Shard) Increment(query string) {
	s.mu.Lock()
	s.init()
	buckets := s.counts[query]
	if buckets == nil {
		buckets = &[NumBuckets]int64{}
		s.counts[query] = buckets
	}
	buckets[s.curIdx]++
	s.mu.Unlock()
}

// Rotate advances the shard ring and clears the next bucket.
func (s *Shard) Rotate() {
	s.mu.Lock()
	s.init()
	next := (s.curIdx + 1) % NumBuckets
	for query, buckets := range s.counts {
		buckets[next] = 0
		var total int64
		for i := 0; i < NumBuckets; i++ {
			total += buckets[i]
		}
		if total == 0 {
			delete(s.counts, query)
		}
	}
	s.curIdx = next
	s.mu.Unlock()
}

// Sum returns the rolling total for query.
func (s *Shard) Sum(query string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	buckets := s.counts[query]
	if buckets == nil {
		return 0
	}
	var total int64
	for i := 0; i < NumBuckets; i++ {
		total += buckets[i]
	}
	return total
}
