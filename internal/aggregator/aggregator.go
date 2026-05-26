package aggregator

import (
	"container/heap"
	"context"
	"sort"
	"sync/atomic"
	"time"

	"trending/internal/metrics"
	"trending/internal/stoplist"
)

const maxK = 1000

// Aggregator stores rolling search-query counts.
type Aggregator struct {
	shards   [NumShards]Shard
	stoplist *stoplist.StopList
	cache    *TopCache
	ready    atomic.Bool
}

// New creates an Aggregator.
func New(sl *stoplist.StopList) *Aggregator {
	a := &Aggregator{stoplist: sl, cache: NewTopCache()}
	for i := range a.shards {
		a.shards[i].counts = make(map[string]*[NumBuckets]int64)
	}
	return a
}

// Record increments the rolling counter for query.
func (a *Aggregator) Record(query string) {
	if query == "" {
		return
	}
	idx := fnv32a(query) & (NumShards - 1)
	a.shards[idx].Increment(query)
}

// Cache returns the TopCache.
func (a *Aggregator) Cache() *TopCache {
	return a.cache
}

// Ready reports whether warmup has completed.
func (a *Aggregator) Ready() bool {
	return a.ready.Load()
}

// SetReady updates readiness state.
func (a *Aggregator) SetReady(v bool) {
	a.ready.Store(v)
}

// StartRotation rotates all shards every BucketSeconds seconds.
func (a *Aggregator) StartRotation(ctx context.Context) {
	ticker := time.NewTicker(BucketSeconds * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.RotateAll()
		}
	}
}

// RotateAll rotates every shard sequentially.
func (a *Aggregator) RotateAll() {
	for i := range a.shards {
		a.shards[i].Rotate()
	}
}

// StartRebuild rebuilds the Top-N cache on interval.
func (a *Aggregator) StartRebuild(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.RebuildTop()
		}
	}
}

// RebuildTop recomputes the cached top queries.
func (a *Aggregator) RebuildTop() {
	start := time.Now()
	h := &queryMinHeap{}
	heap.Init(h)
	var active int64
	for i := range a.shards {
		shard := &a.shards[i]
		shard.mu.RLock()
		for query, buckets := range shard.counts {
			if a.stoplist.Contains(query) {
				continue
			}
			var total int64
			for j := 0; j < NumBuckets; j++ {
				total += buckets[j]
			}
			if total == 0 {
				continue
			}
			active++
			item := QueryCount{Query: query, Count: total}
			if h.Len() < maxK {
				heap.Push(h, item)
			} else if total > (*h)[0].Count {
				(*h)[0] = item
				heap.Fix(h, 0)
			}
		}
		shard.mu.RUnlock()
	}
	items := []QueryCount(*h)
	sort.Slice(items, func(i, j int) bool {
		if items[i].Count == items[j].Count {
			return items[i].Query < items[j].Query
		}
		return items[i].Count > items[j].Count
	})
	now := time.Now().UTC()
	a.cache.Store(&TopSnapshot{Items: items, GeneratedAt: now})
	metrics.ActiveQueries.Set(float64(active))
	metrics.TopCacheAge.Set(0)
	metrics.RebuildDuration.Observe(time.Since(start).Seconds())
}

func fnv32a(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

type queryMinHeap []QueryCount

func (h queryMinHeap) Len() int           { return len(h) }
func (h queryMinHeap) Less(i, j int) bool { return h[i].Count < h[j].Count }
func (h queryMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *queryMinHeap) Push(x any) {
	*h = append(*h, x.(QueryCount))
}

func (h *queryMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}
