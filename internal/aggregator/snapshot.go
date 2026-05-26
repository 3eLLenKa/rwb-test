package aggregator

import (
	"sync/atomic"
	"time"
)

// QueryCount is a query and its rolling count.
type QueryCount struct {
	Query string `json:"query"`
	Count int64  `json:"count"`
}

// TopSnapshot is a cached Top-N response payload.
type TopSnapshot struct {
	Items       []QueryCount `json:"items"`
	GeneratedAt time.Time    `json:"generated_at"`
}

// TopCache stores the current immutable Top-N snapshot.
type TopCache struct {
	v atomic.Value
}

// NewTopCache creates an empty TopCache.
func NewTopCache() *TopCache {
	c := &TopCache{}
	c.Store(&TopSnapshot{Items: []QueryCount{}, GeneratedAt: time.Now().UTC()})
	return c
}

// Store publishes a new snapshot.
func (c *TopCache) Store(s *TopSnapshot) {
	if s == nil {
		return
	}
	c.v.Store(s)
}

// TopN returns a zero-copy view of the first n items.
func (c *TopCache) TopN(n int) *TopSnapshot {
	v := c.v.Load()
	if v == nil {
		return &TopSnapshot{Items: []QueryCount{}, GeneratedAt: time.Now().UTC()}
	}
	s := v.(*TopSnapshot)
	if n < 0 {
		n = 0
	}
	if n > len(s.Items) {
		n = len(s.Items)
	}
	return &TopSnapshot{Items: s.Items[:n], GeneratedAt: s.GeneratedAt}
}
