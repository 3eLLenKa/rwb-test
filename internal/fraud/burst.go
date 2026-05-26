package fraud

import (
	"context"
	"sync"
	"time"
)

type BurstDetector struct {
	mu        sync.Mutex
	recent    map[string]int64
	baseline  map[string]int64
	threshold float64
}

func NewBurstDetector(threshold float64) *BurstDetector {
	if threshold <= 0 {
		threshold = 5.0
	}
	return &BurstDetector{
		recent:    make(map[string]int64),
		baseline:  make(map[string]int64),
		threshold: threshold,
	}
}

func (d *BurstDetector) Name() string { return "fraud_burst" }

func (d *BurstDetector) Allow(e *Event) bool {
	if e.QueryNorm == "" {
		return false
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	d.recent[e.QueryNorm]++
	recent := d.recent[e.QueryNorm]
	baseline := d.baseline[e.QueryNorm]

	return !(baseline > 10 && float64(recent) > float64(baseline)*d.threshold)
}

func (d *BurstDetector) StartShift(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.Shift()
		}
	}
}

func (d *BurstDetector) Shift() {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.baseline = d.recent
	d.recent = make(map[string]int64, len(d.baseline))
}
