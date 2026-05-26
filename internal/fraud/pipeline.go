package fraud

import "trending/internal/metrics"

type Event struct {
	QueryNorm   string `json:"query_norm"`
	UserID      string `json:"user_id"`
	SessionID   string `json:"session_id"`
	IP          string `json:"ip"`
	TimestampMS int64  `json:"timestamp_ms"`
}

type Filter interface {
	Allow(e *Event) bool
	Name() string
}

type Pipeline struct {
	filters []Filter
}

func NewPipeline(filters ...Filter) *Pipeline {
	return &Pipeline{filters: filters}
}

func (p *Pipeline) Process(e *Event) bool {
	for _, f := range p.filters {
		if !f.Allow(e) {
			metrics.FraudDropped.WithLabelValues(f.Name()).Inc()
			return false
		}
	}
	return true
}
