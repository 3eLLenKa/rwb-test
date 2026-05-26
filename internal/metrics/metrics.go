package metrics

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	EventsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{Name: "trending_events_processed_total"},
		[]string{"status"},
	)

	RebuildDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "trending_top_rebuild_duration_seconds",
		Buckets: []float64{.001, .005, .01, .025, .05, .1},
	})

	TopCacheAge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "trending_top_cache_age_seconds",
	})

	ConsumerLag = promauto.NewGaugeVec(
		prometheus.GaugeOpts{Name: "trending_consumer_lag_messages"},
		[]string{"partition"},
	)

	FraudDropped = promauto.NewCounterVec(
		prometheus.CounterOpts{Name: "trending_fraud_dropped_total"},
		[]string{"filter"},
	)

	ActiveQueries = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "trending_active_queries_total",
	})
)

func Handler() http.Handler {
	return promhttp.Handler()
}

func Serve(ctx context.Context, addr string) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", Handler())

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			slog.Warn("metrics shutdown failed", "err", err)
		}
	}()

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("metrics server failed", "err", err)
	}
}
