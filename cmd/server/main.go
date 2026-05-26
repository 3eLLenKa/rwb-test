package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"trending/internal/aggregator"
	"trending/internal/api"
	"trending/internal/config"
	"trending/internal/consumer"
	"trending/internal/fraud"
	"trending/internal/metrics"
	"trending/internal/stoplist"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sl := stoplist.New()
	agg := aggregator.New(sl)

	ipLimiter := fraud.NewIPRateLimiter(cfg.IPRateRPS, cfg.IPRateBurst)
	sessionFilter := fraud.NewSessionBloomFilter(cfg.BloomCapacity, cfg.BloomFPRate)
	burstDetector := fraud.NewBurstDetector(cfg.BurstThreshold)
	fraudPipeline := fraud.NewPipeline(ipLimiter, sessionFilter, burstDetector)

	kafkaConsumer := consumer.New(cfg, fraudPipeline, agg)

	go agg.StartRotation(ctx)
	go agg.StartRebuild(ctx, cfg.RebuildInterval)
	go ipLimiter.StartEviction(ctx)
	go sessionFilter.StartReset(ctx)
	go burstDetector.StartShift(ctx)

	warmUpCtx, cancelWarmUp := context.WithTimeout(ctx, 30*time.Second)
	if err := kafkaConsumer.WarmUp(warmUpCtx, cfg.WarmUpDuration); err != nil {
		slog.Warn("warmup incomplete", "err", err)
	}

	cancelWarmUp()

	agg.SetReady(true)

	go kafkaConsumer.Run(ctx)

	srv := api.NewServer(cfg.HTTPAddr, agg, agg.Cache(), sl)

	go func() {
		if err := srv.Run(); err != nil {
			slog.Error("api server failed", "err", err)
		}
	}()
	go metrics.Serve(ctx, cfg.MetricsAddr)

	<-ctx.Done()

	slog.Info("shutting down")

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Warn("api shutdown failed", "err", err)
	}
}
