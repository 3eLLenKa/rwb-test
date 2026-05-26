package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"trending/internal/aggregator"
	"trending/internal/config"
	"trending/internal/fraud"
	"trending/internal/metrics"
)

type Consumer struct {
	reader    *kafka.Reader
	pipeline  *fraud.Pipeline
	agg       *aggregator.Aggregator
	batchSize int
}

func New(cfg config.Config, pipeline *fraud.Pipeline, agg *aggregator.Aggregator) *Consumer {
	batchSize := cfg.KafkaBatchSize
	if batchSize <= 0 {
		batchSize = 500
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.KafkaBrokers,
		Topic:          cfg.KafkaTopic,
		GroupID:        cfg.KafkaGroupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0,
		StartOffset:    kafka.LastOffset,
	})

	return &Consumer{reader: reader, pipeline: pipeline, agg: agg, batchSize: batchSize}
}

func (c *Consumer) Run(ctx context.Context) {
	defer func() {
		if err := c.reader.Close(); err != nil {
			slog.Warn("kafka reader close failed", "err", err)
		}
	}()

	backoff := time.Second

	for {
		if err := c.processBatch(ctx); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}

			slog.Warn("kafka batch failed", "err", err, "backoff", backoff)

			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}

		backoff = time.Second
	}
}

func (c *Consumer) WarmUp(ctx context.Context, lookback time.Duration) error {
	if lookback <= 0 {
		lookback = 5 * time.Minute
	}

	cfg := c.reader.Config()
	if len(cfg.Brokers) == 0 {
		return errors.New("no kafka brokers configured")
	}

	deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	partitions, err := lookupPartitions(deadline, cfg.Brokers, cfg.Topic)
	if err != nil {
		return fmt.Errorf("lookup partitions: %w", err)
	}

	seen := make(map[int]struct{}, len(partitions))
	var ids []int

	for _, partition := range partitions {
		if partition.Topic != cfg.Topic {
			continue
		}

		if _, ok := seen[partition.ID]; ok {
			continue
		}

		seen[partition.ID] = struct{}{}
		ids = append(ids, partition.ID)
	}

	errs := make(chan error, len(ids))
	var wg sync.WaitGroup

	for _, id := range ids {
		id := id
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.warmPartition(deadline, cfg, id, lookback); err != nil {
				errs <- err
			}
		}()
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		return err
	}

	return nil
}

func lookupPartitions(ctx context.Context, brokers []string, topic string) ([]kafka.Partition, error) {
	var lastErr error

	for _, broker := range brokers {
		partitions, err := kafka.LookupPartitions(ctx, "tcp", broker, topic)
		if err == nil {
			return partitions, nil
		}

		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("no kafka brokers configured")
	}

	return nil, lastErr
}

func (c *Consumer) warmPartition(ctx context.Context, cfg kafka.ReaderConfig, partition int, lookback time.Duration) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   cfg.Brokers,
		Topic:     cfg.Topic,
		Partition: partition,
		MinBytes:  1,
		MaxBytes:  cfg.MaxBytes,
	})

	defer func() {
		if err := reader.Close(); err != nil {
			slog.Warn("warmup reader close failed", "partition", partition, "err", err)
		}
	}()
	if err := reader.SetOffsetAt(ctx, time.Now().Add(-lookback)); err != nil {
		return fmt.Errorf("seek warmup offset partition %d: %w", partition, err)
	}

	for {
		fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
		msg, err := reader.FetchMessage(fetchCtx)
		cancel()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				stats := reader.Stats()
				if stats.Lag >= 0 && stats.Lag < 100 {
					return nil
				}

				if ctx.Err() != nil {
					return nil
				}
				continue
			}
			return err
		}

		c.handleMessage(msg)
		if stats := reader.Stats(); stats.Lag >= 0 && stats.Lag < 100 {
			return nil
		}
	}
}

func (c *Consumer) processBatch(ctx context.Context) error {
	messages := make([]kafka.Message, 0, c.batchSize)

	for len(messages) < c.batchSize {
		fetchCtx := ctx
		cancel := func() {}

		if len(messages) > 0 {
			fetchCtx, cancel = context.WithTimeout(ctx, 10*time.Millisecond)
		}

		msg, err := c.reader.FetchMessage(fetchCtx)
		cancel()

		if err != nil {
			if len(messages) > 0 {
				break
			}
			return err
		}

		c.handleMessage(msg)
		messages = append(messages, msg)
	}

	if len(messages) == 0 {
		return nil
	}

	if err := c.reader.CommitMessages(context.Background(), messages...); err != nil {
		return fmt.Errorf("commit messages: %w", err)
	}

	stats := c.reader.Stats()
	partition := stats.Partition
	if partition == "" {
		partition = strconv.Itoa(msgPartition(messages[len(messages)-1]))
	}

	metrics.ConsumerLag.WithLabelValues(partition).Set(float64(stats.Lag))

	return nil
}

func msgPartition(msg kafka.Message) int {
	return msg.Partition
}

func (c *Consumer) handleMessage(msg kafka.Message) {
	var e fraud.Event
	if err := json.Unmarshal(msg.Value, &e); err != nil || !validEvent(&e) {
		metrics.EventsProcessed.WithLabelValues("invalid").Inc()
		return
	}

	if !c.pipeline.Process(&e) {
		metrics.EventsProcessed.WithLabelValues("fraud").Inc()
		return
	}

	c.agg.Record(e.QueryNorm)
	metrics.EventsProcessed.WithLabelValues("accepted").Inc()
}

func validEvent(e *fraud.Event) bool {
	return strings.TrimSpace(e.QueryNorm) != "" &&
		strings.TrimSpace(e.UserID) != "" &&
		strings.TrimSpace(e.SessionID) != "" &&
		strings.TrimSpace(e.IP) != "" &&
		e.TimestampMS > 0
}
