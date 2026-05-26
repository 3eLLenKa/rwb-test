package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	KafkaBrokers   []string
	KafkaTopic     string
	KafkaGroupID   string
	KafkaBatchSize int
	WarmUpDuration time.Duration

	RebuildInterval time.Duration

	IPRateRPS      float64
	IPRateBurst    int
	BurstThreshold float64
	BloomCapacity  uint64
	BloomFPRate    float64

	HTTPAddr    string
	MetricsAddr string
}

func Load() Config {
	return Config{
		KafkaBrokers:    splitEnv("KAFKA_BROKERS", "localhost:9092"),
		KafkaTopic:      strEnv("KAFKA_TOPIC", "search-events"),
		KafkaGroupID:    strEnv("KAFKA_GROUP_ID", "trending-service"),
		KafkaBatchSize:  intEnv("KAFKA_BATCH_SIZE", 500),
		WarmUpDuration:  durationEnv("WARMUP_DURATION", 5*time.Minute),
		RebuildInterval: durationEnv("REBUILD_INTERVAL", time.Second),
		IPRateRPS:       floatEnv("FRAUD_IP_RPS", 10),
		IPRateBurst:     intEnv("FRAUD_IP_BURST", 20),
		BurstThreshold:  floatEnv("FRAUD_BURST_THRESHOLD", 5.0),
		BloomCapacity:   uintEnv("BLOOM_CAPACITY", 1_000_000),
		BloomFPRate:     floatEnv("BLOOM_FP_RATE", 0.01),
		HTTPAddr:        strEnv("HTTP_ADDR", ":8080"),
		MetricsAddr:     strEnv("METRICS_ADDR", ":9090"),
	}
}

func strEnv(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}

	return def
}

func splitEnv(key, def string) []string {
	raw := strEnv(key, def)
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))

	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}

	return out
}

func intEnv(key string, def int) int {
	v, err := strconv.Atoi(strEnv(key, ""))
	if err != nil {
		return def
	}

	return v
}

func uintEnv(key string, def uint64) uint64 {
	v, err := strconv.ParseUint(strEnv(key, ""), 10, 64)
	if err != nil {
		return def
	}

	return v
}

func floatEnv(key string, def float64) float64 {
	v, err := strconv.ParseFloat(strEnv(key, ""), 64)
	if err != nil {
		return def
	}

	return v
}

func durationEnv(key string, def time.Duration) time.Duration {
	raw := strEnv(key, "")
	if raw == "" {
		return def
	}

	d, err := time.ParseDuration(raw)
	if err == nil {
		return d
	}

	secs, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}

	return time.Duration(secs) * time.Second
}
