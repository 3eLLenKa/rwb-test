package aggregator

import (
	"strconv"
	"testing"

	"trending/internal/stoplist"
)

func TestShardIncrementRotateSum(t *testing.T) {
	var s Shard
	s.Increment("nike")
	s.Increment("nike")
	if got := s.Sum("nike"); got != 2 {
		t.Fatalf("sum before rotate = %d, want 2", got)
	}
	for i := 0; i < NumBuckets-1; i++ {
		s.Rotate()
	}
	if got := s.Sum("nike"); got != 2 {
		t.Fatalf("sum before full expiry = %d, want 2", got)
	}
	s.Rotate()
	if got := s.Sum("nike"); got != 0 {
		t.Fatalf("sum after full expiry = %d, want 0", got)
	}
}

func TestAggregatorRecordRebuildAndStoplist(t *testing.T) {
	sl := stoplist.New()
	agg := New(sl)
	agg.Record("nike")
	agg.Record("nike")
	agg.Record("dress")
	sl.Add("spam")
	agg.Record("spam")
	agg.RebuildTop()
	top := agg.Cache().TopN(10)
	if len(top.Items) != 2 {
		t.Fatalf("len(top) = %d, want 2", len(top.Items))
	}
	if top.Items[0].Query != "nike" || top.Items[0].Count != 2 {
		t.Fatalf("top[0] = %+v, want nike:2", top.Items[0])
	}
	sl.Add("nike")
	agg.RebuildTop()
	top = agg.Cache().TopN(10)
	if len(top.Items) != 1 || top.Items[0].Query != "dress" {
		t.Fatalf("filtered top = %+v, want dress only", top.Items)
	}
	sl.Remove("nike")
	agg.RebuildTop()
	top = agg.Cache().TopN(10)
	if len(top.Items) != 2 || top.Items[0].Query != "nike" {
		t.Fatalf("unfiltered top = %+v, want nike restored without waiting", top.Items)
	}
}

func BenchmarkAggregatorRecord(b *testing.B) {
	agg := New(stoplist.New())
	queries := generateQueries(10_000)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			agg.Record(queries[i%len(queries)])
			i++
		}
	})
}

func generateQueries(n int) []string {
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = "query-" + strconv.Itoa(i)
	}
	return out
}
