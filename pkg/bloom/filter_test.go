package bloom

import (
	"strconv"
	"testing"
)

func TestFilterFalsePositiveRateWithinExpectedBounds(t *testing.T) {
	n := 10000
	f := New(uint64(n), 0.01)

	for i := 0; i < n; i++ {
		f.TestAndAdd("key-" + strconv.Itoa(i))
	}

	falsePositives := 0
	trials := 1_000

	for i := 0; i < trials; i++ {
		if f.TestAndAdd("other-" + strconv.Itoa(i)) {
			falsePositives++
		}
	}

	rate := float64(falsePositives) / float64(trials)
	if rate > 0.03 {
		t.Fatalf("false positive rate %.4f exceeds bound", rate)
	}

	f.Reset()

	if f.TestAndAdd("key-1") {
		t.Fatal("key should not exist after reset")
	}
}
