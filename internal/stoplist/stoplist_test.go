package stoplist

import (
	"strconv"
	"sync"
	"testing"
)

func TestStopListConcurrentAddRemoveContains(t *testing.T) {
	sl := New()

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()

			word := "word-" + strconv.Itoa(i)
			sl.Add(word)

			if !sl.Contains(word) {
				t.Errorf("%s should exist", word)
			}

			sl.Remove(word)
		}()
	}

	wg.Wait()

	if got := sl.List(); len(got) != 0 {
		t.Fatalf("list len = %d, want 0", len(got))
	}
}
