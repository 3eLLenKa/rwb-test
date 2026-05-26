package stoplist

import (
	"sort"
	"strings"
	"sync"
)

type StopList struct {
	m sync.Map
}

func New() *StopList {
	return &StopList{}
}

func (s *StopList) Add(word string) {
	word = normalize(word)

	if word == "" {
		return
	}

	s.m.Store(word, struct{}{})
}

func (s *StopList) Remove(word string) bool {
	word = normalize(word)
	if word == "" {
		return false
	}

	_, existed := s.m.LoadAndDelete(word)

	return existed
}

func (s *StopList) Contains(word string) bool {
	_, ok := s.m.Load(normalize(word))
	return ok
}

func (s *StopList) List() []string {
	var out []string

	s.m.Range(func(k, _ any) bool {
		out = append(out, k.(string))
		return true
	})

	sort.Strings(out)

	return out
}

func normalize(word string) string {
	return strings.TrimSpace(strings.ToLower(word))
}

func Normalize(word string) string {
	return normalize(word)
}
