package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"trending/internal/aggregator"
	"trending/internal/metrics"
	"trending/internal/stoplist"
)

type handlers struct {
	agg   *aggregator.Aggregator
	cache *aggregator.TopCache
	sl    *stoplist.StopList
	pool  sync.Pool
}

type stopWordRequest struct {
	Word string `json:"word"`
}

type stopWordMutationResponse struct {
	Word    string `json:"word"`
	Added   bool   `json:"added,omitempty"`
	Removed bool   `json:"removed,omitempty"`
}

type stopWordListResponse struct {
	Items []string `json:"items"`
}

type statusResponse struct {
	Status string `json:"status"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func newHandlers(agg *aggregator.Aggregator, cache *aggregator.TopCache, sl *stoplist.StopList) *handlers {
	return &handlers{
		agg:   agg,
		cache: cache,
		sl:    sl,
		pool: sync.Pool{New: func() any {
			return new(bytes.Buffer)
		}},
	}
}

func (h *handlers) top(w http.ResponseWriter, r *http.Request) {
	limit := 10

	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be between 1 and 100"}, &h.pool)
			return
		}

		limit = n
	}

	snapshot := h.cache.TopN(limit)
	metrics.TopCacheAge.Set(time.Since(snapshot.GeneratedAt).Seconds())

	w.Header().Set("Cache-Control", "public, max-age=1")

	writeJSON(w, http.StatusOK, snapshot, &h.pool)
}

func (h *handlers) addStopWord(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var req stopWordRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"}, &h.pool)
		return
	}

	word := strings.TrimSpace(req.Word)
	if word == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "word is required"}, &h.pool)
		return
	}

	h.sl.Add(word)

	writeJSON(w, http.StatusCreated, stopWordMutationResponse{Word: stoplist.Normalize(word), Added: true}, &h.pool)
}

func (h *handlers) removeStopWord(w http.ResponseWriter, r *http.Request) {
	word := chi.URLParam(r, "word")
	if !h.sl.Remove(word) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "word not found"}, &h.pool)
		return
	}

	writeJSON(w, http.StatusOK, stopWordMutationResponse{Word: stoplist.Normalize(word), Removed: true}, &h.pool)
}

func (h *handlers) listStopWords(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, stopWordListResponse{Items: h.sl.List()}, &h.pool)
}

func (h *handlers) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, statusResponse{Status: "ok"}, &h.pool)
}

func (h *handlers) ready(w http.ResponseWriter, _ *http.Request) {
	if !h.agg.Ready() {
		writeJSON(w, http.StatusServiceUnavailable, statusResponse{Status: "warming_up"}, &h.pool)
		return
	}

	writeJSON(w, http.StatusOK, statusResponse{Status: "ready"}, &h.pool)
}

func writeJSON(w http.ResponseWriter, status int, v any, pool *sync.Pool) {
	buf := pool.Get().(*bytes.Buffer)
	buf.Reset()

	defer pool.Put(buf)

	if err := json.NewEncoder(buf).Encode(v); err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_, _ = w.Write(buf.Bytes())
}
