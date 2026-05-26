package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"trending/internal/aggregator"
	"trending/internal/stoplist"
)

type Server struct {
	addr string
	srv  *http.Server
}

func NewServer(addr string, agg *aggregator.Aggregator, cache *aggregator.TopCache, sl *stoplist.StopList) *Server {
	r := chi.NewRouter()
	h := newHandlers(agg, cache, sl)

	r.Use(timeoutMiddleware(5 * time.Second))
	r.Use(loggingMiddleware)
	r.Get("/top", h.top)
	r.Post("/stoplist", h.addStopWord)
	r.Delete("/stoplist/{word}", h.removeStopWord)
	r.Get("/stoplist", h.listStopWords)
	r.Get("/health", h.health)
	r.Get("/ready", h.ready)

	return &Server{
		addr: addr,
		srv: &http.Server{
			Addr:              addr,
			Handler:           r,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
}

func (s *Server) Run() error {
	if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("api server failed", "err", err)
		return err
	}

	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}
