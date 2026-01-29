package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/health"
	"github.com/aminshahid573/distributed-cache/internal/logging"
	"github.com/aminshahid573/distributed-cache/internal/node"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// HTTPServer implements the HTTP API.
type HTTPServer struct {
	node          *node.Node
	server        *http.Server
	healthChecker *health.Checker
	logger        *slog.Logger
	port          int
}

// NewHTTPServer creates a new HTTP server.
func NewHTTPServer(node *node.Node, healthChecker *health.Checker, port int, logger *slog.Logger) *HTTPServer {
	if logger == nil {
		logger = slog.Default()
	}

	mux := http.NewServeMux()
	s := &HTTPServer{
		node:          node,
		healthChecker: healthChecker,
		logger:        logger,
		port:          port,
		server: &http.Server{
			Addr:    fmt.Sprintf(":%d", port),
			Handler: logging.HTTPMiddleware(logger)(mux),
		},
	}

	// Register routes
	mux.HandleFunc("GET /v1/cache/{key}", s.handleGet)
	mux.HandleFunc("PUT /v1/cache/{key}", s.handleSet)
	mux.HandleFunc("DELETE /v1/cache/{key}", s.handleDelete)

	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /ready", s.handleReady)
	mux.Handle("GET /metrics", promhttp.Handler())

	return s
}

// Start starts the HTTP server.
func (s *HTTPServer) Start() error {
	s.logger.Info("starting HTTP server", slog.Int("port", s.port))

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("HTTP server failed", slog.String("error", err.Error()))
		}
	}()

	return nil
}

// Stop stops the HTTP server.
func (s *HTTPServer) Stop(ctx context.Context) error {
	s.logger.Info("stopping HTTP server")
	return s.server.Shutdown(ctx)
}

func (s *HTTPServer) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		http.Error(w, "key is required", http.StatusBadRequest)
		return
	}

	val, found, err := s.node.HandleGet(r.Context(), key)
	if err != nil {
		s.logger.Error("HandleGet failed", slog.String("error", err.Error()))
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	w.Write(val)
}

func (s *HTTPServer) handleSet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		http.Error(w, "key is required", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	// Parse TTL from header or query param (optional)
	ttl := time.Duration(0)
	ttlStr := r.Header.Get("X-Cache-TTL")
	if ttlStr != "" {
		ttlSec, err := strconv.Atoi(ttlStr)
		if err == nil {
			ttl = time.Duration(ttlSec) * time.Second
		}
	}

	err = s.node.HandleSet(r.Context(), key, body, ttl)
	if err != nil {
		s.logger.Error("HandleSet failed", slog.String("error", err.Error()))
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (s *HTTPServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		http.Error(w, "key is required", http.StatusBadRequest)
		return
	}

	deleted, err := s.node.HandleDelete(r.Context(), key)
	if err != nil {
		s.logger.Error("HandleDelete failed", slog.String("error", err.Error()))
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	if !deleted {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	status := s.healthChecker.CheckLiveness(r.Context())
	writeJSON(w, status)
}

func (s *HTTPServer) handleReady(w http.ResponseWriter, r *http.Request) {
	status := s.healthChecker.CheckReadiness(r.Context())
	if status.Status != "healthy" {
		w.WriteHeader(http.StatusServiceUnavailable)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	writeJSON(w, status)
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}
