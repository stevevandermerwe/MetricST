// Package web provides the embedded HTML dashboard and its HTTP handlers.
package web

import (
	"embed"
	"io/fs"
	"net/http"

	"github.com/metricst/logexport/config"
)

//go:embed static/index.html
var staticFS embed.FS

// Server holds the application config and serves the dashboard.
type Server struct {
	cfg *config.Config
}

// New creates a Server backed by cfg.
func New(cfg *config.Config) *Server {
	return &Server{cfg: cfg}
}

// Handler returns an http.Handler with all routes registered.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Static UI — serve the embedded index.html for any path not matched below.
	static, _ := fs.Sub(staticFS, "static")
	mux.Handle("GET /", http.FileServerFS(static))

	// Config endpoint (non-sensitive info).
	mux.HandleFunc("GET /api/config", s.handleConfig)

	// Data endpoints (JSON).
	mux.HandleFunc("GET /api/summary", s.handleSummary)
	mux.HandleFunc("GET /api/errors", s.handleErrors)
	mux.HandleFunc("GET /api/recent", s.handleRecent)
	mux.HandleFunc("GET /api/correlation", s.handleCorrelation)
	mux.HandleFunc("GET /api/col", s.handleCol)
	mux.HandleFunc("GET /api/field", s.handleField)

	// Operation endpoints (SSE progress stream).
	mux.HandleFunc("GET /api/seed", s.handleSeed)
	mux.HandleFunc("GET /api/seed-db", s.handleSeedDB)
	mux.HandleFunc("GET /api/export", s.handleExport)
	mux.HandleFunc("GET /api/import", s.handleImportCSV)

	return mux
}
