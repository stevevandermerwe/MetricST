package web

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/metricst/logexport/internal/duckdb"
	"github.com/metricst/logexport/internal/ops"
)

// ── helpers ───────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// noDataResponse is returned when the data directory is empty.
var noDataSummary = []duckdb.SummaryRow{}
var noDataLog = []duckdb.LogRow{}
var noDataErrors = []duckdb.ServiceErrorRow{}

// ── JSON handlers ─────────────────────────────────────────────────────────────

// GET /api/config — returns non-sensitive config values so the UI can display them.
func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{
		"postgres_dsn": s.cfg.PostgresDSN,
		"output_dir":   s.cfg.OutputDir,
		"port":         s.cfg.Port,
	})
}

// GET /api/summary
func (s *Server) handleSummary(w http.ResponseWriter, r *http.Request) {
	if !duckdb.HasData(s.cfg.OutputDir) {
		writeJSON(w, noDataSummary)
		return
	}
	db, err := duckdb.Open()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer db.Close()

	rows, err := duckdb.QuerySummary(r.Context(), db, s.cfg.OutputDir)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataSummary
	}
	writeJSON(w, rows)
}

// GET /api/errors
func (s *Server) handleErrors(w http.ResponseWriter, r *http.Request) {
	if !duckdb.HasData(s.cfg.OutputDir) {
		writeJSON(w, noDataErrors)
		return
	}
	db, err := duckdb.Open()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer db.Close()

	rows, err := duckdb.QueryErrorsByService(r.Context(), db, s.cfg.OutputDir)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataErrors
	}
	writeJSON(w, rows)
}

// GET /api/recent?n=N   (default 20)
func (s *Server) handleRecent(w http.ResponseWriter, r *http.Request) {
	limit := 20
	if v := r.URL.Query().Get("n"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}

	if !duckdb.HasData(s.cfg.OutputDir) {
		writeJSON(w, noDataLog)
		return
	}
	db, err := duckdb.Open()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer db.Close()

	rows, err := duckdb.QueryRecentErrors(r.Context(), db, s.cfg.OutputDir, limit)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataLog
	}
	writeJSON(w, rows)
}

// GET /api/trace?id=<traceID>
func (s *Server) handleTrace(w http.ResponseWriter, r *http.Request) {
	traceID := r.URL.Query().Get("id")
	if traceID == "" {
		writeJSONError(w, http.StatusBadRequest, "missing query parameter: id")
		return
	}

	if !duckdb.HasData(s.cfg.OutputDir) {
		writeJSON(w, noDataLog)
		return
	}
	db, err := duckdb.Open()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer db.Close()

	rows, err := duckdb.QueryByTraceID(r.Context(), db, s.cfg.OutputDir, traceID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataLog
	}
	writeJSON(w, rows)
}

// GET /api/col?column=X&value=Y&like=true&limit=100
func (s *Server) handleCol(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	column := q.Get("column")
	value := q.Get("value")
	if column == "" || value == "" {
		writeJSONError(w, http.StatusBadRequest, "missing query parameters: column and value are required")
		return
	}

	limit := 0
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	useLike := q.Get("like") == "true"
	useRegex := q.Get("regex") == "true"
	fromDate := q.Get("from")
	toDate := q.Get("to")
	extractField := q.Get("extract")

	if !duckdb.HasData(s.cfg.OutputDir) {
		writeJSON(w, noDataLog)
		return
	}
	db, err := duckdb.Open()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer db.Close()

	rows, err := duckdb.QueryByColumn(r.Context(), db, s.cfg.OutputDir, duckdb.ColumnQuery{
		Column:       column,
		Value:        value,
		Limit:        limit,
		UseLike:      useLike,
		UseRegex:     useRegex,
		FromDate:     fromDate,
		ToDate:       toDate,
		ExtractField: extractField,
	})
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if rows == nil {
		rows = noDataLog
	}
	writeJSON(w, rows)
}

// ── SSE helpers ───────────────────────────────────────────────────────────────

// sseFlush sends a single SSE data line and flushes immediately.
func sseFlush(w http.ResponseWriter, f http.Flusher, v any) {
	data, _ := json.Marshal(v)
	fmt.Fprintf(w, "data: %s\n\n", data)
	f.Flush()
}

// ── SSE handlers ──────────────────────────────────────────────────────────────

// GET /api/seed
// Streams SSE progress events while generating 1 M synthetic records.
func (s *Server) handleSeed(w http.ResponseWriter, r *http.Request) {
	f, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // disable nginx buffering

	start := time.Now()

	err := ops.RunSeed(r.Context(), s.cfg, func(done, total int64) {
		pct := done * 100 / total
		sseFlush(w, f, map[string]any{
			"type":  "progress",
			"done":  done,
			"total": total,
			"pct":   pct,
		})
	})

	if err != nil {
		sseFlush(w, f, map[string]any{"type": "error", "message": err.Error()})
		return
	}
	sseFlush(w, f, map[string]any{
		"type":    "done",
		"total":   ops.SeedTotal,
		"elapsed": time.Since(start).Round(time.Millisecond).String(),
	})
}

// GET /api/seed-db
// Streams SSE progress events while inserting 100 000 synthetic records into PostgreSQL.
func (s *Server) handleSeedDB(w http.ResponseWriter, r *http.Request) {
	f, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	start := time.Now()

	err := ops.RunSeedDB(r.Context(), s.cfg, func(done, total int64) {
		pct := done * 100 / total
		sseFlush(w, f, map[string]any{
			"type":  "progress",
			"done":  done,
			"total": total,
			"pct":   pct,
		})
	})

	if err != nil {
		sseFlush(w, f, map[string]any{"type": "error", "message": err.Error()})
		return
	}
	sseFlush(w, f, map[string]any{
		"type":    "done",
		"total":   ops.SeedDBTotal,
		"elapsed": time.Since(start).Round(time.Millisecond).String(),
	})
}

// GET /api/export?mode=full|incremental
// Streams SSE progress events while exporting rows from PostgreSQL.
func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) {
	f, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	mode := r.URL.Query().Get("mode")
	if mode != "incremental" {
		mode = "full"
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	start := time.Now()

	err := ops.RunExport(r.Context(), s.cfg, mode, func(done int64) {
		sseFlush(w, f, map[string]any{
			"type": "progress",
			"done": done,
		})
	})

	if err != nil {
		sseFlush(w, f, map[string]any{"type": "error", "message": err.Error()})
		return
	}
	sseFlush(w, f, map[string]any{
		"type":    "done",
		"elapsed": time.Since(start).Round(time.Millisecond).String(),
	})
}
