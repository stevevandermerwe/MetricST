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
var noDataErrors = []duckdb.PageErrorRow{}

// ── JSON handlers ─────────────────────────────────────────────────────────────

// GET /api/config — returns non-sensitive config values so the UI can display them.
func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{
		"postgres_dsn": s.cfg.PostgresDSN,
		"output_dir":   s.cfg.OutputDir,
		"port":         s.cfg.Port,
	})
}

// GET /api/summary?from=&to=
// from/to accept either a bare date (YYYY-MM-DD) or a full timestamp
// (RFC3339), letting the UI request whole-day ranges or precise presets
// like "last 1 hour".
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

	q := r.URL.Query()
	rows, err := duckdb.QuerySummary(r.Context(), db, s.cfg.OutputDir, q.Get("from"), q.Get("to"))
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataSummary
	}
	writeJSON(w, rows)
}

// GET /api/errors?from=&to=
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

	q := r.URL.Query()
	rows, err := duckdb.QueryErrorsByPage(r.Context(), db, s.cfg.OutputDir, q.Get("from"), q.Get("to"))
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataErrors
	}
	writeJSON(w, rows)
}

// GET /api/recent?n=N&from=&to=   (default N=20)
func (s *Server) handleRecent(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 20
	if v := q.Get("n"); v != "" {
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

	rows, err := duckdb.QueryRecentErrors(r.Context(), db, s.cfg.OutputDir, limit, q.Get("from"), q.Get("to"))
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataLog
	}
	writeJSON(w, rows)
}

// GET /api/correlation?id=<correlationID>
func (s *Server) handleCorrelation(w http.ResponseWriter, r *http.Request) {
	correlationID := r.URL.Query().Get("id")
	if correlationID == "" {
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

	rows, err := duckdb.QueryByCorrelationID(r.Context(), db, s.cfg.OutputDir, correlationID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = noDataLog
	}
	writeJSON(w, rows)
}

// GET /api/col?conditions=<json array of {column,operator,value}>&limit=100&from=&to=&extract=
func (s *Server) handleCol(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	conditionsRaw := q.Get("conditions")
	if conditionsRaw == "" {
		writeJSONError(w, http.StatusBadRequest, "missing query parameter: conditions")
		return
	}
	var conditions []duckdb.Condition
	if err := json.Unmarshal([]byte(conditionsRaw), &conditions); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid conditions JSON: "+err.Error())
		return
	}
	if len(conditions) == 0 {
		writeJSONError(w, http.StatusBadRequest, "at least one condition is required")
		return
	}

	limit := 0
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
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
		Conditions:   conditions,
		Limit:        limit,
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

// GET /api/field?id=<web_log_id>&column=row_data|stack_trace|sbs_responses
// Returns the full, untruncated value of a large text column for one record
// (list queries only return a truncated preview of these columns).
func (s *Server) handleField(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	idStr := q.Get("id")
	column := q.Get("column")
	if idStr == "" || column == "" {
		writeJSONError(w, http.StatusBadRequest, "missing query parameters: id and column are required")
		return
	}
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "id must be an integer")
		return
	}

	if !duckdb.HasData(s.cfg.OutputDir) {
		writeJSON(w, map[string]string{"value": ""})
		return
	}
	db, err := duckdb.Open()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer db.Close()

	value, err := duckdb.QueryFieldByID(r.Context(), db, s.cfg.OutputDir, id, column)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]string{"value": value})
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

// GET /api/import?path=<path-to-csv>
// Streams SSE progress events while importing a WebLogs-shaped CSV file directly into Parquet.
func (s *Server) handleImportCSV(w http.ResponseWriter, r *http.Request) {
	f, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	path := r.URL.Query().Get("path")
	if path == "" {
		http.Error(w, "missing query parameter: path", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	start := time.Now()

	err := ops.RunImportCSV(r.Context(), s.cfg, path, func(done int64) {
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
