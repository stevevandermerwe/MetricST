// Package duckdb — data.go provides result structs and data-returning query
// functions used by both the CLI tabwriter output and the HTTP JSON handlers.
package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
)

// ── Result types ──────────────────────────────────────────────────────────────

// SummaryRow holds one row of the day-level summary query.
type SummaryRow struct {
	Year  int    `json:"year"`
	Month int    `json:"month"`
	Day   int    `json:"day"`
	Level string `json:"level"`
	Count int64  `json:"count"`
}

// ServiceErrorRow holds one row of the errors-by-service query.
type ServiceErrorRow struct {
	Service string `json:"service"`
	Level   string `json:"level"`
	Count   int64  `json:"count"`
}

// LogRow holds one log record returned by trace/recent/col queries.
type LogRow struct {
	ID             int64  `json:"id"`
	Timestamp      string `json:"timestamp"`
	Level          string `json:"level"`
	Service        string `json:"service"`
	Message        string `json:"message"`
	TraceID        string `json:"trace_id"`
	PayloadPreview string `json:"payload_preview"`
}

// ── Helper ────────────────────────────────────────────────────────────────────

// HasData returns true if baseDir contains at least one .parquet file inside
// a Hive partition subtree, so callers can skip opening DuckDB when no data
// exists yet and avoid the "no files found" IO error from DuckDB.
func HasData(baseDir string) bool {
	matches, err := filepath.Glob(baseDir + "/year=*/month=*/day=*/*.parquet")
	return err == nil && len(matches) > 0
}

// ── Query functions ───────────────────────────────────────────────────────────

// QuerySummary returns record counts grouped by (year, month, day, level),
// ordered chronologically then by count descending.
func QuerySummary(ctx context.Context, db *sql.DB, baseDir string) ([]SummaryRow, error) {
	query := fmt.Sprintf(`
		SELECT   year, month, day, level, COUNT(*) AS cnt
		FROM     read_parquet('%s', hive_partitioning := true)
		GROUP BY year, month, day, level
		ORDER BY year, month, day, cnt DESC
	`, glob(baseDir))

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QuerySummary: %w", err)
	}
	defer rows.Close()

	var out []SummaryRow
	for rows.Next() {
		var r SummaryRow
		if err := rows.Scan(&r.Year, &r.Month, &r.Day, &r.Level, &r.Count); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// QueryErrorsByService returns the top 20 services by error/warn volume.
func QueryErrorsByService(ctx context.Context, db *sql.DB, baseDir string) ([]ServiceErrorRow, error) {
	query := fmt.Sprintf(`
		SELECT   service, level, COUNT(*) AS cnt
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    level IN ('ERROR', 'WARN')
		GROUP BY service, level
		ORDER BY cnt DESC
		LIMIT    20
	`, glob(baseDir))

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryErrorsByService: %w", err)
	}
	defer rows.Close()

	var out []ServiceErrorRow
	for rows.Next() {
		var r ServiceErrorRow
		if err := rows.Scan(&r.Service, &r.Level, &r.Count); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// QueryByTraceID returns all log records for the given trace ID, ordered by
// timestamp.
func QueryByTraceID(ctx context.Context, db *sql.DB, baseDir, traceID string) ([]LogRow, error) {
	query := fmt.Sprintf(`
		SELECT   id, created_at, level, service, message, trace_id,
		         LEFT(payload, 80) AS payload_preview
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    trace_id = ?
		ORDER BY created_at
	`, glob(baseDir))

	rows, err := db.QueryContext(ctx, query, traceID)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryByTraceID: %w", err)
	}
	defer rows.Close()

	return scanLogRows(rows)
}

// QueryRecentErrors returns the most recent limit error/warn records,
// ordered newest-first.
func QueryRecentErrors(ctx context.Context, db *sql.DB, baseDir string, limit int) ([]LogRow, error) {
	query := fmt.Sprintf(`
		SELECT   id, created_at, level, service, message, trace_id,
		         LEFT(payload, 80) AS payload_preview
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    level IN ('ERROR', 'WARN')
		ORDER BY created_at DESC
		LIMIT    %d
	`, glob(baseDir), limit)

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryRecentErrors: %w", err)
	}
	defer rows.Close()

	return scanLogRows(rows)
}

// QueryByColumn finds all records where the named column matches value.
// column must be one of: id, level, service, message, trace_id.
// Set useLike=true for a case-insensitive substring search (ILIKE) — only
// valid for text columns (level, service, message, trace_id).
func QueryByColumn(ctx context.Context, db *sql.DB, baseDir, column, value string, limit int, useLike bool) ([]LogRow, error) {
	if !queryableColumns[column] {
		return nil, fmt.Errorf(
			"duckdb: column %q is not queryable; allowed columns: id, level, service, message, trace_id",
			column,
		)
	}
	if useLike && !stringColumns[column] {
		return nil, fmt.Errorf(
			"duckdb: --like requires a text column; %q is numeric — use exact match instead",
			column,
		)
	}

	op := "="
	if useLike {
		op = "ILIKE"
		value = "%" + value + "%"
	}

	query := fmt.Sprintf(`
		SELECT   id, created_at, level, service, message, trace_id,
		         LEFT(payload, 80) AS payload_preview
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    "%s" %s ?
		ORDER BY created_at
		LIMIT    %d
	`, glob(baseDir), column, op, limit)

	rows, err := db.QueryContext(ctx, query, value)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryByColumn: %w", err)
	}
	defer rows.Close()

	return scanLogRows(rows)
}

// scanLogRows scans a *sql.Rows into a []LogRow.
// Expects columns: id, created_at, level, service, message, trace_id, payload_preview.
func scanLogRows(rows *sql.Rows) ([]LogRow, error) {
	var out []LogRow
	for rows.Next() {
		var r LogRow
		if err := rows.Scan(&r.ID, &r.Timestamp, &r.Level, &r.Service, &r.Message, &r.TraceID, &r.PayloadPreview); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
