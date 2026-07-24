// Package duckdb — data.go provides result structs and data-returning query
// functions used by both the CLI tabwriter output and the HTTP JSON handlers.
package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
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
	// ExtractedValue is populated when ColumnQuery.ExtractField is set.
	ExtractedValue string `json:"extracted_value,omitempty"`
}

// ColumnQuery carries the parameters for a column/payload search.
type ColumnQuery struct {
	Column       string // id | level | service | message | trace_id | payload
	Value        string // search term
	Limit        int
	UseLike      bool   // ILIKE %value%
	UseRegex     bool   // regexp_matches()
	FromDate     string // YYYY-MM-DD, optional — enables partition pruning
	ToDate       string // YYYY-MM-DD, optional
	ExtractField string // optional — extract named field from XML/JSON payload
}

// ── Helper ────────────────────────────────────────────────────────────────────

// HasData returns true if baseDir contains at least one .parquet file inside
// a Hive partition subtree.
func HasData(baseDir string) bool {
	matches, err := filepath.Glob(baseDir + "/year=*/month=*/day=*/*.parquet")
	return err == nil && len(matches) > 0
}

// glob returns the Hive glob pattern that matches all Parquet files under baseDir.
func glob(baseDir string) string {
	return fmt.Sprintf("%s/year=*/month=*/day=*/*.parquet", baseDir)
}

// queryableColumns is the whitelist of column names allowed in column searches.
var queryableColumns = map[string]bool{
	"id":       true,
	"level":    true,
	"service":  true,
	"message":  true,
	"trace_id": true,
	"payload":  true,
}

// stringColumns is the subset of queryableColumns that hold text values and
// support ILIKE and regex.
var stringColumns = map[string]bool{
	"level":    true,
	"service":  true,
	"message":  true,
	"trace_id": true,
	"payload":  true,
}

// ── Query functions ───────────────────────────────────────────────────────────

// QuerySummary returns record counts grouped by (year, month, day, level).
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

// QueryByTraceID returns all log records for the given trace ID.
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

	return scanLogRows(rows, false)
}

// QueryRecentErrors returns the most recent limit error/warn records.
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

	return scanLogRows(rows, false)
}

// QueryByColumn is the unified column/payload search with optional date
// pruning, ILIKE, regex, and field extraction.
func QueryByColumn(ctx context.Context, db *sql.DB, baseDir string, q ColumnQuery) ([]LogRow, error) {
	if !queryableColumns[q.Column] {
		return nil, fmt.Errorf(
			"duckdb: column %q is not queryable; allowed columns: id, level, service, message, trace_id, payload",
			q.Column,
		)
	}
	if q.UseLike && !stringColumns[q.Column] {
		return nil, fmt.Errorf(
			"duckdb: --like requires a text column; %q is numeric — use exact match instead",
			q.Column,
		)
	}
	if q.UseRegex && !stringColumns[q.Column] {
		return nil, fmt.Errorf(
			"duckdb: --regex requires a text column; %q is not a text column",
			q.Column,
		)
	}

	// ── build WHERE clause ──────────────────────────────────────────────

	var (
		conditions []string
		whereArgs  []any
	)

	// Column match: exact, ILIKE, or regex.
	if q.Column == "payload" {
		switch {
		case q.UseRegex:
			conditions = append(conditions, "regexp_matches(payload, ?)")
			whereArgs = append(whereArgs, q.Value)
		case q.UseLike:
			conditions = append(conditions, "payload ILIKE ?")
			whereArgs = append(whereArgs, "%"+q.Value+"%")
		default:
			conditions = append(conditions, "payload = ?")
			whereArgs = append(whereArgs, q.Value)
		}
	} else {
		switch {
		case q.UseRegex:
			conditions = append(conditions, fmt.Sprintf(`regexp_matches("%s", ?)`, q.Column))
			whereArgs = append(whereArgs, q.Value)
		case q.UseLike:
			conditions = append(conditions, fmt.Sprintf(`"%s" ILIKE ?`, q.Column))
			whereArgs = append(whereArgs, "%"+q.Value+"%")
		default:
			conditions = append(conditions, fmt.Sprintf(`"%s" = ?`, q.Column))
			whereArgs = append(whereArgs, q.Value)
		}
	}

	// Date range pruning (pushed into Hive partition columns).
	// Hive partition values are strings; use LPAD for correct string ordering.
	if _, _, _, ok := parseDate(q.FromDate); ok {
		conditions = append(conditions,
			`((year || '-' || LPAD(month, 2, '0') || '-' || LPAD(day, 2, '0')) >= ?)`)
		whereArgs = append(whereArgs, q.FromDate)
	}
	if _, _, _, ok := parseDate(q.ToDate); ok {
		conditions = append(conditions,
			`((year || '-' || LPAD(month, 2, '0') || '-' || LPAD(day, 2, '0')) <= ?)`)
		whereArgs = append(whereArgs, q.ToDate)
	}

	// ── build SELECT ────────────────────────────────────────────────────

	selectSQL := `id, created_at, level, service, message, trace_id,
		LEFT(payload, 200) AS payload_preview`
	hasExtract := q.ExtractField != ""

	// selectArgs come BEFORE whereArgs in the SQL positional order.
	var selectArgs []any

	if hasExtract {
		selectSQL += `,
		COALESCE(
			regexp_extract(payload, '<' || ? || '>(.+?)</' || ? || '>', 1),
			regexp_extract(payload, '"' || ? || '" *: *"([^"]*)"', 1)
		) AS extracted_value`
		selectArgs = append(selectArgs, q.ExtractField, q.ExtractField, q.ExtractField)
	}

	whereSQL := ""
	if len(conditions) > 0 {
		whereSQL = "WHERE " + strings.Join(conditions, " AND ")
	}

	// Safety limit: full scan without date range defaults to 100.
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	if q.FromDate == "" && q.ToDate == "" && q.Limit == 0 {
		limit = 100
	}
	// Hard cap at 10 000.
	if limit > 10_000 {
		limit = 10_000
	}

	query := fmt.Sprintf(`
		SELECT   %s
		FROM     read_parquet('%s', hive_partitioning := true)
		%s
		ORDER BY created_at
		LIMIT    %d
	`, selectSQL, glob(baseDir), whereSQL, limit)

	rows, err := db.QueryContext(ctx, query, append(selectArgs, whereArgs...)...)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryByColumn: %w", err)
	}
	defer rows.Close()

	return scanLogRows(rows, hasExtract)
}

// ── scanners ──────────────────────────────────────────────────────────────────

// scanLogRows scans *sql.Rows into []LogRow.
// hasExtract indicates whether the extracted_value column is present.
func scanLogRows(rows *sql.Rows, hasExtract bool) ([]LogRow, error) {
	var out []LogRow
	for rows.Next() {
		var r LogRow
		var err error
		if hasExtract {
			err = rows.Scan(&r.ID, &r.Timestamp, &r.Level, &r.Service, &r.Message,
				&r.TraceID, &r.PayloadPreview, &r.ExtractedValue)
		} else {
			err = rows.Scan(&r.ID, &r.Timestamp, &r.Level, &r.Service, &r.Message,
				&r.TraceID, &r.PayloadPreview)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// parseDate splits a YYYY-MM-DD string into ints; returns ok=false on failure.
func parseDate(s string) (year, month, day int, ok bool) {
	if s == "" {
		return 0, 0, 0, false
	}
	parts := strings.SplitN(s, "-", 3)
	if len(parts) != 3 {
		return 0, 0, 0, false
	}
	y, e1 := strconv.Atoi(parts[0])
	m, e2 := strconv.Atoi(parts[1])
	d, e3 := strconv.Atoi(parts[2])
	if e1 != nil || e2 != nil || e3 != nil {
		return 0, 0, 0, false
	}
	if m < 1 || m > 12 || d < 1 || d > 31 {
		return 0, 0, 0, false
	}
	return y, m, d, true
}
