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

// levelCaseSQL derives a display severity from response_status — there is no
// stored level column in this schema (see models.LogRecord).
const levelCaseSQL = `CASE
	WHEN response_status IS NULL THEN 'UNKNOWN'
	WHEN response_status >= 500 THEN 'ERROR'
	WHEN response_status >= 400 THEN 'WARN'
	ELSE 'INFO'
END`

// problemWhereSQL matches "problem" calls: a failing status or a populated
// error message. Used by the Errors-by-Page and Recent-Errors queries.
const problemWhereSQL = `(response_status >= 400 OR (error IS NOT NULL AND error != ''))`

// ── Result types ──────────────────────────────────────────────────────────────

// SummaryRow holds one row of the day-level summary query.
type SummaryRow struct {
	Year  int    `json:"year"`
	Month int    `json:"month"`
	Day   int    `json:"day"`
	Level string `json:"level"`
	Count int64  `json:"count"`
}

// PageErrorRow holds one row of the errors-by-page query.
type PageErrorRow struct {
	Page  string `json:"page"`
	Level string `json:"level"`
	Count int64  `json:"count"`
}

// LogRow holds one web-log record returned by correlation/recent/col queries.
type LogRow struct {
	WebLogID            int64  `json:"web_log_id"`
	Timestamp           string `json:"timestamp"`
	UserID              string `json:"user_id"`
	WebCallID           string `json:"web_call_id"`
	CorrelationID       string `json:"correlation_id"`
	Page                string `json:"page"`
	Browser             string `json:"browser"`
	ResponseStatus      *int64 `json:"response_status"`
	Level               string `json:"level"` // derived from response_status, not stored
	RowDataPreview      string `json:"row_data_preview"`
	ErrorMessage        string `json:"error"`
	StackTracePreview   string `json:"stack_trace_preview"`
	TransferredInd      bool   `json:"transferred_ind"`
	TransferFailedInd   bool   `json:"transfer_failed_ind"`
	CreatedBy           string `json:"created_by"`
	ServerName          string `json:"server_name"`
	SbsResponsesPreview string `json:"sbs_responses_preview"`
	CleansedInd         bool   `json:"cleansed_ind"`
	JourneyName         string `json:"journey_name"`
	StepNumber          int64  `json:"step_number"`
	Product             string `json:"product"`
	CompressedInd       bool   `json:"compressed_ind"`
	IPAddress           string `json:"ip_address"`
	// ExtractedValue is populated when ColumnQuery.ExtractField is set.
	ExtractedValue string `json:"extracted_value,omitempty"`
}

// ColumnQuery carries the parameters for a column/row-data search. Conditions
// are AND-ed together; see Condition for the supported columns/operators.
type ColumnQuery struct {
	Conditions   []Condition
	Limit        int
	FromDate     string // optional — see dateRangeConditions for accepted formats
	ToDate       string // optional — see dateRangeConditions for accepted formats
	ExtractField string // optional — extract named field from the row_data JSON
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

// logRowSelectColumns returns the SELECT column list shared by every query
// that returns full LogRow records, truncating the three large text columns
// to previewLen characters.
func logRowSelectColumns(previewLen int) string {
	return fmt.Sprintf(`web_log_id, created_on, user_id, web_call_id, correlation_id, page, browser,
		response_status, %s AS level,
		LEFT(row_data, %d) AS row_data_preview, error,
		LEFT(stack_trace, %d) AS stack_trace_preview,
		transferred_ind, transfer_failed_ind, created_by, server_name,
		LEFT(sbs_responses, %d) AS sbs_responses_preview,
		cleansed_ind, journey_name, step_number, product, compressed_ind, ip_address`,
		levelCaseSQL, previewLen, previewLen, previewLen)
}

// ── Query functions ───────────────────────────────────────────────────────────

// QuerySummary returns record counts grouped by (year, month, day, level),
// with level derived from response_status. fromDate/toDate are optional —
// see dateRangeConditions for accepted formats.
func QuerySummary(ctx context.Context, db *sql.DB, baseDir, fromDate, toDate string) ([]SummaryRow, error) {
	conditions, args := dateRangeConditions(fromDate, toDate)
	whereSQL := ""
	if len(conditions) > 0 {
		whereSQL = "WHERE " + strings.Join(conditions, " AND ")
	}

	query := fmt.Sprintf(`
		SELECT   year, month, day, %s AS level, COUNT(*) AS cnt
		FROM     read_parquet('%s', hive_partitioning := true)
		%s
		GROUP BY year, month, day, level
		ORDER BY year, month, day, cnt DESC
	`, levelCaseSQL, glob(baseDir), whereSQL)

	rows, err := db.QueryContext(ctx, query, args...)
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

// QueryErrorsByPage returns the top 20 pages by problem-call volume.
// fromDate/toDate are optional — see dateRangeConditions for accepted formats.
func QueryErrorsByPage(ctx context.Context, db *sql.DB, baseDir, fromDate, toDate string) ([]PageErrorRow, error) {
	conditions, args := dateRangeConditions(fromDate, toDate)
	conditions = append(conditions, problemWhereSQL)

	query := fmt.Sprintf(`
		SELECT   page, %s AS level, COUNT(*) AS cnt
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    %s
		GROUP BY page, level
		ORDER BY cnt DESC
		LIMIT    20
	`, levelCaseSQL, glob(baseDir), strings.Join(conditions, " AND "))

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryErrorsByPage: %w", err)
	}
	defer rows.Close()

	var out []PageErrorRow
	for rows.Next() {
		var r PageErrorRow
		if err := rows.Scan(&r.Page, &r.Level, &r.Count); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// QueryByCorrelationID returns all web-log records sharing the given
// correlation ID.
func QueryByCorrelationID(ctx context.Context, db *sql.DB, baseDir, correlationID string) ([]LogRow, error) {
	query := fmt.Sprintf(`
		SELECT   %s
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    correlation_id = ?
		ORDER BY created_on
	`, logRowSelectColumns(80), glob(baseDir))

	rows, err := db.QueryContext(ctx, query, correlationID)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryByCorrelationID: %w", err)
	}
	defer rows.Close()

	return scanLogRows(rows, false)
}

// QueryRecentErrors returns the most recent limit "problem" records (a
// failing response_status or a populated error message). fromDate/toDate are
// optional — see dateRangeConditions for accepted formats.
func QueryRecentErrors(ctx context.Context, db *sql.DB, baseDir string, limit int, fromDate, toDate string) ([]LogRow, error) {
	conditions, args := dateRangeConditions(fromDate, toDate)
	conditions = append(conditions, problemWhereSQL)

	query := fmt.Sprintf(`
		SELECT   %s
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    %s
		ORDER BY created_on DESC
		LIMIT    %d
	`, logRowSelectColumns(80), glob(baseDir), strings.Join(conditions, " AND "), limit)

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryRecentErrors: %w", err)
	}
	defer rows.Close()

	return scanLogRows(rows, false)
}

// QueryByColumn is the unified multi-condition/row-data search with optional
// date pruning, ILIKE/regex/numeric-comparison operators, and field
// extraction. All Conditions are AND-ed together.
func QueryByColumn(ctx context.Context, db *sql.DB, baseDir string, q ColumnQuery) ([]LogRow, error) {
	if len(q.Conditions) == 0 {
		return nil, fmt.Errorf("duckdb: at least one condition is required")
	}

	// ── build WHERE clause ──────────────────────────────────────────────

	var (
		conditions []string
		whereArgs  []any
	)

	for _, c := range q.Conditions {
		frag, arg, err := buildCondition(c)
		if err != nil {
			return nil, fmt.Errorf("duckdb: %w", err)
		}
		conditions = append(conditions, frag)
		whereArgs = append(whereArgs, arg)
	}

	// Date range: an exact created_on comparison plus (when the value has a
	// recognizable date prefix) Hive partition pruning as a performance
	// optimization. See dateRangeConditions for accepted formats.
	dateConditions, dateArgs := dateRangeConditions(q.FromDate, q.ToDate)
	conditions = append(conditions, dateConditions...)
	whereArgs = append(whereArgs, dateArgs...)

	// ── build SELECT ────────────────────────────────────────────────────

	selectSQL := logRowSelectColumns(200)
	hasExtract := q.ExtractField != ""

	// selectArgs come BEFORE whereArgs in the SQL positional order.
	var selectArgs []any

	if hasExtract {
		// row_data is normally JSON ({"Key":"value"}); fall back to an XML
		// tag pattern in case a record's row_data uses that shape instead.
		selectSQL += `,
		COALESCE(
			regexp_extract(row_data, '"' || ? || '" *: *"([^"]*)"', 1),
			regexp_extract(row_data, '<' || ? || '>(.+?)</' || ? || '>', 1)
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
		ORDER BY created_on
		LIMIT    %d
	`, selectSQL, glob(baseDir), whereSQL, limit)

	rows, err := db.QueryContext(ctx, query, append(selectArgs, whereArgs...)...)
	if err != nil {
		return nil, fmt.Errorf("duckdb: QueryByColumn: %w", err)
	}
	defer rows.Close()

	return scanLogRows(rows, hasExtract)
}

// fullTextColumns is the whitelist of large text columns whose full,
// untruncated value can be fetched via QueryFieldByID. List queries only
// return a truncated preview of these columns for performance, so the UI
// fetches the complete value on demand when a user wants to view it.
var fullTextColumns = map[string]bool{
	"row_data": true, "stack_trace": true, "sbs_responses": true,
}

// QueryFieldByID returns the full value of one large text column for a
// single record, identified by web_log_id.
func QueryFieldByID(ctx context.Context, db *sql.DB, baseDir string, webLogID int64, column string) (string, error) {
	if !fullTextColumns[column] {
		return "", fmt.Errorf("duckdb: column %q is not a full-text column; allowed: row_data, stack_trace, sbs_responses", column)
	}

	query := fmt.Sprintf(`
		SELECT   COALESCE("%s", '')
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    web_log_id = ?
		LIMIT    1
	`, column, glob(baseDir))

	var value string
	err := db.QueryRowContext(ctx, query, webLogID).Scan(&value)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("duckdb: no record found with web_log_id=%d", webLogID)
	}
	if err != nil {
		return "", fmt.Errorf("duckdb: QueryFieldByID: %w", err)
	}
	return value, nil
}

// ── scanners ──────────────────────────────────────────────────────────────────

// scanLogRows scans *sql.Rows into []LogRow.
// hasExtract indicates whether the extracted_value column is present.
func scanLogRows(rows *sql.Rows, hasExtract bool) ([]LogRow, error) {
	var out []LogRow
	for rows.Next() {
		var r LogRow
		dest := []any{
			&r.WebLogID, &r.Timestamp, &r.UserID, &r.WebCallID, &r.CorrelationID, &r.Page, &r.Browser,
			&r.ResponseStatus, &r.Level,
			&r.RowDataPreview, &r.ErrorMessage,
			&r.StackTracePreview,
			&r.TransferredInd, &r.TransferFailedInd, &r.CreatedBy, &r.ServerName,
			&r.SbsResponsesPreview,
			&r.CleansedInd, &r.JourneyName, &r.StepNumber, &r.Product, &r.CompressedInd, &r.IPAddress,
		}
		if hasExtract {
			dest = append(dest, &r.ExtractedValue)
		}
		if err := rows.Scan(dest...); err != nil {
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

// extractDatePrefix parses the YYYY-MM-DD prefix out of s, which may be a
// bare date ("2026-01-02") or a full timestamp ("2026-01-02T15:04:05Z",
// "2026-01-02 15:04:05"). Returns ok=false if the first 10 characters aren't
// a valid date.
func extractDatePrefix(s string) (year, month, day int, ok bool) {
	if len(s) < 10 {
		return 0, 0, 0, false
	}
	return parseDate(s[:10])
}

// upperBoundTimestamp turns a bare date into the end of that day, so
// "to date X" stays inclusive of all of X. Full timestamps pass through
// unchanged.
func upperBoundTimestamp(s string) string {
	if len(s) == 10 {
		return s + " 23:59:59.999999"
	}
	return s
}

// dateRangeConditions returns AND-able SQL fragments and their positional
// args restricting results to [fromDate, toDate]. Each bound may be a bare
// date ("2026-01-02") for a whole-day range, or a full timestamp
// ("2026-01-02T15:04:05Z") for precise filtering (e.g. "last 1 hour"
// presets in the UI). An exact comparison against created_on is always
// added for correctness; a coarse Hive partition-string comparison is added
// alongside it purely as a file-skipping performance optimization. Either
// bound may be "" to leave that side open-ended.
func dateRangeConditions(fromDate, toDate string) (conditions []string, args []any) {
	if fromDate != "" {
		conditions = append(conditions, `"created_on" >= CAST(? AS TIMESTAMP)`)
		args = append(args, fromDate)
		if _, _, _, ok := extractDatePrefix(fromDate); ok {
			conditions = append(conditions,
				`((year || '-' || LPAD(month, 2, '0') || '-' || LPAD(day, 2, '0')) >= ?)`)
			args = append(args, fromDate[:10])
		}
	}
	if toDate != "" {
		conditions = append(conditions, `"created_on" <= CAST(? AS TIMESTAMP)`)
		args = append(args, upperBoundTimestamp(toDate))
		if _, _, _, ok := extractDatePrefix(toDate); ok {
			conditions = append(conditions,
				`((year || '-' || LPAD(month, 2, '0') || '-' || LPAD(day, 2, '0')) <= ?)`)
			args = append(args, toDate[:10])
		}
	}
	return conditions, args
}
