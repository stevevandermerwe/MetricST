// Package duckdb wraps DuckDB queries against the Hive-partitioned Parquet
// dataset produced by the parquet package.
//
// All queries use read_parquet() with hive_partitioning := true so DuckDB
// prunes files using the year/month/day directory values and never scans
// partitions outside the filter range.
package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"text/tabwriter"

	_ "github.com/marcboeker/go-duckdb" // registers the "duckdb" driver
)

// Open returns an in-memory DuckDB connection.  The database exists only for
// the lifetime of the returned *sql.DB; close it when done.
func Open() (*sql.DB, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("duckdb: open: %w", err)
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("duckdb: ping: %w", err)
	}
	return db, nil
}

// glob returns the Hive glob pattern that matches all Parquet files under baseDir.
func glob(baseDir string) string {
	return fmt.Sprintf("%s/year=*/month=*/day=*/*.parquet", baseDir)
}

// queryableColumns is the whitelist of column names allowed in SearchByColumn.
// "payload" is intentionally absent — it holds large XML blobs and is surfaced
// only as a truncated preview in result rows, never as a filter predicate.
var queryableColumns = map[string]bool{
	"id":       true,
	"level":    true,
	"service":  true,
	"message":  true,
	"trace_id": true,
}

// stringColumns is the subset of queryableColumns that hold text values.
// Only these columns support --like (ILIKE); numeric columns such as "id"
// require exact equality and will return a clear error if --like is requested.
var stringColumns = map[string]bool{
	"level":    true,
	"service":  true,
	"message":  true,
	"trace_id": true,
}

// SummaryByDayAndLevel prints record counts grouped by (year, month, day, level),
// ordered chronologically then by count descending.
func SummaryByDayAndLevel(ctx context.Context, db *sql.DB, baseDir string, out io.Writer) error {
	query := fmt.Sprintf(`
		SELECT   year, month, day, level, COUNT(*) AS cnt
		FROM     read_parquet('%s', hive_partitioning := true)
		GROUP BY year, month, day, level
		ORDER BY year, month, day, cnt DESC
	`, glob(baseDir))

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("duckdb: SummaryByDayAndLevel: %w", err)
	}
	defer rows.Close()

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "YEAR\tMONTH\tDAY\tLEVEL\tCOUNT")
	fmt.Fprintln(tw, "----\t-----\t---\t-----\t-----")
	for rows.Next() {
		var year, month, day int
		var level string
		var cnt int64
		if err := rows.Scan(&year, &month, &day, &level, &cnt); err != nil {
			return err
		}
		fmt.Fprintf(tw, "%d\t%02d\t%02d\t%s\t%d\n", year, month, day, level, cnt)
	}
	tw.Flush()
	return rows.Err()
}

// ErrorsByService prints the top 20 services by error/warn volume across the
// entire dataset, useful for identifying noisy services at a glance.
func ErrorsByService(ctx context.Context, db *sql.DB, baseDir string, out io.Writer) error {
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
		return fmt.Errorf("duckdb: ErrorsByService: %w", err)
	}
	defer rows.Close()

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SERVICE\tLEVEL\tCOUNT")
	fmt.Fprintln(tw, "-------\t-----\t-----")
	for rows.Next() {
		var service, level string
		var cnt int64
		if err := rows.Scan(&service, &level, &cnt); err != nil {
			return err
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\n", service, level, cnt)
	}
	tw.Flush()
	return rows.Err()
}

// SearchByTraceID prints every log record that shares the given trace ID,
// ordered by timestamp. Useful for reconstructing a distributed request trace.
func SearchByTraceID(ctx context.Context, db *sql.DB, baseDir, traceID string, out io.Writer) error {
	query := fmt.Sprintf(`
		SELECT   id, created_at, level, service, message,
		         LEFT(payload, 80) AS payload_preview
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    trace_id = '%s'
		ORDER BY created_at
	`, glob(baseDir), traceID)

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("duckdb: SearchByTraceID: %w", err)
	}
	defer rows.Close()

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIMESTAMP\tLEVEL\tSERVICE\tMESSAGE\tPAYLOAD (first 80 chars)")
	fmt.Fprintln(tw, "--\t---------\t-----\t-------\t-------\t------------------------")
	found := 0
	for rows.Next() {
		var id int64
		var ts, level, service, message, payloadPreview string
		if err := rows.Scan(&id, &ts, &level, &service, &message, &payloadPreview); err != nil {
			return err
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\n", id, ts, level, service, message, payloadPreview)
		found++
	}
	tw.Flush()
	if found == 0 {
		fmt.Fprintf(out, "(no records found for trace_id=%q)\n", traceID)
	}
	return rows.Err()
}

// RecentErrors returns the most recent error and warn records across all
// partitions, ordered newest-first.
func RecentErrors(ctx context.Context, db *sql.DB, baseDir string, limit int, out io.Writer) error {
	query := fmt.Sprintf(`
		SELECT   id, created_at, level, service, message,
		         LEFT(payload, 80) AS payload_preview
		FROM     read_parquet('%s', hive_partitioning := true)
		WHERE    level IN ('ERROR', 'WARN')
		ORDER BY created_at DESC
		LIMIT    %d
	`, glob(baseDir), limit)

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("duckdb: RecentErrors: %w", err)
	}
	defer rows.Close()

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIMESTAMP\tLEVEL\tSERVICE\tMESSAGE\tPAYLOAD (first 80 chars)")
	fmt.Fprintln(tw, "--\t---------\t-----\t-------\t-------\t------------------------")
	for rows.Next() {
		var id int64
		var ts, level, service, message, payloadPreview string
		if err := rows.Scan(&id, &ts, &level, &service, &message, &payloadPreview); err != nil {
			return err
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\n", id, ts, level, service, message, payloadPreview)
	}
	tw.Flush()
	return rows.Err()
}

// SearchByColumn finds all records where the named column matches value, spanning
// every date partition (DuckDB reads all files; no partition pruning applies here
// unless the column happens to be a Hive partition key).
//
// Allowed columns: id, level, service, message, trace_id.
// The payload column is not filterable; it appears as a truncated preview only.
//
// Set useLike=true to perform a case-insensitive substring search (ILIKE) instead
// of exact equality.  For example, value="timeout" with useLike=true matches any
// message containing the word "timeout".
//
// limit caps the result set (default suggested: 100).
func SearchByColumn(ctx context.Context, db *sql.DB, baseDir, column, value string, limit int, useLike bool, out io.Writer) error {
	if !queryableColumns[column] {
		return fmt.Errorf(
			"duckdb: column %q is not queryable; allowed columns: id, level, service, message, trace_id",
			column,
		)
	}
	if useLike && !stringColumns[column] {
		return fmt.Errorf(
			"duckdb: --like requires a text column; %q is numeric — use exact match instead (e.g. query col id 42)",
			column,
		)
	}

	// Build the predicate.  The column name is validated against the whitelist
	// above so it is safe to interpolate directly into the SQL string.
	// The value travels as a bound parameter (?) to prevent injection.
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
		return fmt.Errorf("duckdb: SearchByColumn: %w", err)
	}
	defer rows.Close()

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIMESTAMP\tLEVEL\tSERVICE\tMESSAGE\tTRACE_ID\tPAYLOAD (first 80 chars)")
	fmt.Fprintln(tw, "--\t---------\t-----\t-------\t-------\t--------\t------------------------")

	found := 0
	for rows.Next() {
		var id int64
		var ts, level, service, message, traceID, payloadPreview string
		if err := rows.Scan(&id, &ts, &level, &service, &message, &traceID, &payloadPreview); err != nil {
			return err
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\t%s\n",
			id, ts, level, service, message, traceID, payloadPreview)
		found++
	}
	tw.Flush()
	if found == 0 {
		fmt.Fprintf(out, "(no records found where %s %s %q)\n", column, op, value)
	} else {
		fmt.Fprintf(out, "\n%d record(s) found\n", found)
	}
	return rows.Err()
}
