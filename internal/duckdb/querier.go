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

// ── Tabwriter output wrappers (used by the CLI) ───────────────────────────────

// SummaryByDayAndLevel prints record counts grouped by (year, month, day, level),
// ordered chronologically then by count descending.
func SummaryByDayAndLevel(ctx context.Context, db *sql.DB, baseDir string, out io.Writer) error {
	rows, err := QuerySummary(ctx, db, baseDir)
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "YEAR\tMONTH\tDAY\tLEVEL\tCOUNT")
	fmt.Fprintln(tw, "----\t-----\t---\t-----\t-----")
	for _, r := range rows {
		fmt.Fprintf(tw, "%d\t%02d\t%02d\t%s\t%d\n", r.Year, r.Month, r.Day, r.Level, r.Count)
	}
	return tw.Flush()
}

// ErrorsByService prints the top 20 services by error/warn volume across the
// entire dataset, useful for identifying noisy services at a glance.
func ErrorsByService(ctx context.Context, db *sql.DB, baseDir string, out io.Writer) error {
	rows, err := QueryErrorsByService(ctx, db, baseDir)
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SERVICE\tLEVEL\tCOUNT")
	fmt.Fprintln(tw, "-------\t-----\t-----")
	for _, r := range rows {
		fmt.Fprintf(tw, "%s\t%s\t%d\n", r.Service, r.Level, r.Count)
	}
	return tw.Flush()
}

// SearchByTraceID prints every log record that shares the given trace ID,
// ordered by timestamp. Useful for reconstructing a distributed request trace.
func SearchByTraceID(ctx context.Context, db *sql.DB, baseDir, traceID string, out io.Writer) error {
	rows, err := QueryByTraceID(ctx, db, baseDir, traceID)
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIMESTAMP\tLEVEL\tSERVICE\tMESSAGE\tPAYLOAD (first 80 chars)")
	fmt.Fprintln(tw, "--\t---------\t-----\t-------\t-------\t------------------------")
	for _, r := range rows {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\n",
			r.ID, r.Timestamp, r.Level, r.Service, r.Message, r.PayloadPreview)
	}
	tw.Flush()
	if len(rows) == 0 {
		fmt.Fprintf(out, "(no records found for trace_id=%q)\n", traceID)
	}
	return nil
}

// RecentErrors returns the most recent error and warn records across all
// partitions, ordered newest-first.
func RecentErrors(ctx context.Context, db *sql.DB, baseDir string, limit int, out io.Writer) error {
	rows, err := QueryRecentErrors(ctx, db, baseDir, limit)
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIMESTAMP\tLEVEL\tSERVICE\tMESSAGE\tPAYLOAD (first 80 chars)")
	fmt.Fprintln(tw, "--\t---------\t-----\t-------\t-------\t------------------------")
	for _, r := range rows {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\n",
			r.ID, r.Timestamp, r.Level, r.Service, r.Message, r.PayloadPreview)
	}
	return tw.Flush()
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
	rows, err := QueryByColumn(ctx, db, baseDir, column, value, limit, useLike)
	if err != nil {
		return err
	}

	op := "="
	if useLike {
		op = "ILIKE"
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIMESTAMP\tLEVEL\tSERVICE\tMESSAGE\tTRACE_ID\tPAYLOAD (first 80 chars)")
	fmt.Fprintln(tw, "--\t---------\t-----\t-------\t-------\t--------\t------------------------")
	for _, r := range rows {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\t%s\n",
			r.ID, r.Timestamp, r.Level, r.Service, r.Message, r.TraceID, r.PayloadPreview)
	}
	tw.Flush()

	if len(rows) == 0 {
		fmt.Fprintf(out, "(no records found where %s %s %q)\n", column, op, value)
	} else {
		fmt.Fprintf(out, "\n%d record(s) found\n", len(rows))
	}
	return nil
}
