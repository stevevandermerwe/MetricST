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

// Open returns an in-memory DuckDB connection.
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

// ── Tabwriter output wrappers (used by the CLI) ───────────────────────────────

// SummaryByDayAndLevel prints record counts grouped by (year, month, day, level).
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

// ErrorsByService prints the top 20 services by error/warn volume.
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

// SearchByTraceID prints every log record that shares the given trace ID.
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

// RecentErrors returns the most recent error and warn records.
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

// SearchByColumn runs a column/payload search and prints the results.
func SearchByColumn(ctx context.Context, db *sql.DB, baseDir string, q ColumnQuery, out io.Writer) error {
	rows, err := QueryByColumn(ctx, db, baseDir, q)
	if err != nil {
		return err
	}

	// Describe the search mode.
	op := "="
	switch {
	case q.UseRegex:
		op = "regexp"
	case q.UseLike:
		op = "ILIKE"
	}

	extractNote := ""
	if q.ExtractField != "" {
		extractNote = fmt.Sprintf("  extracting field: %s", q.ExtractField)
	}

	rangeNote := ""
	if q.FromDate != "" || q.ToDate != "" {
		rangeNote = fmt.Sprintf("  date range: %s → %s", q.FromDate, q.ToDate)
	}

	// Header
	header := "ID\tTIMESTAMP\tLEVEL\tSERVICE\tMESSAGE\tTRACE_ID\tPAYLOAD (first 200 chars)"
	if q.ExtractField != "" {
		header += "\tEXTRACTED"
	}
	fmt.Fprintln(out, header)
	sep := "--\t---------\t-----\t-------\t-------\t--------\t-------------------------"
	if q.ExtractField != "" {
		sep += "\t---------"
	}
	fmt.Fprintln(out, sep)

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, r := range rows {
		line := fmt.Sprintf("%d\t%s\t%s\t%s\t%s\t%s\t%s",
			r.ID, r.Timestamp, r.Level, r.Service, r.Message, r.TraceID, r.PayloadPreview)
		if q.ExtractField != "" {
			line += fmt.Sprintf("\t%s", r.ExtractedValue)
		}
		fmt.Fprintln(tw, line)
	}
	tw.Flush()

	if len(rows) == 0 {
		fmt.Fprintf(out, "(no records found where %s %s %q", q.Column, op, q.Value)
		if rangeNote != "" {
			fmt.Fprint(out, rangeNote)
		}
		fmt.Fprintln(out, ")")
	} else {
		fmt.Fprintf(out, "\n%d record(s) found  (column %s %s %q", len(rows), q.Column, op, q.Value)
		if rangeNote != "" {
			fmt.Fprint(out, rangeNote)
		}
		if extractNote != "" {
			fmt.Fprint(out, extractNote)
		}
		fmt.Fprintln(out, ")")
	}
	return nil
}
