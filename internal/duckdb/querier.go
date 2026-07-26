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
	"strconv"
	"strings"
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

const (
	logRowHeader = "WEB_LOG_ID\tTIMESTAMP\tLEVEL\tPAGE\tSERVER\tSTATUS\tERROR\tROW_DATA (preview)"
	logRowSep    = "----------\t---------\t-----\t----\t------\t------\t-----\t------------------"
)

// formatLogRowLine renders the common tabwriter-delimited column set shared
// by SearchByCorrelationID, RecentErrors, and SearchByColumn.
func formatLogRowLine(r LogRow) string {
	status := "-"
	if r.ResponseStatus != nil {
		status = strconv.FormatInt(*r.ResponseStatus, 10)
	}
	return fmt.Sprintf("%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s",
		r.WebLogID, r.Timestamp, r.Level, r.Page, r.ServerName, status, r.ErrorMessage, r.RowDataPreview)
}

// SummaryByDayAndLevel prints record counts grouped by (year, month, day, level).
func SummaryByDayAndLevel(ctx context.Context, db *sql.DB, baseDir string, out io.Writer) error {
	rows, err := QuerySummary(ctx, db, baseDir, "", "")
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

// ErrorsByPage prints the top 20 pages by problem-call volume.
func ErrorsByPage(ctx context.Context, db *sql.DB, baseDir string, out io.Writer) error {
	rows, err := QueryErrorsByPage(ctx, db, baseDir, "", "")
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "PAGE\tLEVEL\tCOUNT")
	fmt.Fprintln(tw, "----\t-----\t-----")
	for _, r := range rows {
		fmt.Fprintf(tw, "%s\t%s\t%d\n", r.Page, r.Level, r.Count)
	}
	return tw.Flush()
}

// SearchByCorrelationID prints every web-log record that shares the given
// correlation ID.
func SearchByCorrelationID(ctx context.Context, db *sql.DB, baseDir, correlationID string, out io.Writer) error {
	rows, err := QueryByCorrelationID(ctx, db, baseDir, correlationID)
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, logRowHeader)
	fmt.Fprintln(tw, logRowSep)
	for _, r := range rows {
		fmt.Fprintln(tw, formatLogRowLine(r))
	}
	tw.Flush()
	if len(rows) == 0 {
		fmt.Fprintf(out, "(no records found for correlation_id=%q)\n", correlationID)
	}
	return nil
}

// RecentErrors returns the most recent problem records (failing status or a
// populated error message).
func RecentErrors(ctx context.Context, db *sql.DB, baseDir string, limit int, out io.Writer) error {
	rows, err := QueryRecentErrors(ctx, db, baseDir, limit, "", "")
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, logRowHeader)
	fmt.Fprintln(tw, logRowSep)
	for _, r := range rows {
		fmt.Fprintln(tw, formatLogRowLine(r))
	}
	return tw.Flush()
}

// SearchByColumn runs a column/row-data search and prints the results.
func SearchByColumn(ctx context.Context, db *sql.DB, baseDir string, q ColumnQuery, out io.Writer) error {
	rows, err := QueryByColumn(ctx, db, baseDir, q)
	if err != nil {
		return err
	}

	// Describe the search mode: each condition rendered as "column op value",
	// joined by " AND ".
	descs := make([]string, len(q.Conditions))
	for i, c := range q.Conditions {
		op := "="
		switch c.Operator {
		case OpNe:
			op = "!="
		case OpLike:
			op = "ILIKE"
		case OpRegex:
			op = "regexp"
		case OpGt:
			op = ">"
		case OpGte:
			op = ">="
		case OpLt:
			op = "<"
		case OpLte:
			op = "<="
		}
		descs[i] = fmt.Sprintf("%s %s %q", c.Column, op, c.Value)
	}
	conditionDesc := strings.Join(descs, " AND ")

	extractNote := ""
	if q.ExtractField != "" {
		extractNote = fmt.Sprintf("  extracting field: %s", q.ExtractField)
	}

	rangeNote := ""
	if q.FromDate != "" || q.ToDate != "" {
		rangeNote = fmt.Sprintf("  date range: %s → %s", q.FromDate, q.ToDate)
	}

	// Header
	header := logRowHeader
	if q.ExtractField != "" {
		header += "\tEXTRACTED"
	}
	fmt.Fprintln(out, header)
	sep := logRowSep
	if q.ExtractField != "" {
		sep += "\t---------"
	}
	fmt.Fprintln(out, sep)

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, r := range rows {
		line := formatLogRowLine(r)
		if q.ExtractField != "" {
			line += fmt.Sprintf("\t%s", r.ExtractedValue)
		}
		fmt.Fprintln(tw, line)
	}
	tw.Flush()

	if len(rows) == 0 {
		fmt.Fprintf(out, "(no records found where %s", conditionDesc)
		if rangeNote != "" {
			fmt.Fprint(out, rangeNote)
		}
		fmt.Fprintln(out, ")")
	} else {
		fmt.Fprintf(out, "\n%d record(s) found  (%s", len(rows), conditionDesc)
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
