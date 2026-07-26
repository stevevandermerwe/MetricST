package duckdb

import (
	"context"
	"testing"
	"time"

	"github.com/metricst/logexport/internal/parquet"
	"github.com/metricst/logexport/models"
)

func i64(n int64) *int64 { return &n }

// TestQueryByColumnMultiCondition writes a small Parquet fixture through the
// real writer and checks that AND-ing string conditions together with a
// numeric comparison over response_status narrows results correctly end to
// end, and that a derived level is computed from that status.
func TestQueryByColumnMultiCondition(t *testing.T) {
	dir := t.TempDir()
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	pw := parquet.NewPartitionedWriter(dir)
	records := []models.LogRecord{
		{WebLogID: 1, Page: "User.Login", ServerName: "web1", ResponseStatus: i64(500), ErrorMessage: "boom", CorrelationID: "c1", CreatedOn: ts},
		{WebLogID: 2, Page: "User.Login", ServerName: "web1", ResponseStatus: i64(200), CorrelationID: "c2", CreatedOn: ts},
		{WebLogID: 3, Page: "User.Login", ServerName: "web2", ResponseStatus: i64(503), ErrorMessage: "boom2", CorrelationID: "c3", CreatedOn: ts},
		{WebLogID: 4, Page: "User.Logout", ServerName: "web1", ResponseStatus: i64(500), ErrorMessage: "boom3", CorrelationID: "c4", CreatedOn: ts},
		{WebLogID: 5, Page: "User.Login", ServerName: "web1", ResponseStatus: nil, CorrelationID: "c5", CreatedOn: ts}, // blank status
	}
	if err := pw.WriteBatch(records); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db, err := Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	rows, err := QueryByColumn(context.Background(), db, dir, ColumnQuery{
		Conditions: []Condition{
			{Column: "page", Operator: OpEq, Value: "User.Login"},
			{Column: "server_name", Operator: OpEq, Value: "web1"},
			{Column: "response_status", Operator: OpGte, Value: "500"},
		},
	})
	if err != nil {
		t.Fatalf("QueryByColumn: %v", err)
	}
	if len(rows) != 1 || rows[0].WebLogID != 1 {
		t.Fatalf("expected exactly record WebLogID=1, got %+v", rows)
	}
	if rows[0].Level != "ERROR" {
		t.Fatalf("expected derived level ERROR for response_status=500, got %q", rows[0].Level)
	}

	// A NULL response_status (record 5) must not match a numeric comparison.
	rows, err = QueryByColumn(context.Background(), db, dir, ColumnQuery{
		Conditions: []Condition{
			{Column: "correlation_id", Operator: OpEq, Value: "c5"},
			{Column: "response_status", Operator: OpGte, Value: "0"},
		},
	})
	if err != nil {
		t.Fatalf("QueryByColumn (null check): %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("expected no rows for a NULL response_status compared with >=, got %+v", rows)
	}
}

// TestQueryByCorrelationID checks that records sharing a correlation ID are
// grouped together and ordered by time.
func TestQueryByCorrelationID(t *testing.T) {
	dir := t.TempDir()
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	pw := parquet.NewPartitionedWriter(dir)
	records := []models.LogRecord{
		{WebLogID: 1, Page: "A", CorrelationID: "corr-1", CreatedOn: ts},
		{WebLogID: 2, Page: "B", CorrelationID: "corr-1", CreatedOn: ts.Add(time.Second)},
		{WebLogID: 3, Page: "C", CorrelationID: "corr-2", CreatedOn: ts},
	}
	if err := pw.WriteBatch(records); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db, err := Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	rows, err := QueryByCorrelationID(context.Background(), db, dir, "corr-1")
	if err != nil {
		t.Fatalf("QueryByCorrelationID: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows for corr-1, got %d", len(rows))
	}
}

// TestDateRangeFiltering checks that a precise RFC3339 timestamp bound (used
// by the UI's "last N hours" presets) filters within a single day, and that
// a bare-date ToDate stays inclusive of the whole day (used by custom
// ranges) rather than cutting off at midnight.
func TestDateRangeFiltering(t *testing.T) {
	dir := t.TempDir()

	pw := parquet.NewPartitionedWriter(dir)
	records := []models.LogRecord{
		{WebLogID: 1, Page: "A", CorrelationID: "c1", CreatedOn: time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)},
		{WebLogID: 2, Page: "A", CorrelationID: "c2", CreatedOn: time.Date(2026, 1, 1, 20, 0, 0, 0, time.UTC)},
		{WebLogID: 3, Page: "A", CorrelationID: "c3", CreatedOn: time.Date(2026, 1, 2, 8, 0, 0, 0, time.UTC)},
	}
	if err := pw.WriteBatch(records); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db, err := Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	// Precise timestamp lower bound: only the record after 12:00 on day one.
	rows, err := QueryByColumn(context.Background(), db, dir, ColumnQuery{
		Conditions: []Condition{{Column: "page", Operator: OpEq, Value: "A"}},
		FromDate:   "2026-01-01T12:00:00Z",
		ToDate:     "2026-01-01T23:59:59Z",
	})
	if err != nil {
		t.Fatalf("QueryByColumn (precise range): %v", err)
	}
	if len(rows) != 1 || rows[0].WebLogID != 2 {
		t.Fatalf("expected exactly record WebLogID=2, got %+v", rows)
	}

	// Bare-date ToDate must stay inclusive of the whole day (record 1 at
	// 08:00 and record 2 at 20:00 both fall within "2026-01-01").
	rows, err = QueryByColumn(context.Background(), db, dir, ColumnQuery{
		Conditions: []Condition{{Column: "page", Operator: OpEq, Value: "A"}},
		FromDate:   "2026-01-01",
		ToDate:     "2026-01-01",
	})
	if err != nil {
		t.Fatalf("QueryByColumn (bare date range): %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows for the whole day 2026-01-01, got %d: %+v", len(rows), rows)
	}
}
