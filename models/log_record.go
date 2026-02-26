package models

import "time"

// LogRecord represents a single application log entry read from PostgreSQL
// and written to Parquet.
//
// Corresponding PostgreSQL DDL:
//
//	CREATE TABLE app_logs (
//	    id         BIGSERIAL    PRIMARY KEY,
//	    level      VARCHAR(10)  NOT NULL,   -- DEBUG | INFO | WARN | ERROR
//	    service    VARCHAR(100) NOT NULL,
//	    message    TEXT         NOT NULL,
//	    trace_id   VARCHAR(50),             -- nullable; distributed trace correlation ID
//	    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
//	    payload    TEXT                     -- nullable; variable-length XML event payload
//	);
//
//	-- Index for keyset pagination (used by the exporter)
//	CREATE INDEX idx_app_logs_id ON app_logs (id);
type LogRecord struct {
	ID        int64     `parquet:"id"`
	Level     string    `parquet:"level"`
	Service   string    `parquet:"service"`
	Message   string    `parquet:"message"`
	TraceID   string    `parquet:"trace_id"`
	CreatedAt time.Time `parquet:"created_at"`
	// Payload stores a variable-length XML document for each event.
	// It is stored in Parquet but intentionally excluded from query predicates
	// because it is large and unindexed.  SearchByColumn does not allow filtering
	// on this column; it is surfaced as a truncated preview in result sets only.
	Payload string `parquet:"payload"`
}
