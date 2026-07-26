package models

import "time"

// LogRecord represents a single web-log entry, mirroring the shape of a
// real WebLogs export (see fake_data/fake.csv for a sample). Corresponding
// source DDL (web_logs itself only ever stores the columns below except
// ip_address, which is derived at ingest time — see IPAddress):
//
//	CREATE TABLE web_logs (
//	    web_log_id          BIGINT       PRIMARY KEY,
//	    user_id             VARCHAR(50),             -- often "" or "0" for anonymous/system calls
//	    web_call_id         VARCHAR(50),
//	    correlation_id      VARCHAR(50),              -- GUID; groups related calls, like a trace ID
//	    page                VARCHAR(200) NOT NULL,    -- endpoint/operation name
//	    browser             VARCHAR(200),
//	    response_status     INT,                      -- nullable; HTTP status of the call
//	    row_data            TEXT,                     -- nullable; JSON blob, or a "*"/"COMPRESSED:..."/"Request: ..." sentinel shape
//	    error               TEXT,
//	    stack_trace         TEXT,
//	    transferred_ind     BOOLEAN      NOT NULL DEFAULT false,
//	    transfer_failed_ind BOOLEAN      NOT NULL DEFAULT false,
//	    created_on          TIMESTAMP    NOT NULL,
//	    created_by          VARCHAR(50),
//	    server_name         VARCHAR(100),
//	    sbs_responses       TEXT,
//	    cleansed_ind        BOOLEAN      NOT NULL DEFAULT false,
//	    journey_name        VARCHAR(100),
//	    step_number         INT          NOT NULL DEFAULT 0,
//	    product             VARCHAR(100),
//	    compressed_ind      BOOLEAN      NOT NULL DEFAULT false
//	);
//
//	-- Index for keyset pagination (used by the exporter)
//	CREATE INDEX idx_web_logs_id ON web_logs (web_log_id);
//
// There is no severity/level column in the source system — every row can
// represent success or failure. The dashboard derives a level for display
// (ERROR/WARN/INFO) from ResponseStatus at query time; nothing is stored.
type LogRecord struct {
	WebLogID          int64     `parquet:"web_log_id"`
	UserID            string    `parquet:"user_id"`
	WebCallID         string    `parquet:"web_call_id"`
	CorrelationID     string    `parquet:"correlation_id"` // groups related calls, like a trace ID
	Page              string    `parquet:"page"`
	Browser           string    `parquet:"browser"`
	ResponseStatus    *int64    `parquet:"response_status,optional"` // nil when the source row had no status
	RowData           string    `parquet:"row_data"`
	ErrorMessage      string    `parquet:"error"`
	StackTrace        string    `parquet:"stack_trace"`
	TransferredInd    bool      `parquet:"transferred_ind"`
	TransferFailedInd bool      `parquet:"transfer_failed_ind"`
	CreatedOn         time.Time `parquet:"created_on"`
	CreatedBy         string    `parquet:"created_by"`
	ServerName        string    `parquet:"server_name"`
	SbsResponses      string    `parquet:"sbs_responses"`
	CleansedInd       bool      `parquet:"cleansed_ind"`
	JourneyName       string    `parquet:"journey_name"`
	StepNumber        int64     `parquet:"step_number"`
	Product           string    `parquet:"product"`
	CompressedInd     bool      `parquet:"compressed_ind"`

	// IPAddress is promoted from RowData's JSON "IpAddress" key at ingest
	// time (seed generation, PostgreSQL export, or CSV import) — see
	// internal/ops.ExtractRowDataFields. "" when RowData wasn't parseable
	// JSON (e.g. the "*", "COMPRESSED:...", or "Request: ..." shapes) or had
	// no IpAddress key.
	IPAddress string `parquet:"ip_address"`
}
