package ops

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/metricst/logexport/config"
	"github.com/metricst/logexport/internal/parquet"
	"github.com/metricst/logexport/models"
)

// csvTimeLayout matches the CreatedOn format used by the real WebLogs export
// (e.g. "2026-07-24 16:20:41") — no timezone marker; treated as UTC.
const csvTimeLayout = "2006-01-02 15:04:05"

// expectedCSVHeader is the exact column order produced by the WebLogs export
// (see fake_data/fake.csv). RunImportCSV validates the file's header matches
// before importing, so a mismatched schema fails fast with a clear error
// instead of silently misaligning columns.
var expectedCSVHeader = []string{
	"WebLogId", "UserId", "WebCallId", "CorrelationId", "Page", "Browser", "ResponseStatus",
	"RowData", "Error", "StackTrace", "TransferredInd", "TransferFailedInd", "CreatedOn",
	"CreatedBy", "ServerName", "SbsResponses", "CleansedInd", "JourneyName", "StepNumber",
	"Product", "CompressedInd",
}

// RunImportCSV streams a WebLogs-shaped CSV file directly into cfg.OutputDir,
// calling onProgress after every 500 rows. onProgress may be nil.
func RunImportCSV(ctx context.Context, cfg *config.Config, path string, onProgress func(done int64)) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("opening %s: %w", path, err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.FieldsPerRecord = -1 // tolerate rows with trailing fields trimmed

	header, err := r.Read()
	if err != nil {
		return fmt.Errorf("reading CSV header: %w", err)
	}
	if err := validateCSVHeader(header); err != nil {
		return err
	}

	pw := parquet.NewPartitionedWriter(cfg.OutputDir)
	defer pw.Close()

	const batchSize = 500
	batch := make([]models.LogRecord, 0, batchSize)
	var total int64
	for {
		if total%1000 == 0 {
			select {
			case <-ctx.Done():
				_ = pw.Close()
				return ctx.Err()
			default:
			}
		}

		row, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("reading row %d: %w", total+1, err)
		}

		rec, err := parseCSVRow(row)
		if err != nil {
			return fmt.Errorf("parsing row %d: %w", total+1, err)
		}
		batch = append(batch, rec)
		total++

		if len(batch) == batchSize {
			if err := pw.WriteBatch(batch); err != nil {
				return err
			}
			batch = batch[:0]
			if onProgress != nil {
				onProgress(total)
			}
		}
	}

	if len(batch) > 0 {
		if err := pw.WriteBatch(batch); err != nil {
			return err
		}
	}
	if err := pw.Close(); err != nil {
		return err
	}
	if onProgress != nil {
		onProgress(total)
	}
	return nil
}

func validateCSVHeader(header []string) error {
	if len(header) != len(expectedCSVHeader) {
		return fmt.Errorf("unexpected CSV header: got %d columns, want %d %v", len(header), len(expectedCSVHeader), expectedCSVHeader)
	}
	for i, want := range expectedCSVHeader {
		if header[i] != want {
			return fmt.Errorf("unexpected CSV header at column %d: got %q, want %q — expected order %v", i, header[i], want, expectedCSVHeader)
		}
	}
	return nil
}

// parseCSVRow converts one CSV row (matching expectedCSVHeader's order) into
// a LogRecord, promoting IPAddress from RowData along the way.
func parseCSVRow(row []string) (models.LogRecord, error) {
	get := func(i int) string {
		if i < len(row) {
			return row[i]
		}
		return ""
	}

	webLogID, err := strconv.ParseInt(strings.TrimSpace(get(0)), 10, 64)
	if err != nil {
		return models.LogRecord{}, fmt.Errorf("WebLogId: %w", err)
	}

	var responseStatus *int64
	if v := strings.TrimSpace(get(6)); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return models.LogRecord{}, fmt.Errorf("ResponseStatus: %w", err)
		}
		responseStatus = &n
	}

	createdOn, err := time.Parse(csvTimeLayout, get(12))
	if err != nil {
		return models.LogRecord{}, fmt.Errorf("CreatedOn: %w", err)
	}

	var stepNumber int64
	if v := strings.TrimSpace(get(18)); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return models.LogRecord{}, fmt.Errorf("StepNumber: %w", err)
		}
		stepNumber = n
	}

	rowData := get(7)

	return models.LogRecord{
		WebLogID:          webLogID,
		UserID:            get(1),
		WebCallID:         get(2),
		CorrelationID:     get(3),
		Page:              get(4),
		Browser:           get(5),
		ResponseStatus:    responseStatus,
		RowData:           rowData,
		ErrorMessage:      get(8),
		StackTrace:        get(9),
		TransferredInd:    parseCSVBool(get(10)),
		TransferFailedInd: parseCSVBool(get(11)),
		CreatedOn:         createdOn,
		CreatedBy:         get(13),
		ServerName:        get(14),
		SbsResponses:      get(15),
		CleansedInd:       parseCSVBool(get(16)),
		JourneyName:       get(17),
		StepNumber:        stepNumber,
		Product:           get(19),
		CompressedInd:     parseCSVBool(get(20)),
		IPAddress:         ExtractRowDataFields(rowData),
	}, nil
}

func parseCSVBool(v string) bool {
	return strings.EqualFold(strings.TrimSpace(v), "true")
}
