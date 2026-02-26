// Package postgres provides helpers for reading log records from PostgreSQL
// using efficient keyset pagination (avoids the performance cliff of OFFSET).
package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/metricst/logexport/models"
)

// BatchFn is called once per batch of records during export.
// Return a non-nil error to abort the export.
type BatchFn func(batch []models.LogRecord) error

// ReadAllBatched performs a full export of app_logs, reading batchSize rows at a
// time via keyset pagination (WHERE id > lastSeen ORDER BY id LIMIT batchSize).
//
// fn is called synchronously for each batch; records are not accumulated in
// memory beyond one batch at a time.
//
// Returns the total number of rows exported and the highest ID seen (useful as
// the starting checkpoint for a future incremental export).
func ReadAllBatched(ctx context.Context, db *sql.DB, batchSize int, fn BatchFn) (total int64, highWaterID int64, err error) {
	return readBatched(ctx, db, 0, batchSize, fn)
}

// ReadIncremental exports only records with id > afterID, using the same keyset
// strategy as ReadAllBatched.
//
// Load afterID from your persisted state file before calling this function, and
// save the returned highWaterID afterwards.
func ReadIncremental(ctx context.Context, db *sql.DB, afterID int64, batchSize int, fn BatchFn) (total int64, highWaterID int64, err error) {
	return readBatched(ctx, db, afterID, batchSize, fn)
}

// readBatched is the shared implementation for full and incremental reads.
func readBatched(ctx context.Context, db *sql.DB, afterID int64, batchSize int, fn BatchFn) (total int64, highWaterID int64, err error) {
	cursor := afterID

	for {
		batch, maxID, fetchErr := fetchBatch(ctx, db, cursor, batchSize)
		if fetchErr != nil {
			return total, highWaterID, fmt.Errorf("postgres: fetch after id=%d: %w", cursor, fetchErr)
		}
		if len(batch) == 0 {
			break
		}

		if callErr := fn(batch); callErr != nil {
			return total, highWaterID, fmt.Errorf("postgres: batch callback: %w", callErr)
		}

		total += int64(len(batch))
		highWaterID = maxID
		cursor = maxID

		// If we got fewer rows than the batch size, there are no more pages.
		if len(batch) < batchSize {
			break
		}
	}

	return total, highWaterID, nil
}

const fetchQuery = `
SELECT id, level, service, message, COALESCE(trace_id, ''), created_at, COALESCE(payload, '')
FROM   app_logs
WHERE  id > $1
ORDER  BY id
LIMIT  $2
`

func fetchBatch(ctx context.Context, db *sql.DB, afterID int64, limit int) ([]models.LogRecord, int64, error) {
	rows, err := db.QueryContext(ctx, fetchQuery, afterID, limit)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	records := make([]models.LogRecord, 0, limit)
	var maxID int64

	for rows.Next() {
		var r models.LogRecord
		if err := rows.Scan(&r.ID, &r.Level, &r.Service, &r.Message, &r.TraceID, &r.CreatedAt, &r.Payload); err != nil {
			return nil, 0, fmt.Errorf("scanning row: %w", err)
		}
		records = append(records, r)
		if r.ID > maxID {
			maxID = r.ID
		}
	}

	return records, maxID, rows.Err()
}
