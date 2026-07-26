// Package parquet writes LogRecord batches to date-partitioned Parquet files
// using the Hive partition layout:
//
//	<baseDir>/year=YYYY/month=MM/day=DD/<filename>.parquet
//
// DuckDB automatically recognises this layout when queried with
// hive_partitioning := true.
package parquet

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	pq "github.com/parquet-go/parquet-go"

	"github.com/metricst/logexport/models"
)

// PartitionedWriter routes incoming LogRecord batches into per-day Parquet
// files. A single file is opened for each (year, month, day) combination seen
// during the lifetime of the writer; all writes to the same partition go to
// the same file.
//
// Call Close when done to flush and close all open file handles.
type PartitionedWriter struct {
	baseDir    string
	runTag     string // timestamp suffix shared across all files in this run
	partitions map[string]*openPartition
}

type openPartition struct {
	file   *os.File
	writer *pq.GenericWriter[models.LogRecord]
}

// NewPartitionedWriter creates a writer that stores files under baseDir.
func NewPartitionedWriter(baseDir string) *PartitionedWriter {
	return &PartitionedWriter{
		baseDir:    baseDir,
		runTag:     time.Now().Format("20060102_150405"),
		partitions: make(map[string]*openPartition),
	}
}

// WriteBatch writes a slice of LogRecords, automatically routing each record to
// the correct date partition based on its CreatedOn field.
func (pw *PartitionedWriter) WriteBatch(records []models.LogRecord) error {
	// Group records by their partition key to minimise open/close churn.
	groups := make(map[string][]models.LogRecord, 4)
	for _, r := range records {
		key := partitionKey(r.CreatedOn)
		groups[key] = append(groups[key], r)
	}

	for key, batch := range groups {
		p, err := pw.openOrGet(key, batch[0].CreatedOn)
		if err != nil {
			return err
		}
		if _, err := p.writer.Write(batch); err != nil {
			return fmt.Errorf("parquet: write to partition %s: %w", key, err)
		}
	}
	return nil
}

// Close flushes and closes every open partition file. Always call this, even
// on error paths, to avoid leaking file handles or leaving corrupt Parquet
// files (a Parquet file without its footer is unreadable).
func (pw *PartitionedWriter) Close() error {
	var firstErr error
	for key, p := range pw.partitions {
		if err := p.writer.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("parquet: closing writer for %s: %w", key, err)
		}
		if err := p.file.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("parquet: closing file for %s: %w", key, err)
		}
	}
	pw.partitions = nil
	return firstErr
}

// partitionKey returns the Hive-style directory path for a given timestamp.
func partitionKey(t time.Time) string {
	return fmt.Sprintf("year=%d/month=%02d/day=%02d", t.Year(), t.Month(), t.Day())
}

// openOrGet returns the openPartition for key, creating it on first access.
func (pw *PartitionedWriter) openOrGet(key string, t time.Time) (*openPartition, error) {
	if p, ok := pw.partitions[key]; ok {
		return p, nil
	}

	dir := filepath.Join(pw.baseDir, key)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("parquet: mkdir %s: %w", dir, err)
	}

	filename := fmt.Sprintf("logs_%s.parquet", pw.runTag)
	path := filepath.Join(dir, filename)

	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("parquet: create %s: %w", path, err)
	}

	p := &openPartition{
		file:   f,
		writer: pq.NewGenericWriter[models.LogRecord](f),
	}
	pw.partitions[key] = p
	return p, nil
}
