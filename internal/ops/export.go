package ops

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // "pgx" driver

	"github.com/metricst/logexport/config"
	"github.com/metricst/logexport/internal/parquet"
	"github.com/metricst/logexport/internal/postgres"
	"github.com/metricst/logexport/models"
)

// ExportState is persisted to disk so incremental exports know where they left off.
type ExportState struct {
	LastExportedID int64     `json:"last_exported_id"`
	LastRunAt      time.Time `json:"last_run_at"`
	TotalExported  int64     `json:"total_exported"`
}

// RunExport exports app_logs from PostgreSQL to Parquet files.
// mode is "full" (all rows) or "incremental" (only rows since last run).
// onProgress is called after each batch with the cumulative row count; may be nil.
func RunExport(ctx context.Context, cfg *config.Config, mode string, onProgress func(done int64)) error {
	db, err := sql.Open("pgx", cfg.PostgresDSN)
	if err != nil {
		return fmt.Errorf("opening postgres: %w", err)
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("connecting to postgres: %w", err)
	}

	pw := parquet.NewPartitionedWriter(cfg.OutputDir)
	defer pw.Close()

	var cumulative int64
	writeBatch := func(batch []models.LogRecord) error {
		// Postgres only ever stores the raw row_data text; promote the
		// IP address to a real column here, at the point the record enters
		// the analytics store, same as the seed path does.
		for i := range batch {
			batch[i].IPAddress = ExtractRowDataFields(batch[i].RowData)
		}
		if err := pw.WriteBatch(batch); err != nil {
			return err
		}
		cumulative += int64(len(batch))
		if onProgress != nil {
			onProgress(cumulative)
		}
		return nil
	}

	var (
		total       int64
		highWaterID int64
	)

	switch mode {
	case "incremental":
		state, err := LoadState(cfg.StateFile)
		if err != nil {
			return err
		}
		total, highWaterID, err = postgres.ReadIncremental(ctx, db, state.LastExportedID, cfg.BatchSize, writeBatch)
		if err != nil {
			return err
		}
	default: // "full"
		total, highWaterID, err = postgres.ReadAllBatched(ctx, db, cfg.BatchSize, writeBatch)
		if err != nil {
			return err
		}
	}

	if err := pw.Close(); err != nil {
		return err
	}

	return SaveState(cfg.StateFile, &ExportState{
		LastExportedID: highWaterID,
		LastRunAt:      time.Now().UTC(),
		TotalExported:  total,
	})
}

// LoadState reads the incremental checkpoint from disk.
// Returns an empty state (not an error) if the file does not exist yet.
func LoadState(path string) (*ExportState, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return &ExportState{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading state file %s: %w", path, err)
	}
	var s ExportState
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, fmt.Errorf("parsing state file %s: %w", path, err)
	}
	return &s, nil
}

// SaveState writes the incremental checkpoint to disk.
func SaveState(path string, s *ExportState) error {
	if err := os.MkdirAll(dirOf(path), 0o755); err != nil {
		return fmt.Errorf("creating state dir: %w", err)
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("writing state file %s: %w", path, err)
	}
	return nil
}

func dirOf(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' || path[i] == '\\' {
			return path[:i]
		}
	}
	return "."
}
