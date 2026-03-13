// Package ops exposes the seed and export operations as reusable functions
// so both the CLI and the HTTP dashboard can invoke them.
package ops

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/metricst/logexport/config"
	"github.com/metricst/logexport/internal/parquet"
	"github.com/metricst/logexport/models"
)

const SeedTotal = 1_000_000

// RunSeed writes SeedTotal synthetic log records to cfg.OutputDir, calling
// onProgress after every 10 000 records. onProgress may be nil.
func RunSeed(ctx context.Context, cfg *config.Config, onProgress func(done, total int64)) error {
	levels := []string{"DEBUG", "INFO", "INFO", "INFO", "WARN", "ERROR"}
	services := []string{
		"api-gateway",
		"auth-service",
		"payment-service",
		"notification-service",
		"user-service",
	}
	messages := []string{
		"Request processed successfully",
		"Database query completed",
		"Cache miss, fetching from database",
		"Authentication failed: invalid token",
		"Payment processing error: timeout",
		"Retrying connection to upstream",
		"Configuration reloaded",
		"Health check passed",
		"Rate limit exceeded for client",
		"Connection pool exhausted",
	}

	rng := rand.New(rand.NewSource(42))
	now := time.Now().UTC()

	pw := parquet.NewPartitionedWriter(cfg.OutputDir)
	defer pw.Close()

	batch := make([]models.LogRecord, 0, 100)
	for i := 1; i <= SeedTotal; i++ {
		// Check for cancellation every batch.
		if i%100 == 0 {
			select {
			case <-ctx.Done():
				_ = pw.Close()
				return ctx.Err()
			default:
			}
		}

		offset := time.Duration(rng.Intn(30*24)) * time.Hour
		ts := now.Add(-offset)
		svc := services[rng.Intn(len(services))]
		lvl := levels[rng.Intn(len(levels))]

		batch = append(batch, models.LogRecord{
			ID:        int64(i),
			Level:     lvl,
			Service:   svc,
			Message:   messages[rng.Intn(len(messages))],
			TraceID:   fmt.Sprintf("trace-%08x", rng.Uint32()),
			CreatedAt: ts,
			Payload:   sharedXMLPayload(rng, i, svc, lvl, ts),
		})

		if len(batch) == 100 {
			if err := pw.WriteBatch(batch); err != nil {
				return err
			}
			batch = batch[:0]

			if onProgress != nil && i%10_000 == 0 {
				onProgress(int64(i), SeedTotal)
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
		onProgress(SeedTotal, SeedTotal)
	}
	return nil
}
