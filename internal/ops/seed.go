// Package ops exposes the seed and export operations as reusable functions
// so both the CLI and the HTTP dashboard can invoke them.
package ops

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/metricst/logexport/config"
	"github.com/metricst/logexport/internal/parquet"
	"github.com/metricst/logexport/models"
)

const SeedTotal = 1_000_000

// RunSeed writes SeedTotal synthetic web-log records to cfg.OutputDir,
// calling onProgress after every 10 000 records. onProgress may be nil.
func RunSeed(ctx context.Context, cfg *config.Config, onProgress func(done, total int64)) error {
	rng := rand.New(rand.NewSource(seedValue()))
	now := time.Now().UTC()

	pw := parquet.NewPartitionedWriter(cfg.OutputDir)
	defer pw.Close()

	batch := make([]models.LogRecord, 0, 100)
	lastTS := now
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

		var ts time.Time
		if rng.Intn(100) < 15 {
			ts = lastTS.Add(time.Duration(rng.Intn(2500)) * time.Millisecond)
		} else {
			dayOffset := rng.Intn(60)
			base := now.AddDate(0, 0, -dayOffset)
			y, m, d := base.Date()
			ts = time.Date(y, m, d, rng.Intn(24), rng.Intn(60), rng.Intn(60), rng.Intn(1_000_000_000), time.UTC)
		}
		lastTS = ts

		batch = append(batch, GenerateWebLog(rng, int64(i), ts))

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

func seedValue() int64 {
	if v, ok := os.LookupEnv("SEED"); ok && v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
			return parsed
		}
	}

	var b [8]byte
	if _, err := crand.Read(b[:]); err == nil {
		return int64(binary.LittleEndian.Uint64(b[:]))
	}
	return time.Now().UnixNano()
}
