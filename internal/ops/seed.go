// Package ops exposes the seed and export operations as reusable functions
// so both the CLI and the HTTP dashboard can invoke them.
package ops

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"strconv"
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
		"api-gateway",
		"api-gateway",
		"auth-service",
		"auth-service",
		"payment-service",
		"payment-service",
		"notification-service",
		"user-service",
		"search-service",
		"inventory-service",
	}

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

		svc := services[rng.Intn(len(services))]
		lvl := levels[rng.Intn(len(levels))]

		if svc == "payment-service" || svc == "notification-service" {
			switch rng.Intn(10) {
			case 0, 1, 2:
				lvl = "WARN"
			case 3:
				lvl = "ERROR"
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

		batch = append(batch, models.LogRecord{
			ID:        int64(i),
			Level:     lvl,
			Service:   svc,
			Message:   randomMessage(rng, svc, lvl),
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

func randomMessage(rng *rand.Rand, service, level string) string {
	type endpoint struct {
		method string
		path   string
	}
	endpoints := []endpoint{
		{"GET", "/healthz"},
		{"GET", "/readyz"},
		{"GET", "/v1/users/me"},
		{"GET", "/v1/orders"},
		{"POST", "/v1/login"},
		{"POST", "/v1/payments/charge"},
		{"POST", "/v1/notifications/send"},
		{"PUT", "/v1/users/profile"},
		{"DELETE", "/v1/sessions/current"},
	}
	ep := endpoints[rng.Intn(len(endpoints))]

	switch level {
	case "ERROR":
		errs := []string{
			"timeout talking to upstream",
			"connection reset by peer",
			"unexpected EOF from upstream",
			"failed to decode response payload",
			"db transaction aborted",
			"circuit breaker open",
		}
		return fmt.Sprintf("%s %s failed in %s: %s", ep.method, ep.path, service, errs[rng.Intn(len(errs))])
	case "WARN":
		warns := []string{
			"rate limit exceeded",
			"retrying after transient error",
			"slow query detected",
			"cache miss spike",
			"upstream latency elevated",
		}
		return fmt.Sprintf("%s %s warning in %s: %s", ep.method, ep.path, service, warns[rng.Intn(len(warns))])
	default:
		infos := []string{
			"request processed",
			"db query completed",
			"cache warmed",
			"configuration reloaded",
			"background job completed",
		}
		return fmt.Sprintf("%s %s %s (%s)", ep.method, ep.path, infos[rng.Intn(len(infos))], service)
	}
}
