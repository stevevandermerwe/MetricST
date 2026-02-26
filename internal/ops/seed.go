// Package ops exposes the seed and export operations as reusable functions
// so both the CLI and the HTTP dashboard can invoke them.
package ops

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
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
			Payload:   generateXMLPayload(rng, i, svc, lvl, ts),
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

// ── XML payload generator ─────────────────────────────────────────────────────

var (
	xmlRegions = []string{"us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"}
	xmlActions = []string{"login", "logout", "create", "update", "delete", "read", "publish", "consume"}
)

func generateXMLPayload(rng *rand.Rand, id int, service, level string, ts time.Time) string {
	var b strings.Builder

	fmt.Fprintf(&b, `<event id="%d" ts="%s">`, id, ts.Format(time.RFC3339))
	fmt.Fprintf(&b, `<service>%s</service>`, service)
	fmt.Fprintf(&b, `<level>%s</level>`, level)
	fmt.Fprintf(&b, `<action>%s</action>`, xmlActions[rng.Intn(len(xmlActions))])

	switch rng.Intn(4) {
	case 0:
		// Tier 1 — tiny: header only

	case 1:
		// Tier 2 — small
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))

	case 2:
		// Tier 3 — medium
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))
		fmt.Fprintf(&b, `<metadata>`)
		fmt.Fprintf(&b, `<region>%s</region>`, xmlRegions[rng.Intn(len(xmlRegions))])
		fmt.Fprintf(&b, `<version>%d.%d.%d</version>`, rng.Intn(5)+1, rng.Intn(10), rng.Intn(100))
		fmt.Fprintf(&b, `<durationMs>%d</durationMs>`, rng.Intn(5000))
		fmt.Fprintf(&b, `</metadata>`)

	case 3:
		// Tier 4 — large
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))
		fmt.Fprintf(&b, `<metadata>`)
		fmt.Fprintf(&b, `<region>%s</region>`, xmlRegions[rng.Intn(len(xmlRegions))])
		fmt.Fprintf(&b, `<version>%d.%d.%d</version>`, rng.Intn(5)+1, rng.Intn(10), rng.Intn(100))
		fmt.Fprintf(&b, `<durationMs>%d</durationMs>`, rng.Intn(5000))
		fmt.Fprintf(&b, `<retryCount>%d</retryCount>`, rng.Intn(5))
		fmt.Fprintf(&b, `</metadata>`)
		fmt.Fprintf(&b, `<params>`)
		for j := 0; j < rng.Intn(8)+2; j++ {
			fmt.Fprintf(&b, `<param key="p%d">%08x</param>`, j, rng.Uint32())
		}
		fmt.Fprintf(&b, `</params>`)
	}

	b.WriteString(`</event>`)
	return b.String()
}
