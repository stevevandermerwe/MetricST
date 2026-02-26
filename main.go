// logexport — export PostgreSQL application logs to Parquet and query them with DuckDB.
//
// Usage:
//
//	logexport seed                              Generate synthetic log records (no DB needed)
//	logexport export --full                     Full export: all rows from app_logs
//	logexport export --incremental              Incremental: only rows added since last run
//	logexport query summary                     Counts by day and log level
//	logexport query errors                      Top error/warn services
//	logexport query trace <id>                  All records for a trace ID
//	logexport query recent [N]                  Most recent N error/warn records (default 20)
//	logexport query col <column> <value>        Exact match across all partitions
//	logexport query col <column> <value> --like Substring match (ILIKE) across all partitions
//	logexport query col <column> <value> --limit N  Cap result rows (default 100)
//
// Configuration via environment variables:
//
//	POSTGRES_DSN  PostgreSQL DSN          (default: postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable)
//	OUTPUT_DIR    Parquet output root     (default: data)
//	BATCH_SIZE    Rows per DB fetch       (default: 10000)
//	STATE_FILE    Incremental state path  (default: state/export_state.json)
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers "pgx" driver for database/sql

	"github.com/metricst/logexport/config"
	"github.com/metricst/logexport/internal/duckdb"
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

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cfg := config.Load()
	ctx := context.Background()

	var err error
	switch os.Args[1] {
	case "seed":
		err = runSeed(cfg)
	case "export":
		err = runExport(ctx, cfg, os.Args[2:])
	case "query":
		err = runQuery(ctx, cfg, os.Args[2:])
	default:
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		log.Fatalf("error: %v", err)
	}
}

// ── seed ─────────────────────────────────────────────────────────────────────

func runSeed(cfg *config.Config) error {
	const total = 1_000_000
	fmt.Printf("Seeding %d synthetic log records into %s …\n", total, cfg.OutputDir)

	levels := []string{"DEBUG", "INFO", "INFO", "INFO", "WARN", "ERROR"} // weighted distribution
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
	for i := 1; i <= total; i++ {
		// Spread records randomly across the last 30 days.
		offset := time.Duration(rng.Intn(30*24)) * time.Hour
		ts := now.Add(-offset)

		svc := services[rng.Intn(len(services))]
		lvl := levels[rng.Intn(len(levels))]
		r := models.LogRecord{
			ID:        int64(i),
			Level:     lvl,
			Service:   svc,
			Message:   messages[rng.Intn(len(messages))],
			TraceID:   fmt.Sprintf("trace-%08x", rng.Uint32()),
			CreatedAt: ts,
			Payload:   generateXMLPayload(rng, i, svc, lvl, ts),
		}
		batch = append(batch, r)

		if len(batch) == 100 {
			if err := pw.WriteBatch(batch); err != nil {
				return err
			}
			batch = batch[:0]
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

	fmt.Println("Done. Run `logexport query summary` to explore the data.")
	return nil
}

// ── export ────────────────────────────────────────────────────────────────────

func runExport(ctx context.Context, cfg *config.Config, args []string) error {
	incremental := false
	for _, a := range args {
		switch a {
		case "--incremental":
			incremental = true
		case "--full":
			// default — nothing to do
		}
	}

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

	writeBatch := func(batch []models.LogRecord) error {
		return pw.WriteBatch(batch)
	}

	var (
		total       int64
		highWaterID int64
	)

	if incremental {
		state, err := loadState(cfg.StateFile)
		if err != nil {
			return err
		}
		fmt.Printf("Incremental export — continuing from id > %d\n", state.LastExportedID)

		total, highWaterID, err = postgres.ReadIncremental(ctx, db, state.LastExportedID, cfg.BatchSize, writeBatch)
		if err != nil {
			return err
		}
	} else {
		fmt.Println("Full export — reading all rows from app_logs …")
		total, highWaterID, err = postgres.ReadAllBatched(ctx, db, cfg.BatchSize, writeBatch)
		if err != nil {
			return err
		}
	}

	if err := pw.Close(); err != nil {
		return err
	}

	fmt.Printf("Exported %d records. Highest id: %d\n", total, highWaterID)

	// Persist the checkpoint so the next --incremental run knows where to start.
	return saveState(cfg.StateFile, &ExportState{
		LastExportedID: highWaterID,
		LastRunAt:      time.Now().UTC(),
		TotalExported:  total,
	})
}

// ── query ─────────────────────────────────────────────────────────────────────

func runQuery(ctx context.Context, cfg *config.Config, args []string) error {
	if len(args) == 0 {
		fmt.Println("Available query commands: summary | errors | trace <id> | recent [N] | col <column> <value> [--like] [--limit N]")
		return nil
	}

	db, err := duckdb.Open()
	if err != nil {
		return err
	}
	defer db.Close()

	switch args[0] {
	case "summary":
		return duckdb.SummaryByDayAndLevel(ctx, db, cfg.OutputDir, os.Stdout)

	case "errors":
		return duckdb.ErrorsByService(ctx, db, cfg.OutputDir, os.Stdout)

	case "trace":
		if len(args) < 2 {
			return fmt.Errorf("usage: query trace <trace-id>")
		}
		return duckdb.SearchByTraceID(ctx, db, cfg.OutputDir, args[1], os.Stdout)

	case "recent":
		limit := 20
		if len(args) >= 2 {
			n, err := strconv.Atoi(args[1])
			if err != nil || n <= 0 {
				return fmt.Errorf("recent: N must be a positive integer, got %q", args[1])
			}
			limit = n
		}
		return duckdb.RecentErrors(ctx, db, cfg.OutputDir, limit, os.Stdout)

	case "col":
		if len(args) < 3 {
			return fmt.Errorf("usage: query col <column> <value> [--like] [--limit N]\n  columns: id | level | service | message | trace_id")
		}
		column := args[1]
		value := args[2]
		limit := 100
		useLike := false
		for i := 3; i < len(args); i++ {
			switch args[i] {
			case "--like":
				useLike = true
			case "--limit":
				if i+1 >= len(args) {
					return fmt.Errorf("--limit requires a value")
				}
				n, parseErr := strconv.Atoi(args[i+1])
				if parseErr != nil || n <= 0 {
					return fmt.Errorf("--limit must be a positive integer, got %q", args[i+1])
				}
				limit = n
				i++ // consume the next token
			}
		}
		return duckdb.SearchByColumn(ctx, db, cfg.OutputDir, column, value, limit, useLike, os.Stdout)

	default:
		return fmt.Errorf("unknown query command %q — try: summary | errors | trace <id> | recent [N] | col <column> <value>", args[0])
	}
}

// ── XML payload generator ─────────────────────────────────────────────────────

// regions and versions used to make payloads look realistic.
var (
	xmlRegions = []string{"us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"}
	xmlActions = []string{"login", "logout", "create", "update", "delete", "read", "publish", "consume"}
)

// generateXMLPayload produces a variable-length XML document that simulates
// the kind of structured event data you might attach to a log record.
// The size varies across four tiers (tiny → small → medium → large) so the
// Parquet column stores genuinely heterogeneous payload lengths.
func generateXMLPayload(rng *rand.Rand, id int, service, level string, ts time.Time) string {
	var b strings.Builder

	// All payloads share a common header.
	fmt.Fprintf(&b, `<event id="%d" ts="%s">`, id, ts.Format(time.RFC3339))
	fmt.Fprintf(&b, `<service>%s</service>`, service)
	fmt.Fprintf(&b, `<level>%s</level>`, level)
	fmt.Fprintf(&b, `<action>%s</action>`, xmlActions[rng.Intn(len(xmlActions))])

	switch rng.Intn(4) {
	case 0:
		// Tier 1 — tiny: header only (~100 bytes)

	case 1:
		// Tier 2 — small: add request + user context (~200 bytes)
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))

	case 2:
		// Tier 3 — medium: add metadata block (~350 bytes)
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))
		fmt.Fprintf(&b, `<metadata>`)
		fmt.Fprintf(&b, `<region>%s</region>`, xmlRegions[rng.Intn(len(xmlRegions))])
		fmt.Fprintf(&b, `<version>%d.%d.%d</version>`, rng.Intn(5)+1, rng.Intn(10), rng.Intn(100))
		fmt.Fprintf(&b, `<durationMs>%d</durationMs>`, rng.Intn(5000))
		fmt.Fprintf(&b, `</metadata>`)

	case 3:
		// Tier 4 — large: full metadata + variable number of key-value params (~500–1000 bytes)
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

// ── state helpers ─────────────────────────────────────────────────────────────

func loadState(path string) (*ExportState, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return &ExportState{}, nil // first run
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

func saveState(path string, s *ExportState) error {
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

// ── usage ─────────────────────────────────────────────────────────────────────

func printUsage() {
	fmt.Print(`logexport — PostgreSQL log exporter to Parquet / DuckDB

COMMANDS
  seed                  Write 1 000 synthetic records (no database required)
  export [flags]        Export app_logs from PostgreSQL to Parquet files
    --full              Full export — reads every row   (default)
    --incremental       Incremental — only rows since last run

  query <command>       Query the Parquet files using DuckDB
    summary             Counts by day and log level
    errors              Top error/warn services (top 20)
    trace <id>          All records for a distributed trace ID
    recent [N]          Most recent N error/warn records (default: 20)
    col <column> <value>          Exact match across all partitions
      --like            Substring search (ILIKE %value%) instead of exact match
      --limit N         Cap result rows (default: 100)
      Queryable columns: id | level | service | message | trace_id
      (payload is stored but not filterable; shown as 80-char preview in results)

ENVIRONMENT VARIABLES
  POSTGRES_DSN   postgres://user:pass@host:5432/db?sslmode=disable
  OUTPUT_DIR     Root directory for Parquet output  (default: data)
  BATCH_SIZE     Rows fetched per PostgreSQL query   (default: 10000)
  STATE_FILE     Incremental checkpoint file         (default: state/export_state.json)

QUICK START (no database)
  go run . seed            # generate data
  go run . query summary   # inspect it
`)
}
