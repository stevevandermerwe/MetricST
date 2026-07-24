// logexport — export PostgreSQL application logs to Parquet and query them with DuckDB.
//
// Usage:
//
//	logexport seed                              Generate synthetic log records (no DB needed)
//	logexport export --full                     Full export: all rows from app_logs
//	logexport export --incremental              Incremental: only rows added since last run
//	logexport serve                             Start the embedded HTTP dashboard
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
//	PORT          HTTP dashboard port     (default: 8080)
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"

	"github.com/metricst/logexport/config"
	"github.com/metricst/logexport/internal/duckdb"
	"github.com/metricst/logexport/internal/mcpserver"
	"github.com/metricst/logexport/internal/ops"
	"github.com/metricst/logexport/internal/web"
)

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
		err = runSeed(ctx, cfg)
	case "seed-db":
		err = runSeedDB(ctx, cfg)
	case "export":
		err = runExport(ctx, cfg, os.Args[2:])
	case "serve":
		err = runServe(cfg)
	case "query":
		err = runQuery(ctx, cfg, os.Args[2:])
	case "mcp":
		err = runMCP(ctx, cfg)
	default:
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		log.Fatalf("error: %v", err)
	}
}

// ── seed ──────────────────────────────────────────────────────────────────────

func runSeed(ctx context.Context, cfg *config.Config) error {
	fmt.Printf("Seeding %d synthetic log records into %s …\n", ops.SeedTotal, cfg.OutputDir)

	last := int64(0)
	err := ops.RunSeed(ctx, cfg, func(done, total int64) {
		if done != last {
			fmt.Printf("  %d / %d\n", done, total)
			last = done
		}
	})
	if err != nil {
		return err
	}
	fmt.Println("Done. Run `logexport query summary` to explore the data.")
	return nil
}

func runSeedDB(ctx context.Context, cfg *config.Config) error {
	fmt.Printf("Seeding %d synthetic log records into PostgreSQL …\n", ops.SeedDBTotal)

	last := int64(0)
	err := ops.RunSeedDB(ctx, cfg, func(done, total int64) {
		if done != last {
			fmt.Printf("  %d / %d\n", done, total)
			last = done
		}
	})
	if err != nil {
		return err
	}
	fmt.Println("Done. Run `logexport export --full` to export to Parquet.")
	return nil
}

// ── export ────────────────────────────────────────────────────────────────────

func runExport(ctx context.Context, cfg *config.Config, args []string) error {
	mode := "full"
	for _, a := range args {
		if a == "--incremental" {
			mode = "incremental"
		}
	}

	if mode == "incremental" {
		state, err := ops.LoadState(cfg.StateFile)
		if err != nil {
			return err
		}
		fmt.Printf("Incremental export — continuing from id > %d\n", state.LastExportedID)
	} else {
		fmt.Println("Full export — reading all rows from app_logs …")
	}

	exported := int64(0)
	return ops.RunExport(ctx, cfg, mode, func(done int64) {
		exported = done
		fmt.Printf("  %d rows exported…\n", exported)
	})
}

// ── serve ─────────────────────────────────────────────────────────────────────

func runServe(cfg *config.Config) error {
	addr := fmt.Sprintf(":%d", cfg.Port)
	srv := web.New(cfg)
	fmt.Printf("Dashboard listening on http://localhost%s\n", addr)
	return http.ListenAndServe(addr, srv.Handler())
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
			return fmt.Errorf("usage: query col <column> <value> [--like] [--regex] [--limit N] [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--extract <field>]\n  columns: id | level | service | message | trace_id | payload")
		}
		q := duckdb.ColumnQuery{
			Column: args[1],
			Value:  args[2],
			Limit:  0, // 0 triggers default limit logic in QueryByColumn
		}
		for i := 3; i < len(args); i++ {
			switch args[i] {
			case "--like":
				q.UseLike = true
			case "--regex":
				q.UseRegex = true
			case "--limit":
				if i+1 >= len(args) {
					return fmt.Errorf("--limit requires a value")
				}
				n, parseErr := strconv.Atoi(args[i+1])
				if parseErr != nil || n <= 0 {
					return fmt.Errorf("--limit must be a positive integer, got %q", args[i+1])
				}
				q.Limit = n
				i++
			case "--from":
				if i+1 >= len(args) {
					return fmt.Errorf("--from requires a date (YYYY-MM-DD)")
				}
				q.FromDate = args[i+1]
				i++
			case "--to":
				if i+1 >= len(args) {
					return fmt.Errorf("--to requires a date (YYYY-MM-DD)")
				}
				q.ToDate = args[i+1]
				i++
			case "--extract":
				if i+1 >= len(args) {
					return fmt.Errorf("--extract requires a field name")
				}
				q.ExtractField = args[i+1]
				i++
			}
		}
		return duckdb.SearchByColumn(ctx, db, cfg.OutputDir, q, os.Stdout)

	default:
		return fmt.Errorf("unknown query command %q — try: summary | errors | trace <id> | recent [N] | col <column> <value>", args[0])
	}
}

// ── mcp ───────────────────────────────────────────────────────────────────────

// runMCP starts the MCP server over stdio for integration with MCP clients.
func runMCP(ctx context.Context, cfg *config.Config) error {
	log.SetOutput(io.Discard)
	return mcpserver.Start(ctx, cfg)
}

// ── usage ─────────────────────────────────────────────────────────────────────

func printUsage() {
	os.Stdout.WriteString(`logexport — PostgreSQL log exporter to Parquet / DuckDB

COMMANDS
  seed                  Write 1 000 000 synthetic records to Parquet (no database required)
  seed-db               Write 100 000 synthetic records to PostgreSQL
  export [flags]        Export app_logs from PostgreSQL to Parquet files
    --full              Full export — reads every row   (default)
    --incremental       Incremental — only rows since last run
  serve                 Start embedded HTML dashboard (default port 8080)

  query <command>       Query the Parquet files using DuckDB
    summary             Counts by day and log level
    errors              Top error/warn services (top 20)
    trace <id>          All records for a distributed trace ID
    recent [N]          Most recent N error/warn records (default: 20)
    col <column> <value>          Exact match across all partitions
      --like            Substring search (ILIKE %value%)
      --regex           Full regex match (regexp_matches)
      --limit N         Cap result rows (default: 100, max 10 000)
      --from YYYY-MM-DD Partition pruning start date
      --to YYYY-MM-DD   Partition pruning end date
      --extract <field> Extract named field from XML/JSON payload
      Queryable columns: id | level | service | message | trace_id | payload

ENVIRONMENT VARIABLES
  POSTGRES_DSN   postgres://user:pass@host:5432/db?sslmode=disable
  OUTPUT_DIR     Root directory for Parquet output  (default: data)
  BATCH_SIZE     Rows fetched per PostgreSQL query   (default: 10000)
  STATE_FILE     Incremental checkpoint file         (default: state/export_state.json)
  PORT           HTTP dashboard port                 (default: 8080)

QUICK START (no database)
  go run . seed            # generate data
  go run . query summary   # inspect via CLI
  go run . serve           # open http://localhost:8080
  logexport mcp            # run MCP server over stdio (for Claude Desktop)
`)
}
