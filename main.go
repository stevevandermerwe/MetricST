// logexport — export web-log records to Parquet and query them with DuckDB.
//
// Usage:
//
//	logexport seed                                   Generate synthetic web-log records (no DB needed)
//	logexport import <path.csv>                       Import a WebLogs-shaped CSV directly into Parquet
//	logexport export --full                           Full export: all rows from web_logs
//	logexport export --incremental                    Incremental: only rows added since last run
//	logexport serve                                   Start the embedded HTTP dashboard
//	logexport query summary                           Counts by day and level (derived from response_status)
//	logexport query errors                             Top pages by problem-call volume
//	logexport query correlation <id>                  All records sharing a correlation ID
//	logexport query recent [N]                        Most recent N problem records (default 20)
//	logexport query col <column> <value>              Exact match across all partitions
//	logexport query col <column> <value> --like       Substring match (ILIKE) across all partitions
//	logexport query col <column> <value> --limit N    Cap result rows (default 100)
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
	case "import":
		err = runImport(ctx, cfg, os.Args[2:])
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
	fmt.Printf("Seeding %d synthetic web-log records into %s …\n", ops.SeedTotal, cfg.OutputDir)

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
	fmt.Printf("Seeding %d synthetic web-log records into PostgreSQL …\n", ops.SeedDBTotal)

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

// ── import ────────────────────────────────────────────────────────────────────

func runImport(ctx context.Context, cfg *config.Config, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: import <path-to-csv>")
	}
	path := args[0]
	fmt.Printf("Importing %s into %s …\n", path, cfg.OutputDir)

	last := int64(0)
	err := ops.RunImportCSV(ctx, cfg, path, func(done int64) {
		last = done
		fmt.Printf("  %d rows imported…\n", last)
	})
	if err != nil {
		return err
	}
	fmt.Printf("Done. Imported %d rows. Run `logexport query summary` to explore the data.\n", last)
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
		fmt.Printf("Incremental export — continuing from web_log_id > %d\n", state.LastExportedID)
	} else {
		fmt.Println("Full export — reading all rows from web_logs …")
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
		fmt.Println("Available query commands: summary | errors | correlation <id> | recent [N] | col <column> <value> [--like] [--limit N]")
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
		return duckdb.ErrorsByPage(ctx, db, cfg.OutputDir, os.Stdout)

	case "correlation":
		if len(args) < 2 {
			return fmt.Errorf("usage: query correlation <correlation-id>")
		}
		return duckdb.SearchByCorrelationID(ctx, db, cfg.OutputDir, args[1], os.Stdout)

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
			return fmt.Errorf("usage: query col <column> <value> [--like] [--regex] [--limit N] [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--extract <field>]\n  columns: %v", duckdb.QueryableColumns())
		}
		op := duckdb.OpEq
		var limit int
		var fromDate, toDate, extractField string
		for i := 3; i < len(args); i++ {
			switch args[i] {
			case "--like":
				op = duckdb.OpLike
			case "--regex":
				op = duckdb.OpRegex
			case "--limit":
				if i+1 >= len(args) {
					return fmt.Errorf("--limit requires a value")
				}
				n, parseErr := strconv.Atoi(args[i+1])
				if parseErr != nil || n <= 0 {
					return fmt.Errorf("--limit must be a positive integer, got %q", args[i+1])
				}
				limit = n
				i++
			case "--from":
				if i+1 >= len(args) {
					return fmt.Errorf("--from requires a date (YYYY-MM-DD)")
				}
				fromDate = args[i+1]
				i++
			case "--to":
				if i+1 >= len(args) {
					return fmt.Errorf("--to requires a date (YYYY-MM-DD)")
				}
				toDate = args[i+1]
				i++
			case "--extract":
				if i+1 >= len(args) {
					return fmt.Errorf("--extract requires a field name")
				}
				extractField = args[i+1]
				i++
			}
		}
		q := duckdb.ColumnQuery{
			Conditions:   []duckdb.Condition{{Column: args[1], Operator: op, Value: args[2]}},
			Limit:        limit, // 0 triggers default limit logic in QueryByColumn
			FromDate:     fromDate,
			ToDate:       toDate,
			ExtractField: extractField,
		}
		return duckdb.SearchByColumn(ctx, db, cfg.OutputDir, q, os.Stdout)

	default:
		return fmt.Errorf("unknown query command %q — try: summary | errors | correlation <id> | recent [N] | col <column> <value>", args[0])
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
	os.Stdout.WriteString(`logexport — web-log exporter to Parquet / DuckDB

COMMANDS
  seed                  Write 1 000 000 synthetic records to Parquet (no database required)
  import <path.csv>     Import a WebLogs-shaped CSV file directly into Parquet
  seed-db               Write 100 000 synthetic records to PostgreSQL
  export [flags]        Export web_logs from PostgreSQL to Parquet files
    --full              Full export — reads every row   (default)
    --incremental       Incremental — only rows since last run
  serve                 Start embedded HTML dashboard (default port 8080)

  query <command>       Query the Parquet files using DuckDB
    summary             Counts by day and level (level is derived from response_status)
    errors              Top pages by problem-call volume (top 20)
    correlation <id>     All records sharing a correlation ID
    recent [N]          Most recent N problem records (default: 20)
    col <column> <value>          Exact match across all partitions
      --like            Substring search (ILIKE %value%)
      --regex           Full regex match (regexp_matches)
      --limit N         Cap result rows (default: 100, max 10 000)
      --from YYYY-MM-DD Partition pruning start date
      --to YYYY-MM-DD   Partition pruning end date
      --extract <field> Extract named field from the row_data JSON
      Queryable columns: web_log_id | user_id | web_call_id | correlation_id | page |
                         browser | response_status | row_data | error | stack_trace |
                         transferred_ind | transfer_failed_ind | created_by | server_name |
                         sbs_responses | cleansed_ind | journey_name | step_number | product |
                         compressed_ind | ip_address
      (web_log_id/response_status/step_number are numeric; the four *_ind columns are
       boolean and only support exact/--like is not valid on them; --like/--regex apply
       to text columns only)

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
