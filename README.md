# logexport

Import, generate, and query web-log records (matching a real WebLogs export shape — see
`fake_data/fake.csv`) as Parquet files, using DuckDB — from the command line, a web dashboard, or
an MCP client. Records come from three interchangeable sources: a synthetic generator, a CSV
import, or a PostgreSQL export.

Hive-style partitioning (`year=YYYY/month=MM/day=DD/*.parquet`) enables efficient date-based queries without scanning irrelevant data.

There's no severity/level column in the source schema — every record can represent success or
failure. The dashboard derives a display level (ERROR/WARN/INFO) from `response_status` at query
time; nothing is stored.

## Quick start (no database required)

```bash
go run . seed            # 1M synthetic web-log records → Parquet
go run . query summary   # counts by day and derived level
go run . serve           # dashboard at http://localhost:8080
```

Or import a real CSV export directly:

```bash
go run . import fake_data/fake.csv
go run . query summary
```

## Commands

### `seed` — Generate test data (no PostgreSQL needed)

Writes **1,000,000** synthetic web-log records to `data/` with a realistic distribution of pages,
servers, response statuses, journeys, and correlation IDs.

```bash
go run . seed
```

Set `SEED=<int>` for deterministic output.

### `import` — CSV → Parquet

Streams a CSV file matching the WebLogs export column order (`WebLogId,UserId,WebCallId,
CorrelationId,Page,Browser,ResponseStatus,RowData,Error,StackTrace,TransferredInd,
TransferFailedInd,CreatedOn,CreatedBy,ServerName,SbsResponses,CleansedInd,JourneyName,StepNumber,
Product,CompressedInd`) directly into Parquet — no database involved. The header is validated
before importing, so a mismatched schema fails fast.

```bash
go run . import fake_data/fake.csv
```

### `seed-db` — Insert test data into PostgreSQL

Inserts **100,000** synthetic records directly into the `web_logs` table (created automatically).

```bash
go run . seed-db
```

### `export` — PostgreSQL → Parquet

Read `web_logs` from PostgreSQL and write partitioned Parquet files.

```bash
go run . export --full          # all rows
go run . export --incremental   # only new rows since last run
```

State is tracked in `state/export_state.json` so incremental exports know where they left off.

### `serve` — HTTP dashboard

Serves an embedded HTML dashboard on `PORT` (default `8080`).

```bash
go run . serve
# → http://localhost:8080
```

### `query` — DuckDB-powered search

| Subcommand | Description |
|---|---|
| `summary` | Counts by day and level (level derived from `response_status`) |
| `errors` | Top 20 pages by problem-call volume |
| `correlation <id>` | All records sharing a correlation ID |
| `recent [N]` | Most recent N problem records (default 20) |
| `col <column> <value>` | Exact match across all partitions |

`query col` flags:

| Flag | Effect |
|---|---|
| `--like` | Substring match (`ILIKE %value%`) instead of exact |
| `--regex` | Full regex match (`regexp_matches`) instead of exact |
| `--limit N` | Cap result rows (default 100, max 10 000) |
| `--from YYYY-MM-DD` / `--to YYYY-MM-DD` | Partition-pruned date range |
| `--extract <field>` | Extract a named field from the `row_data` JSON |

Queryable columns: `web_log_id`, `user_id`, `web_call_id`, `correlation_id`, `page`, `browser`,
`response_status`, `row_data`, `error`, `stack_trace`, `transferred_ind`, `transfer_failed_ind`,
`created_by`, `server_name`, `sbs_responses`, `cleansed_ind`, `journey_name`, `step_number`,
`product`, `compressed_ind`, `ip_address` (promoted from `row_data`'s JSON at ingest time).
`web_log_id`/`response_status`/`step_number` are numeric and support `>`/`>=`/`<`/`<=`; the four
`*_ind` columns are boolean (`true`/`false`) and only support `eq`/`ne`. The CLI only exposes one
condition at a time; the HTTP/MCP APIs support stacking many.

```bash
go run . query col page User.Login
go run . query col error "timeout" --like --limit 50
go run . query correlation 9eaca81e-aaed-42c3-bb38-8e20b84b803f
```

The dashboard's **Column Search** page goes further than the CLI: it's a filter builder where you
stack any number of AND-ed conditions — e.g. `page = User.Login AND response_status >= 500 AND
transferred_ind is false` — mixing string operators (is / is not / contains / regex), numeric
comparisons, and boolean flags in one search. `response_status` is `NULL` for records that never
recorded a status, so numeric comparisons correctly exclude those rows rather than treating a
missing value as zero.

### `mcp` — MCP server (for Claude Desktop, etc.)

Runs an MCP server over stdio with tools matching every query command, plus seed/import/export operations and watchable resources.

```bash
logexport mcp
```

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `POSTGRES_DSN` | `postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable` | PostgreSQL connection string |
| `OUTPUT_DIR` | `data` | Root for Hive-partitioned Parquet output |
| `BATCH_SIZE` | `10000` | Rows per PostgreSQL fetch |
| `STATE_FILE` | `state/export_state.json` | Incremental export checkpoint |
| `PORT` | `8080` | HTTP dashboard port |

## Build

```bash
make native          # build for current machine
make all             # darwin + linux + windows
make linux-docker    # linux binaries via Docker (no local cross-compiler)
```

See `make help` for all targets and cross-compiler setup.

## Architecture

```
main.go             CLI entry point, command dispatch
config/             Environment-based configuration
models/             LogRecord struct with Parquet tags (mirrors the WebLogs export schema)
internal/
  duckdb/           DuckDB query engine (conditions, search, aggregate)
  mcpserver/        MCP stdio server with tools + resources
  ops/              Seed data generation, CSV import, export orchestration
  parquet/          Hive-partitioned Parquet writer
  postgres/         PostgreSQL reader with batched keyset pagination
  web/              Embedded HTTP dashboard
```

### Data flow

```
fake_data/*.csv ─── import ───┐
                               │
PostgreSQL web_logs ── export ┼──▶ data/year=YYYY/month=MM/day=DD/*.parquet
                               │      hive_partitioning=true
synthetic generator ── seed ──┘
                                      │
                                      ▼
                        DuckDB in-memory queries (summary, errors, correlation, col, recent)
                                      │
                                      ├── CLI (query subcommands)
                                      ├── HTTP dashboard (serve)
                                      └── MCP server (mcp)
```

## Requirements

- **Go** ≥ 1.24
- **C compiler** (CGO required by `go-duckdb`)
- PostgreSQL (for `export` and `seed-db` only; `seed`, `import`, and `query` work standalone)
