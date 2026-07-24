# logexport

Export PostgreSQL application logs to Parquet files and query them with DuckDB — from the command line, a web dashboard, or an MCP client.

Hive-style partitioning (`year=YYYY/month=MM/day=DD/*.parquet`) enables efficient date-based queries without scanning irrelevant data.

## Quick start (no database required)

```bash
go run . seed            # 1M synthetic log records → Parquet
go run . query summary   # counts by day and level
go run . serve           # dashboard at http://localhost:8080
```

## Commands

### `seed` — Generate test data (no PostgreSQL needed)

Writes **1,000,000** synthetic log records to `data/` with a realistic distribution of services, log levels, timestamps, and trace IDs.

```bash
go run . seed
```

Set `SEED=<int>` for deterministic output.

### `seed-db` — Insert test data into PostgreSQL

Inserts **100,000** synthetic records directly into the `app_logs` table.

```bash
go run . seed-db
```

### `export` — PostgreSQL → Parquet

Read `app_logs` from PostgreSQL and write partitioned Parquet files.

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
| `summary` | Counts by day and log level |
| `errors` | Top 20 services by error/warn volume |
| `trace <id>` | All records for a distributed trace ID |
| `recent [N]` | Most recent N error/warn records (default 20) |
| `col <column> <value>` | Exact match across all partitions |

`query col` flags:

| Flag | Effect |
|---|---|
| `--like` | Substring match (`ILIKE %value%`) instead of exact |
| `--limit N` | Cap result rows (default 100) |

Queryable columns: `id`, `level`, `service`, `message`, `trace_id`.

```bash
go run . query col service payment-service
go run . query col message "timeout" --like --limit 50
go run . query trace trace-00000001
```

### `mcp` — MCP server (for Claude Desktop, etc.)

Runs an MCP server over stdio with tools matching every query command, plus seed/export operations and watchable resources.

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
models/             LogRecord struct with Parquet tags
internal/
  duckdb/           DuckDB query engine (open, search, aggregate)
  mcpserver/        MCP stdio server with tools + resources
  ops/              Seed data generation + export orchestration
  parquet/          Hive-partitioned Parquet writer
  postgres/         PostgreSQL reader with batched keyset pagination
  web/              Embedded HTTP dashboard
```

### Data flow

```
PostgreSQL app_logs
  │  export --full / --incremental
  ▼
data/year=YYYY/month=MM/day=DD/*.parquet
  │  hive_partitioning=true
  ▼
DuckDB in-memory queries (summary, errors, trace, col, recent)
  │
  ├── CLI (query subcommands)
  ├── HTTP dashboard (serve)
  └── MCP server (mcp)
```

## Requirements

- **Go** ≥ 1.24
- **C compiler** (CGO required by `go-duckdb`)
- PostgreSQL (for `export` and `seed-db` only; `seed` + `query` work standalone)
