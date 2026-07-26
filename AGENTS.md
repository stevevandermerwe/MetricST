# AGENTS.md — Agentic Coding Guidelines

Project is `logexport` — Go CLI + HTTP dashboard + MCP server for ingesting web-log records into Parquet and querying them with DuckDB.

## Quick start (no database)

```bash
go run . seed                # 1M synthetic records → data/
go run . query summary       # inspect via CLI
go run . serve               # http://localhost:8080
go run . mcp                 # MCP stdio server (for Claude Desktop etc.)
```

## Build commands

```bash
go run .                     # Run directly (needs CGO)
make native                  # Build for current machine
make all                     # darwin + linux + windows
make linux-docker            # Linux binaries via Docker (no local cross-compiler)
make clean                   # rm -rf dist/
make seed                    # Build native binary then run `seed`
make query                   # Build native binary then run `query summary`
make help                    # Print all targets with cross-compiler setup notes
```

Cross-compilation requires CGO (go-duckdb dependency). macOS uses Apple clang; Linux cross-builds require Docker (`make linux-docker`) or `musl-cross` + `mingw-w64` brew formulae. See `make help`.

## Test commands

```bash
go test ./...                # All tests
go test -v -run TestName ./...
go test -cover ./...
```

Tests exist in `internal/duckdb/conditions_test.go`, `internal/duckdb/data_test.go`, `internal/ops/row_data_fields_test.go`, `internal/ops/shared_test.go`. DuckDB tests open real in-memory DuckDB instances and write actual Parquet files via `t.TempDir()`.

## Code quality

```bash
gofmt -w .                   # Format (required before committing)
go vet ./...                 # Static analysis
```

## CLI commands

All dispatch via `os.Args` switch in `main.go` (no cobra). Commands:

| Command | Description |
|---------|-------------|
| `seed` | Generate 1M synthetic records → Parquet (no DB) |
| `seed-db` | Insert 100K synthetic records into PostgreSQL |
| `import <path.csv>` | CSV → Parquet (validates header, fails fast on mismatch) |
| `export --full` | PostgreSQL web_logs → Parquet (all rows) |
| `export --incremental` | Only rows since last run (state in `state/export_state.json`) |
| `serve` | HTTP dashboard on `PORT` (default 8080) |
| `query summary` | Counts by day and derived level |
| `query errors` | Top 20 pages by problem-call volume |
| `query correlation <id>` | All records sharing a correlation ID |
| `query recent [N]` | Most recent N problem records (default 20) |
| `query col <column> <value> [flags]` | Column search (exact, --like, --regex, --limit, --from, --to, --extract) |
| `mcp` | MCP stdio server |

## Project structure

```
main.go                 CLI entry, os.Args dispatch
config/config.go        Env-var config loading (Load())
models/log_record.go    LogRecord struct with parquet tags
fake_data/fake.csv      Sample CSV for tests / import demo

internal/
  duckdb/               DuckDB query wrappers (conditions.go, data.go, querier.go)
    conditions.go       Column whitelist, operator validation, SQL frag building
    data.go             Query functions, result types, date range filtering
    querier.go          CLI output formatting (tabwriter)
  parquet/writer.go     Hive-partitioned Parquet writer (parquet-go library)
  postgres/reader.go    Keyset-paginated PostgreSQL reader
  ops/                  Seed gen, CSV import, export orchestration, row_data promotion
    seed.go             RunSeed (1M records)
    seed_db.go          RunSeedDB (100K into PG)
    import_csv.go       RunImportCSV with header validation
    export.go           RunExport with state persistence
    row_data_fields.go  ExtractRowDataFields (IPAddress from JSON)
    shared.go           GenerateWebLog, pools, helpers
  web/                  Embedded HTTP dashboard
    server.go           Routes, embed.FS for index.html
    handlers.go         JSON API + SSE streaming handlers
    static/index.html   Single-page dashboard UI
  mcpserver/server.go   MCP stdio server (tools + resources + change watcher)

data/                   Generated Parquet output (gitignored)
state/                  Incremental export checkpoint (gitignored)
```

## Application architecture

### Data flow

```
fake_data/*.csv ─── import ───┐
                               │
PostgreSQL web_logs ── export ─┼──▶ data/year=YYYY/month=MM/day=DD/*.parquet
                               │      hive_partitioning=true
synthetic generator ── seed ──┘
                                      │
                                      ▼
                        DuckDB in-memory queries (summary, errors, correlation, col, recent)
                                      │
                                      ├── CLI (query subcommands)
                                      ├── HTTP dashboard (/api/*)
                                      └── MCP server (stdio)
```

### Three access surfaces

Each surface supports the same query capabilities:
- **CLI**: synchronous, tabwriter-formatted output
- **HTTP dashboard**: JSON API + SSE streaming for long ops (seed, export, import)
- **MCP server**: stdio-based tools + resource templates with change notification via polling

### Key architectural decisions

- **No severity/level column stored** — level is derived from `response_status` via a `CASE` expression at query time (ERROR ≥500, WARN ≥400, INFO <400, UNKNOWN for NULL)
- **IPAddress is promoted from RowData JSON** at ingest time (seed, CSV import, PG export) via `ExtractRowDataFields`. Not stored in the source DB; added as a real Parquet column during the write path.
- **All DuckDB queries use `read_parquet()` with `hive_partitioning := true`** — never a DuckDB-native table. Queries are fully dynamic (no persistent DuckDB catalog).
- **Keyset pagination** for PostgreSQL exports (WHERE web_log_id > cursor ORDER BY web_log_id LIMIT N). No OFFSET.
- **CSV import validates header before processing** — `validateCSVHeader` checks exact column order so a schema mismatch fails instantly.
- **Context cancellation** is checked at batch boundaries (every 100 records in seed, every 1000 in CSV import).

## Naming conventions

- **Packages**: lowercase, short, descriptive (`config`, `models`, `duckdb`)
- **Exported**: PascalCase (`Load()`, `Config`, `LogRecord`)
- **Unexported**: camelCase (`getEnv`, `partitionKey`, `openOrGet`)
- **Constants**: PascalCase exported, camelCase unexported
- **Acronyms**: keep original casing (`URL`, not `Url`)

## Error handling patterns

```go
// Wrap with %w for error chain
return fmt.Errorf("duckdb: open: %w", err)

// Use defer for cleanup with firstErr capture
func (pw *PartitionedWriter) Close() error {
    var firstErr error
    for key, p := range pw.partitions {
        if err := p.writer.Close(); err != nil && firstErr == nil {
            firstErr = fmt.Errorf("closing writer for %s: %w", key, err)
        }
        if err := p.file.Close(); err != nil && firstErr == nil {
            firstErr = fmt.Errorf("closing file for %s: %w", key, err)
        }
    }
    return firstErr
}
```

## Import groupings

```go
import (
    "context"
    "fmt"
    "os"

    "github.com/jackc/pgx/v5/stdlib"
    "github.com/marcboeker/go-duckdb"
    "github.com/metricst/logexport/config"
)
```

## DuckDB query patterns

### Column whitelist

All user-supplied column names are validated against `queryableColumns` map in `internal/duckdb/conditions.go`. SQL values use `?` placeholders — never string interpolation for values.

### Column types for operators

- **Numeric columns** (`web_log_id`, `response_status`, `step_number`): support `eq`, `ne`, `gt`, `gte`, `lt`, `lte`
- **Boolean columns** (`transferred_ind`, `transfer_failed_ind`, `cleansed_ind`, `compressed_ind`): support `eq`, `ne` only; parsed as `true`/`false`
- **Text columns** (all others): support `eq`, `ne`, `like` (ILIKE), `regex` (regexp_matches)

### Date range filtering

Uses dual strategy: precise `created_on >= CAST(? AS TIMESTAMP)` for correctness, plus coarse Hive partition string comparison (`(year || '-' || month || '-' || day) >= ?`) as a performance optimization for file pruning.

Bare dates (`2026-01-02`) remain inclusive of the full day via `upperBoundTimestamp`. RFC3339 timestamps (`2026-01-02T15:04:05Z`) pass through unchanged for precise ranges like "last 1 hour".

### Large text column handling

`row_data`, `stack_trace`, `sbs_responses` are truncated in list queries (`LEFT(col, N)` with N=80-200 depending on context). Full values are fetched on demand via `QueryFieldByID` (CLI not currently exposed; used by the HTTP/MCP APIs).

### Problem record definition

```sql
(response_status >= 400 OR (error IS NOT NULL AND error != ''))
```

## Parquet writer

Uses `github.com/parquet-go/parquet-go` (not go-duckdb for writing). The `PartitionedWriter` groups records by Hive partition key and opens one file per partition per run. Always call `Close()` — even on error paths — to avoid leaving corrupt Parquet files.

Known issue: `openOrGet(key, t)` has an unused `t` parameter (`gopls unusedparams`).

## Testing patterns

- Tests write real Parquet files to `t.TempDir()` directories
- DuckDB opens in-memory connections and reads back the written fixtures
- `shared_test.go` uses fuzz-style invariant checks across 200 random seeds
- `data_test.go` tests multi-condition AND queries, correlation search, and date range filtering (precise timestamps vs bare dates)

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_DSN` | `postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable` | PostgreSQL DSN |
| `OUTPUT_DIR` | `data` | Parquet output root |
| `BATCH_SIZE` | `10000` | Rows per PG fetch |
| `STATE_FILE` | `state/export_state.json` | Incremental export checkpoint |
| `PORT` | `8080` | HTTP dashboard port |
| `SEED` | random | Deterministic seed generation |

## Gotchas and non-obvious patterns

1. **CGO is required** because `go-duckdb` links against DuckDB's C library. `go run .` and `go test` need a working C compiler. Cross-compilation is complex — use `make linux-docker` instead of setting up cross-compilers locally.
2. **DuckDB opens in-memory** (`sql.Open("duckdb", "")`). There is no persisted DuckDB catalog; every query scans the filesystem for matching `.parquet` files.
3. **The CSV importer is strict**: the header must match `expectedCSVHeader` exactly (order-sensitive). A mismatch fails immediately rather than misaligning columns.
4. **The CLI is limited to single-condition queries** (`query col page User.Login`), but the HTTP and MCP APIs support multi-condition AND queries via JSON arrays. The `duckdb.ColumnQuery` type is the shared query model.
5. **The MCP server's `parquetVersion` function has a bug**: it uses `filepath.Glob` instead of `os.Stat` to read file metadata, so the version signal is coarse. Change detection works but isn't file-modification-time precise.
6. **RowData can be non-JSON**: sentinel values like `*`, `COMPRESSED:...`, or `Request: ...` are common. `ExtractRowDataFields` silently returns `""` for these (not an error).
7. **`response_status` is nullable** (`*int64`). Numeric comparisons correctly exclude NULL rows (SQL three-valued logic). Boolean and string comparisons do not filter out NULLs.
8. **The application binary is named `logexport`** but the module path is `github.com/metricst/logexport`. When building, check for references to both.
9. **Output files use a run-tag timestamp** (`20060102_150405`) shared across all partitions in one run, so repeated `seed` runs produce separate files rather than overwriting.
