# AGENTS.md - Agentic Coding Guidelines

This file provides guidance for AI agents working in this repository.

## Project Overview

`logexport` is a Go CLI tool that ingests web-log records — via synthetic generation, direct CSV import, or PostgreSQL export — into Parquet files and queries them using DuckDB. It uses Hive-style partitioning for efficient date-based queries. The schema mirrors a real WebLogs export (see `fake_data/fake.csv`); there is no stored severity/level column — the dashboard derives one from `response_status` at query time.

## Build Commands

```bash
# Build for current platform (requires CGO due to go-duckdb)
make native                    # Build for current machine
go run .                      # Run directly without building

# Build for specific platforms
make darwin-amd64             # macOS Intel
make darwin-arm64             # macOS Apple Silicon
make linux-amd64              # Linux x86-64 (requires musl-cross)
make linux-arm64              # Linux ARM64 (requires musl-cross)
make windows-amd64            # Windows x86-64 (requires mingw-w64)

# Build for all platforms
make all

# Clean build artifacts
make clean
```

## Testing Commands

```bash
# Run all tests
go test ./...

# Run tests with verbose output
go test -v ./...

# Run a single test
go test -v -run TestName ./...

# Run tests with coverage
go test -cover ./...
```

**Note**: There are currently no test files in this repository. When adding tests, place them in `*_test.go` files alongside the code they test.

## Linting & Code Quality

```bash
# Run go vet
go vet ./...

# Format code (required before committing)
gofmt -w .

# Check for common issues
go build ./...
go install ./...
```

## Code Style Guidelines

### Formatting
- Use `gofmt` or an IDE with Go formatting support
- Run `gofmt -w .` before committing
- Use Go 1.24.9 (see `go.mod`)

### Imports
- Group imports: stdlib first, then external packages
- Use blank line between groups:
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

### Naming Conventions
- **Packages**: lowercase, short, descriptive (e.g., `config`, `models`, `parquet`)
- **Exported types/functions**: PascalCase (e.g., `Config`, `Load()`, `Open()`)
- **Unexported**: camelCase (e.g., `getEnv()`, `partitionKey`)
- **Constants**: PascalCase for exported, camelCase for unexported
- **Acronyms**: Keep original casing (e.g., `URL`, not `Url`)

### Error Handling
- Always handle errors explicitly; never ignore with `_`
- Use `fmt.Errorf` with `%w` for wrapped errors:
  ```go
  if err != nil {
      return fmt.Errorf("opening }
  ```
- postgres: %w", err)
  Return errors the stack up; log at top entry-level points
- Use `defer` for cleanup (e.g., `defer db.Close()`)
- Check errors from `defer` calls (capturefirstErr` pattern `)

### Context Usage
- Pass `context.Context` as the first parameter to functions that perform I/O
- Use `context.Background()` for top-level CLI commands
- Check for context cancellation in long-running operations

### Type Definitions
- Place types in appropriate packages:
  - `models/` for data structures (e.g., `LogRecord`)
  - Package-specific types stay in their package
- Use struct tags for serialization (e.g., `json:"field"`, `parquet:"field"`)

### Database Operations
- Use `database/sql` with pgx driver for PostgreSQL
- Use parameterized queries to prevent SQL injection
- Close resources with `defer`: `defer rows.Close()`, `defer db.Close()`
- Use `QueryContext` and `ExecContext` for cancelable operations

### Parquet/ DuckDB
- Follow Hive partitioning: `year=YYYY/month=MM/day=DD/*.parquet`
- Use `hive_partitioning := true` when querying with DuckDB
- Validate column names against whitelists before SQL interpolation

### CLI Commands
- Follow the existing pattern in `main.go` using `os.Args`
- Provide clear usage messages via `printUsage()`
- Use flags consistently (e.g., `--full`, `--incremental`)

### Documentation
- Add package-level doc comments (e.g., `// Package parquet writes...`)
- Document exported functions with what they do, not how:
  ```go
  // Open returns an in-memory DuckDB connection.
  func Open() (*sql.DB, error)
  ```
- Include DDL examples in model comments when relevant

## Project Structure

```
/                   # main.go, go.mod, Makefile
config/             # Configuration loading
models/             # Data structures
internal/
  duckdb/           # DuckDB query wrappers
  parquet/          # Parquet file writer
  postgres/         # PostgreSQL reader
```

## Environment Variables

| Variable     | Description                          | Default                                    |
|--------------|--------------------------------------|--------------------------------------------|
| POSTGRES_DSN | PostgreSQL connection string         | postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable |
| OUTPUT_DIR   | Parquet output root                 | data                                       |
| BATCH_SIZE   | Rows per DB fetch                   | 10000                                      |
| STATE_FILE   | Incremental export checkpoint path  | state/export_state.json                    |

## Quick Start for Development

```bash
# Generate test data (no database needed)
go run . seed

# Query the generated data
go run . query summary
go run . query errors
go run . query trace <trace-id>

# Run with PostgreSQL
go run . export --full
go run . export --incremental
```
