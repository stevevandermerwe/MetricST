package config

import (
	"os"
	"strconv"
)

// Config holds all runtime configuration for the exporter.
type Config struct {
	// PostgresDSN is the libpq-style DSN for connecting to PostgreSQL.
	// Example: postgres://user:pass@localhost:5432/mydb?sslmode=disable
	PostgresDSN string

	// OutputDir is the root directory where partitioned Parquet files are written.
	// Layout: <OutputDir>/year=YYYY/month=MM/day=DD/<file>.parquet
	OutputDir string

	// BatchSize controls how many rows are read from PostgreSQL per query.
	BatchSize int

	// StateFile is the path to the JSON file used to persist the incremental export checkpoint.
	StateFile string

	// Port is the TCP port the HTTP dashboard listens on.
	Port int
}

// Load reads config from environment variables, falling back to sensible defaults.
func Load() *Config {
	return &Config{
		PostgresDSN: getEnv("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"),
		OutputDir:   getEnv("OUTPUT_DIR", "data"),
		BatchSize:   getEnvInt("BATCH_SIZE", 10_000),
		StateFile:   getEnv("STATE_FILE", "state/export_state.json"),
		Port:        getEnvInt("PORT", 8080),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}
