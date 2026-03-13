package ops

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/metricst/logexport/config"
)

const SeedDBTotal = 100_000

func RunSeedDB(ctx context.Context, cfg *config.Config, onProgress func(done, total int64)) error {
	db, err := sql.Open("pgx", cfg.PostgresDSN)
	if err != nil {
		return fmt.Errorf("opening postgres: %w", err)
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("connecting to postgres: %w", err)
	}

	if err := createTable(ctx, db); err != nil {
		return fmt.Errorf("creating table: %w", err)
	}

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

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("starting transaction: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx,
		"INSERT INTO app_logs (level, service, message, trace_id, created_at, payload) VALUES ($1, $2, $3, $4, $5, $6)",
	)
	if err != nil {
		return fmt.Errorf("preparing statement: %w", err)
	}
	defer stmt.Close()

	batchSize := 1000
	for i := 1; i <= SeedDBTotal; i++ {
		if i%100 == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}

		offset := time.Duration(rng.Intn(30*24)) * time.Hour
		ts := now.Add(-offset)
		svc := services[rng.Intn(len(services))]
		lvl := levels[rng.Intn(len(levels))]

		_, err := stmt.ExecContext(ctx, lvl, svc, messages[rng.Intn(len(messages))], fmt.Sprintf("trace-%08x", rng.Uint32()), ts, sharedXMLPayload(rng, i, svc, lvl, ts))
		if err != nil {
			return fmt.Errorf("inserting row %d: %w", i, err)
		}

		if i%batchSize == 0 {
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("committing batch: %w", err)
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				return fmt.Errorf("starting new transaction: %w", err)
			}
			stmt, err = tx.PrepareContext(ctx,
				"INSERT INTO app_logs (level, service, message, trace_id, created_at, payload) VALUES ($1, $2, $3, $4, $5, $6)",
			)
			if err != nil {
				return fmt.Errorf("preparing statement: %w", err)
			}
			defer stmt.Close()

			if onProgress != nil && i%10_000 == 0 {
				onProgress(int64(i), SeedDBTotal)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing final batch: %w", err)
	}

	if onProgress != nil {
		onProgress(SeedDBTotal, SeedDBTotal)
	}
	return nil
}

func createTable(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS app_logs (
			id         BIGSERIAL    PRIMARY KEY,
			level      VARCHAR(10)  NOT NULL,
			service    VARCHAR(100) NOT NULL,
			message    TEXT         NOT NULL,
			trace_id   VARCHAR(50),
			created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			payload    TEXT
		);
		CREATE INDEX IF NOT EXISTS idx_app_logs_id ON app_logs (id);
	`)
	return err
}
