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

	rng := rand.New(rand.NewSource(42))
	now := time.Now().UTC()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("starting transaction: %w", err)
	}
	defer tx.Rollback()

	const insertSQL = `
		INSERT INTO web_logs (
			user_id, web_call_id, correlation_id, page, browser, response_status,
			row_data, error, stack_trace, transferred_ind, transfer_failed_ind,
			created_on, created_by, server_name, sbs_responses, cleansed_ind,
			journey_name, step_number, product, compressed_ind
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)
	`

	stmt, err := tx.PrepareContext(ctx, insertSQL)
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
		rec := GenerateWebLog(rng, int64(i), ts)

		_, err := stmt.ExecContext(ctx,
			rec.UserID, rec.WebCallID, rec.CorrelationID, rec.Page, rec.Browser, rec.ResponseStatus,
			rec.RowData, rec.ErrorMessage, rec.StackTrace, rec.TransferredInd, rec.TransferFailedInd,
			rec.CreatedOn, rec.CreatedBy, rec.ServerName, rec.SbsResponses, rec.CleansedInd,
			rec.JourneyName, rec.StepNumber, rec.Product, rec.CompressedInd,
		)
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
			stmt, err = tx.PrepareContext(ctx, insertSQL)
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
		CREATE TABLE IF NOT EXISTS web_logs (
			web_log_id          BIGSERIAL    PRIMARY KEY,
			user_id             VARCHAR(50),
			web_call_id         VARCHAR(50),
			correlation_id      VARCHAR(50),
			page                VARCHAR(200) NOT NULL,
			browser             VARCHAR(200),
			response_status     INT,
			row_data            TEXT,
			error               TEXT,
			stack_trace         TEXT,
			transferred_ind     BOOLEAN      NOT NULL DEFAULT false,
			transfer_failed_ind BOOLEAN      NOT NULL DEFAULT false,
			created_on          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			created_by          VARCHAR(50),
			server_name         VARCHAR(100),
			sbs_responses       TEXT,
			cleansed_ind        BOOLEAN      NOT NULL DEFAULT false,
			journey_name        VARCHAR(100),
			step_number         INT          NOT NULL DEFAULT 0,
			product             VARCHAR(100),
			compressed_ind      BOOLEAN      NOT NULL DEFAULT false
		);
		CREATE INDEX IF NOT EXISTS idx_web_logs_id ON web_logs (web_log_id);
	`)
	return err
}
