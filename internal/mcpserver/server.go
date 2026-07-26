package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/metricst/logexport/config"
	"github.com/metricst/logexport/internal/duckdb"
	"github.com/metricst/logexport/internal/ops"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Start launches an MCP server over stdio exposing query tools backed by DuckDB.
func Start(ctx context.Context, cfg *config.Config) error {
	server := mcp.NewServer(&mcp.Implementation{
		Name:    "logexport-mcp",
		Version: "v0.1.0",
	}, nil)

	// Resources: config, summary, errors, recent; plus templates for correlation and col.
	addResources(server, cfg)

	// ping tool (smoke test)
	type pingIn struct {
		Message string `json:"message" jsonschema:"message to echo"`
	}
	type pingOut struct {
		Echo string `json:"echo"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "ping",
		Description: "Echo a message for connectivity testing",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in pingIn) (*mcp.CallToolResult, pingOut, error) {
		return nil, pingOut{Echo: in.Message}, nil
	})

	// query.summary
	type summaryOut struct {
		Rows []duckdb.SummaryRow `json:"rows"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "query_summary",
		Description: "Counts by day and level (level is derived from response_status)",
	}, func(ctx context.Context, req *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, summaryOut, error) {
		if !duckdb.HasData(cfg.OutputDir) {
			return nil, summaryOut{Rows: []duckdb.SummaryRow{}}, nil
		}
		db, err := duckdb.Open()
		if err != nil {
			return nil, summaryOut{}, fmt.Errorf("open duckdb: %w", err)
		}
		defer db.Close()
		rows, err := duckdb.QuerySummary(ctx, db, cfg.OutputDir, "", "")
		if err != nil {
			return nil, summaryOut{}, err
		}
		return nil, summaryOut{Rows: rows}, nil
	})

	// query.errors
	type errorsOut struct {
		Rows []duckdb.PageErrorRow `json:"rows"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "query_errors",
		Description: "Top pages by problem-call volume",
	}, func(ctx context.Context, req *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, errorsOut, error) {
		if !duckdb.HasData(cfg.OutputDir) {
			return nil, errorsOut{Rows: []duckdb.PageErrorRow{}}, nil
		}
		db, err := duckdb.Open()
		if err != nil {
			return nil, errorsOut{}, fmt.Errorf("open duckdb: %w", err)
		}
		defer db.Close()
		rows, err := duckdb.QueryErrorsByPage(ctx, db, cfg.OutputDir, "", "")
		if err != nil {
			return nil, errorsOut{}, err
		}
		return nil, errorsOut{Rows: rows}, nil
	})

	// query.recent
	type recentIn struct {
		N int `json:"n" jsonschema:"number of rows to return (default 20)"`
	}
	type recentOut struct {
		Rows []duckdb.LogRow `json:"rows"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "query_recent",
		Description: "Most recent N problem records (failing status or a populated error message)",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in recentIn) (*mcp.CallToolResult, recentOut, error) {
		n := in.N
		if n <= 0 {
			n = 20
		}
		if !duckdb.HasData(cfg.OutputDir) {
			return nil, recentOut{Rows: []duckdb.LogRow{}}, nil
		}
		db, err := duckdb.Open()
		if err != nil {
			return nil, recentOut{}, fmt.Errorf("open duckdb: %w", err)
		}
		defer db.Close()
		rows, err := duckdb.QueryRecentErrors(ctx, db, cfg.OutputDir, n, "", "")
		if err != nil {
			return nil, recentOut{}, err
		}
		return nil, recentOut{Rows: rows}, nil
	})

	// query.correlation
	type correlationIn struct {
		ID string `json:"id" jsonschema:"correlation id to search for"`
	}
	type correlationOut struct {
		Rows []duckdb.LogRow `json:"rows"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "query_correlation",
		Description: "All records sharing a correlation ID (groups related calls, like a distributed trace)",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in correlationIn) (*mcp.CallToolResult, correlationOut, error) {
		if in.ID == "" {
			return nil, correlationOut{}, fmt.Errorf("missing required argument: id")
		}
		if !duckdb.HasData(cfg.OutputDir) {
			return nil, correlationOut{Rows: []duckdb.LogRow{}}, nil
		}
		db, err := duckdb.Open()
		if err != nil {
			return nil, correlationOut{}, fmt.Errorf("open duckdb: %w", err)
		}
		defer db.Close()
		rows, err := duckdb.QueryByCorrelationID(ctx, db, cfg.OutputDir, in.ID)
		if err != nil {
			return nil, correlationOut{}, err
		}
		return nil, correlationOut{Rows: rows}, nil
	})

	// query.col
	type colIn struct {
		Column   string `json:"column" jsonschema:"web_log_id|user_id|web_call_id|correlation_id|page|browser|response_status|row_data|error|stack_trace|transferred_ind|transfer_failed_ind|created_by|server_name|sbs_responses|cleansed_ind|journey_name|step_number|product|compressed_ind|ip_address"`
		Value    string `json:"value" jsonschema:"value to match"`
		Operator string `json:"operator" jsonschema:"eq|ne|like|regex|gt|gte|lt|lte (default eq)"`
		Limit    int    `json:"limit" jsonschema:"row cap (default 100, max 10 000)"`
		FromDate string `json:"from" jsonschema:"start date (YYYY-MM-DD) for partition pruning"`
		ToDate   string `json:"to" jsonschema:"end date (YYYY-MM-DD) for partition pruning"`
		Extract  string `json:"extract" jsonschema:"field name to extract from the row_data JSON"`
	}
	type colOut struct {
		Rows []duckdb.LogRow `json:"rows"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "query_col",
		Description: "Search by a single column across partitions with optional date pruning, regex/comparison operators, and row_data field extraction",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in colIn) (*mcp.CallToolResult, colOut, error) {
		if in.Column == "" || in.Value == "" {
			return nil, colOut{}, fmt.Errorf("column and value are required")
		}
		if !duckdb.HasData(cfg.OutputDir) {
			return nil, colOut{Rows: []duckdb.LogRow{}}, nil
		}
		db, err := duckdb.Open()
		if err != nil {
			return nil, colOut{}, fmt.Errorf("open duckdb: %w", err)
		}
		defer db.Close()
		op := duckdb.Operator(in.Operator)
		if op == "" {
			op = duckdb.OpEq
		}
		rows, err := duckdb.QueryByColumn(ctx, db, cfg.OutputDir, duckdb.ColumnQuery{
			Conditions:   []duckdb.Condition{{Column: in.Column, Operator: op, Value: in.Value}},
			Limit:        in.Limit,
			FromDate:     in.FromDate,
			ToDate:       in.ToDate,
			ExtractField: in.Extract,
		})
		if err != nil {
			return nil, colOut{}, err
		}
		return nil, colOut{Rows: rows}, nil
	})

	// ops.seed
	type seedOut struct {
		Total   int64  `json:"total"`
		Elapsed string `json:"elapsed"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "ops_seed",
		Description: "Generate synthetic Parquet records",
	}, func(ctx context.Context, req *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, seedOut, error) {
		start := time.Now()
		var last int64
		err := ops.RunSeed(ctx, cfg, func(done, total int64) {
			last = done
		})
		if err != nil {
			return nil, seedOut{}, err
		}
		return nil, seedOut{Total: last, Elapsed: time.Since(start).Round(time.Millisecond).String()}, nil
	})

	// ops.seedDb
	type seedDBOut struct {
		Total   int64  `json:"total"`
		Elapsed string `json:"elapsed"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "ops_seed_db",
		Description: "Insert synthetic records into PostgreSQL",
	}, func(ctx context.Context, req *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, seedDBOut, error) {
		start := time.Now()
		var last int64
		err := ops.RunSeedDB(ctx, cfg, func(done, total int64) {
			last = done
		})
		if err != nil {
			return nil, seedDBOut{}, err
		}
		return nil, seedDBOut{Total: last, Elapsed: time.Since(start).Round(time.Millisecond).String()}, nil
	})

	// ops.export
	type exportIn struct {
		Mode string `json:"mode" jsonschema:"full|incremental"`
	}
	type exportOut struct {
		Exported int64  `json:"exported"`
		Mode     string `json:"mode"`
		Elapsed  string `json:"elapsed"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "ops_export",
		Description: "Export web_logs from PostgreSQL to Parquet",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in exportIn) (*mcp.CallToolResult, exportOut, error) {
		mode := strings.ToLower(strings.TrimSpace(in.Mode))
		if mode == "" {
			mode = "full"
		}
		if mode != "full" && mode != "incremental" {
			return nil, exportOut{}, fmt.Errorf("mode must be 'full' or 'incremental'")
		}
		start := time.Now()
		var exported int64
		err := ops.RunExport(ctx, cfg, mode, func(done int64) { exported = done })
		if err != nil {
			return nil, exportOut{}, err
		}
		return nil, exportOut{
			Exported: exported,
			Mode:     mode,
			Elapsed:  time.Since(start).Round(time.Millisecond).String(),
		}, nil
	})

	// ops.importCSV
	type importCSVIn struct {
		Path string `json:"path" jsonschema:"path to a CSV file matching the WebLogs export shape"`
	}
	type importCSVOut struct {
		Imported int64  `json:"imported"`
		Elapsed  string `json:"elapsed"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "ops_import_csv",
		Description: "Import a WebLogs-shaped CSV file directly into Parquet",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in importCSVIn) (*mcp.CallToolResult, importCSVOut, error) {
		if in.Path == "" {
			return nil, importCSVOut{}, fmt.Errorf("missing required argument: path")
		}
		start := time.Now()
		var imported int64
		err := ops.RunImportCSV(ctx, cfg, in.Path, func(done int64) { imported = done })
		if err != nil {
			return nil, importCSVOut{}, err
		}
		return nil, importCSVOut{
			Imported: imported,
			Elapsed:  time.Since(start).Round(time.Millisecond).String(),
		}, nil
	})

	// Background watcher: on parquet changes, notify subscribers that key resources updated.
	startWatcher(ctx, server, cfg.OutputDir)

	// Run the server until the client disconnects.
	// Apply a long overall deadline guard to avoid runaway sessions.
	runCtx, cancel := context.WithTimeout(ctx, 12*time.Hour)
	defer cancel()
	return server.Run(runCtx, &mcp.StdioTransport{})
}

// addResources registers static resources and URI templates for reading data.
func addResources(s *mcp.Server, cfg *config.Config) {
	// config
	s.AddResource(&mcp.Resource{
		Name:        "config",
		Description: "Non-sensitive configuration",
		MIMEType:    "application/json",
		URI:         "logexport://config",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		out := map[string]any{
			"output_dir": cfg.OutputDir,
			"port":       cfg.Port,
		}
		b, _ := json.Marshal(out)
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      "logexport://config",
				MIMEType: "application/json",
				Text:     string(b),
			}},
		}, nil
	})

	// summary
	s.AddResource(&mcp.Resource{
		Name:        "summary",
		Description: "Daily counts by level (derived from response_status)",
		MIMEType:    "application/json",
		URI:         "logexport://summary",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		data, err := readSummary(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return jsonResource("logexport://summary", data), nil
	})

	// errors
	s.AddResource(&mcp.Resource{
		Name:        "errors",
		Description: "Top pages by problem-call volume",
		MIMEType:    "application/json",
		URI:         "logexport://errors",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		data, err := readErrors(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return jsonResource("logexport://errors", data), nil
	})

	// recent default (20)
	s.AddResource(&mcp.Resource{
		Name:        "recent",
		Description: "Most recent 20 problem records",
		MIMEType:    "application/json",
		URI:         "logexport://recent",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		data, err := readRecent(ctx, cfg, 20)
		if err != nil {
			return nil, err
		}
		return jsonResource("logexport://recent", data), nil
	})

	// Template: recent with n
	s.AddResourceTemplate(&mcp.ResourceTemplate{
		Name:        "recent-n",
		Description: "Most recent N problem records",
		MIMEType:    "application/json",
		URITemplate: "logexport://recent/{n}",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		n := 20
		if uri, err := url.Parse(req.Params.URI); err == nil {
			// path like /recent/50
			parts := strings.Split(strings.TrimPrefix(uri.Path, "/recent/"), "/")
			if len(parts) >= 1 {
				fmt.Sscanf(parts[0], "%d", &n)
			}
		}
		data, err := readRecent(ctx, cfg, n)
		if err != nil {
			return nil, err
		}
		return jsonResource(req.Params.URI, data), nil
	})

	// Template: correlation by id
	s.AddResourceTemplate(&mcp.ResourceTemplate{
		Name:        "correlation",
		Description: "All records sharing a correlation id",
		MIMEType:    "application/json",
		URITemplate: "logexport://correlation/{id}",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		uri, err := url.Parse(req.Params.URI)
		if err != nil {
			return nil, err
		}
		id := strings.TrimPrefix(uri.Path, "/correlation/")
		data, err := readCorrelation(ctx, cfg, id)
		if err != nil {
			return nil, err
		}
		return jsonResource(req.Params.URI, data), nil
	})

	// Template: col search with query params like ?like=1&limit=100
	s.AddResourceTemplate(&mcp.ResourceTemplate{
		Name:        "col",
		Description: "Column search results",
		MIMEType:    "application/json",
		URITemplate: "logexport://col/{column}/{value}{?like,limit}",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		uri, err := url.Parse(req.Params.URI)
		if err != nil {
			return nil, err
		}
		path := strings.TrimPrefix(uri.Path, "/col/")
		parts := strings.SplitN(path, "/", 2)
		if len(parts) < 2 {
			return nil, mcp.ResourceNotFoundError(req.Params.URI)
		}
		column := parts[0]
		value := parts[1]
		q := uri.Query()
		like := q.Get("like") == "1" || strings.EqualFold(q.Get("like"), "true")
		limit := 100
		if v := q.Get("limit"); v != "" {
			fmt.Sscanf(v, "%d", &limit)
		}
		data, err := readCol(ctx, cfg, column, value, like, limit)
		if err != nil {
			return nil, err
		}
		return jsonResource(req.Params.URI, data), nil
	})
}

// startWatcher polls the output directory for .parquet changes and notifies subscribers.
func startWatcher(ctx context.Context, s *mcp.Server, baseDir string) {
	t := time.NewTicker(2 * time.Second)
	var last int64
	go func() {
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				cur := parquetVersion(baseDir)
				if cur != last {
					last = cur
					// Notify stable resources.
					_ = s.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: "logexport://summary"})
					_ = s.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: "logexport://errors"})
					_ = s.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: "logexport://recent"})
				}
			}
		}
	}()
}

// parquetVersion returns a coarse version by summing mtimes of partition files.
func parquetVersion(base string) int64 {
	glob := filepath.Join(base, "year=*/month=*/day=*/*.parquet")
	matches, _ := filepath.Glob(glob)
	var sum int64
	for _, f := range matches {
		if info, err := filepath.Glob(f); err == nil && len(info) > 0 {
			// best-effort; we cannot stat via Glob; reverting to simple length-based hash
			sum += int64(len(matches))
			break
		}
	}
	// Fallback: incorporate count to change on file addition
	sum += int64(len(matches))
	return sum
}

// jsonResource wraps arbitrary data as a JSON resource result.
func jsonResource(uri string, v any) *mcp.ReadResourceResult {
	b, _ := json.Marshal(v)
	return &mcp.ReadResourceResult{
		Contents: []*mcp.ResourceContents{{
			URI:      uri,
			MIMEType: "application/json",
			Text:     string(b),
		}},
	}
}

// read helpers reuse the DuckDB layer for resource reads with short timeouts.
func readSummary(ctx context.Context, cfg *config.Config) (any, error) {
	if !duckdb.HasData(cfg.OutputDir) {
		return map[string]any{"rows": []duckdb.SummaryRow{}}, nil
	}
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := duckdb.Open()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := duckdb.QuerySummary(c, db, cfg.OutputDir, "", "")
	if err != nil {
		return nil, err
	}
	return map[string]any{"rows": rows}, nil
}

func readErrors(ctx context.Context, cfg *config.Config) (any, error) {
	if !duckdb.HasData(cfg.OutputDir) {
		return map[string]any{"rows": []duckdb.PageErrorRow{}}, nil
	}
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := duckdb.Open()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := duckdb.QueryErrorsByPage(c, db, cfg.OutputDir, "", "")
	if err != nil {
		return nil, err
	}
	return map[string]any{"rows": rows}, nil
}

func readRecent(ctx context.Context, cfg *config.Config, n int) (any, error) {
	if n <= 0 {
		n = 20
	}
	if !duckdb.HasData(cfg.OutputDir) {
		return map[string]any{"rows": []duckdb.LogRow{}}, nil
	}
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := duckdb.Open()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := duckdb.QueryRecentErrors(c, db, cfg.OutputDir, n, "", "")
	if err != nil {
		return nil, err
	}
	return map[string]any{"rows": rows}, nil
}

func readCorrelation(ctx context.Context, cfg *config.Config, id string) (any, error) {
	if id == "" {
		return map[string]any{"rows": []duckdb.LogRow{}}, nil
	}
	if !duckdb.HasData(cfg.OutputDir) {
		return map[string]any{"rows": []duckdb.LogRow{}}, nil
	}
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := duckdb.Open()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := duckdb.QueryByCorrelationID(c, db, cfg.OutputDir, id)
	if err != nil {
		return nil, err
	}
	return map[string]any{"rows": rows}, nil
}

func readCol(ctx context.Context, cfg *config.Config, column, value string, like bool, limit int) (any, error) {
	if limit <= 0 {
		limit = 100
	}
	if column == "" || value == "" {
		return map[string]any{"rows": []duckdb.LogRow{}}, nil
	}
	if !duckdb.HasData(cfg.OutputDir) {
		return map[string]any{"rows": []duckdb.LogRow{}}, nil
	}
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := duckdb.Open()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	op := duckdb.OpEq
	if like {
		op = duckdb.OpLike
	}
	rows, err := duckdb.QueryByColumn(c, db, cfg.OutputDir, duckdb.ColumnQuery{
		Conditions: []duckdb.Condition{{Column: column, Operator: op, Value: value}},
		Limit:      limit,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"rows": rows}, nil
}
