// Package duckdb — conditions.go builds and validates the AND-ed filter
// predicates used by QueryByColumn.
package duckdb

import (
	"fmt"
	"strconv"
	"strings"
)

// Operator identifies how a Condition compares its column against its value.
type Operator string

const (
	OpEq    Operator = "eq"    // =
	OpNe    Operator = "ne"    // !=
	OpLike  Operator = "like"  // ILIKE %value%  — string columns only
	OpRegex Operator = "regex" // regexp_matches — string columns only
	OpGt    Operator = "gt"    // >              — numeric columns only
	OpGte   Operator = "gte"   // >=             — numeric columns only
	OpLt    Operator = "lt"    // <              — numeric columns only
	OpLte   Operator = "lte"   // <=             — numeric columns only
)

// Condition is one AND-ed predicate in a ColumnQuery.
type Condition struct {
	Column   string   `json:"column"`
	Operator Operator `json:"operator"`
	Value    string   `json:"value"`
}

// queryableColumns is the whitelist of column names allowed in searches.
// created_on is handled separately via ColumnQuery.FromDate/ToDate partition
// pruning rather than as a Condition column.
var queryableColumns = map[string]bool{
	"web_log_id": true, "user_id": true, "web_call_id": true, "correlation_id": true,
	"page": true, "browser": true, "response_status": true, "row_data": true,
	"error": true, "stack_trace": true, "transferred_ind": true, "transfer_failed_ind": true,
	"created_by": true, "server_name": true, "sbs_responses": true, "cleansed_ind": true,
	"journey_name": true, "step_number": true, "product": true, "compressed_ind": true,
	"ip_address": true,
}

// numericColumns is the subset of queryableColumns that support > >= < <=.
var numericColumns = map[string]bool{
	"web_log_id": true, "response_status": true, "step_number": true,
}

// boolColumns is the subset of queryableColumns holding true/false flags;
// they only support eq/ne, with the value parsed as a boolean.
var boolColumns = map[string]bool{
	"transferred_ind": true, "transfer_failed_ind": true,
	"cleansed_ind": true, "compressed_ind": true,
}

// QueryableColumns lists the column names accepted by Condition.Column, for
// callers (CLI help text, MCP tool schemas) that want to surface them.
func QueryableColumns() []string {
	return []string{
		"web_log_id", "user_id", "web_call_id", "correlation_id", "page", "browser",
		"response_status", "row_data", "error", "stack_trace",
		"transferred_ind", "transfer_failed_ind", "created_by", "server_name",
		"sbs_responses", "cleansed_ind", "journey_name", "step_number", "product",
		"compressed_ind", "ip_address",
	}
}

// buildCondition validates c and returns its SQL fragment (a single "?"
// placeholder) plus the positional argument to bind alongside it.
func buildCondition(c Condition) (sqlFragment string, arg any, err error) {
	if !queryableColumns[c.Column] {
		return "", nil, fmt.Errorf(
			"column %q is not queryable; allowed columns: %v", c.Column, QueryableColumns())
	}
	col := fmt.Sprintf(`"%s"`, c.Column)
	numeric := numericColumns[c.Column]
	boolean := boolColumns[c.Column]

	switch c.Operator {
	case OpEq, OpNe, "":
		sqlOp := "="
		if c.Operator == OpNe {
			sqlOp = "!="
		}
		switch {
		case numeric:
			n, perr := strconv.ParseInt(c.Value, 10, 64)
			if perr != nil {
				return "", nil, fmt.Errorf("column %q is numeric; %q is not a valid integer", c.Column, c.Value)
			}
			return fmt.Sprintf("%s %s ?", col, sqlOp), n, nil
		case boolean:
			b, perr := parseBool(c.Value)
			if perr != nil {
				return "", nil, fmt.Errorf("column %q is boolean; %q is not true/false", c.Column, c.Value)
			}
			return fmt.Sprintf("%s %s ?", col, sqlOp), b, nil
		default:
			return fmt.Sprintf("%s %s ?", col, sqlOp), c.Value, nil
		}

	case OpLike:
		if numeric || boolean {
			return "", nil, fmt.Errorf("operator %q requires a text column; %q is not", c.Operator, c.Column)
		}
		return fmt.Sprintf("%s ILIKE ?", col), "%" + c.Value + "%", nil

	case OpRegex:
		if numeric || boolean {
			return "", nil, fmt.Errorf("operator %q requires a text column; %q is not", c.Operator, c.Column)
		}
		return fmt.Sprintf("regexp_matches(%s, ?)", col), c.Value, nil

	case OpGt, OpGte, OpLt, OpLte:
		if !numeric {
			return "", nil, fmt.Errorf("operator %q requires a numeric column; %q is not", c.Operator, c.Column)
		}
		n, perr := strconv.ParseInt(c.Value, 10, 64)
		if perr != nil {
			return "", nil, fmt.Errorf("column %q is numeric; %q is not a valid integer", c.Column, c.Value)
		}
		sqlOps := map[Operator]string{OpGt: ">", OpGte: ">=", OpLt: "<", OpLte: "<="}
		return fmt.Sprintf("%s %s ?", col, sqlOps[c.Operator]), n, nil

	default:
		return "", nil, fmt.Errorf("unknown operator %q", c.Operator)
	}
}

func parseBool(v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("invalid bool value %q; expected true or false", v)
	}
}
