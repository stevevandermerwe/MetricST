package duckdb

import "testing"

func TestBuildCondition(t *testing.T) {
	tests := []struct {
		name    string
		cond    Condition
		wantSQL string
		wantArg any
		wantErr bool
	}{
		{"eq string", Condition{Column: "page", Operator: OpEq, Value: "User.Login"}, `"page" = ?`, "User.Login", false},
		{"empty operator defaults to eq", Condition{Column: "page", Value: "User.Login"}, `"page" = ?`, "User.Login", false},
		{"ne string", Condition{Column: "server_name", Operator: OpNe, Value: "X"}, `"server_name" != ?`, "X", false},
		{"like string", Condition{Column: "error", Operator: OpLike, Value: "timeout"}, `"error" ILIKE ?`, "%timeout%", false},
		{"regex string", Condition{Column: "row_data", Operator: OpRegex, Value: "^\\*$"}, `regexp_matches("row_data", ?)`, "^\\*$", false},
		{"eq numeric", Condition{Column: "response_status", Operator: OpEq, Value: "500"}, `"response_status" = ?`, int64(500), false},
		{"gt numeric", Condition{Column: "response_status", Operator: OpGt, Value: "400"}, `"response_status" > ?`, int64(400), false},
		{"gte numeric", Condition{Column: "step_number", Operator: OpGte, Value: "1"}, `"step_number" >= ?`, int64(1), false},
		{"lt numeric", Condition{Column: "web_log_id", Operator: OpLt, Value: "100"}, `"web_log_id" < ?`, int64(100), false},
		{"lte numeric", Condition{Column: "web_log_id", Operator: OpLte, Value: "100"}, `"web_log_id" <= ?`, int64(100), false},
		{"eq bool true", Condition{Column: "transferred_ind", Operator: OpEq, Value: "true"}, `"transferred_ind" = ?`, true, false},
		{"eq bool false", Condition{Column: "compressed_ind", Operator: OpEq, Value: "false"}, `"compressed_ind" = ?`, false, false},

		{"unknown column", Condition{Column: "nope", Operator: OpEq, Value: "x"}, "", nil, true},
		{"like on numeric column", Condition{Column: "response_status", Operator: OpLike, Value: "500"}, "", nil, true},
		{"regex on bool column", Condition{Column: "transferred_ind", Operator: OpRegex, Value: "true"}, "", nil, true},
		{"gt on string column", Condition{Column: "page", Operator: OpGt, Value: "x"}, "", nil, true},
		{"gt on bool column", Condition{Column: "transferred_ind", Operator: OpGt, Value: "true"}, "", nil, true},
		{"non-numeric value for numeric column", Condition{Column: "response_status", Operator: OpEq, Value: "not-a-number"}, "", nil, true},
		{"non-bool value for bool column", Condition{Column: "transferred_ind", Operator: OpEq, Value: "maybe"}, "", nil, true},
		{"unknown operator", Condition{Column: "page", Operator: "bogus", Value: "x"}, "", nil, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotSQL, gotArg, err := buildCondition(tt.cond)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got sql=%q arg=%v", gotSQL, gotArg)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if gotSQL != tt.wantSQL {
				t.Errorf("sql: got %q, want %q", gotSQL, tt.wantSQL)
			}
			if gotArg != tt.wantArg {
				t.Errorf("arg: got %v (%T), want %v (%T)", gotArg, gotArg, tt.wantArg, tt.wantArg)
			}
		})
	}
}
