package ops

import "testing"

func TestExtractRowDataFields(t *testing.T) {
	tests := []struct {
		name    string
		rowData string
		wantIP  string
	}{
		{
			name:    "well-formed JSON with IpAddress",
			rowData: `{"UserID":"100014744","IpAddress":"203.0.113.5","SbsRequest":"","RequestObj":"{}"}`,
			wantIP:  "203.0.113.5",
		},
		{
			name:    "wildcard sentinel",
			rowData: "*",
			wantIP:  "",
		},
		{
			name:    "compressed sentinel",
			rowData: "COMPRESSED:AAAA",
			wantIP:  "",
		},
		{
			name:    "empty",
			rowData: "",
			wantIP:  "",
		},
		{
			name:    "JSON without IpAddress key",
			rowData: `{"UserID":"1"}`,
			wantIP:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ExtractRowDataFields(tt.rowData)
			if got != tt.wantIP {
				t.Errorf("got %q, want %q", got, tt.wantIP)
			}
		})
	}
}
