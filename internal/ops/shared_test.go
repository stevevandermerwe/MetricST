package ops

import (
	"encoding/json"
	"math/rand"
	"strings"
	"testing"
	"time"
)

// TestGenerateWebLogInvariants checks structural invariants that must hold
// no matter which random branch GenerateWebLog takes.
func TestGenerateWebLogInvariants(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		rec := GenerateWebLog(rng, 42, ts)

		if rec.WebLogID != 42 {
			t.Fatalf("seed %d: WebLogID = %d, want 42", seed, rec.WebLogID)
		}
		if !rec.CreatedOn.Equal(ts) {
			t.Fatalf("seed %d: CreatedOn = %v, want %v", seed, rec.CreatedOn, ts)
		}
		if rec.Page == "" {
			t.Fatalf("seed %d: Page should never be empty", seed)
		}
		if rec.ServerName == "" {
			t.Fatalf("seed %d: ServerName should never be empty", seed)
		}

		// If IPAddress was promoted, it must actually appear in RowData's JSON.
		if rec.IPAddress != "" {
			var parsed struct {
				IpAddress string `json:"IpAddress"`
			}
			if err := json.Unmarshal([]byte(rec.RowData), &parsed); err != nil {
				t.Fatalf("seed %d: IPAddress=%q set but RowData isn't valid JSON: %q", seed, rec.IPAddress, rec.RowData)
			}
			if parsed.IpAddress != rec.IPAddress {
				t.Fatalf("seed %d: IPAddress=%q doesn't match RowData's IpAddress=%q", seed, rec.IPAddress, parsed.IpAddress)
			}
		}

		// A stack trace should never appear without an error message.
		if rec.StackTrace != "" && rec.ErrorMessage == "" {
			t.Fatalf("seed %d: StackTrace set without ErrorMessage", seed)
		}

		// Compressed rows must use the COMPRESSED: sentinel, not JSON.
		if rec.CompressedInd && !strings.HasPrefix(rec.RowData, "COMPRESSED:") {
			t.Fatalf("seed %d: CompressedInd=true but RowData=%q doesn't have the COMPRESSED: prefix", seed, rec.RowData)
		}
	}
}

// TestPickResponseStatusDistribution sanity-checks the broadened status mix:
// mostly successful, but a meaningful error and blank tail.
func TestPickResponseStatusDistribution(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	var errorCount, successCount, blankCount int
	const n = 5000
	for i := 0; i < n; i++ {
		status := pickResponseStatus(rng)
		switch {
		case status == nil:
			blankCount++
		case *status >= 500:
			errorCount++
		case *status < 300:
			successCount++
		}
	}
	if successCount < n/2 {
		t.Errorf("expected a majority of successful statuses, got %d/%d", successCount, n)
	}
	if errorCount == 0 {
		t.Errorf("expected at least some 5xx statuses in %d draws, got 0", n)
	}
	if blankCount == 0 {
		t.Errorf("expected at least some blank statuses in %d draws, got 0", n)
	}
}
