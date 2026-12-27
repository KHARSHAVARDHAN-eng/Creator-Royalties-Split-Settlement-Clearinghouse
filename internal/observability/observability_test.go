package observability

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMetricsConcurrentRecordingAndPrometheusOutput(t *testing.T) {
	m := NewMetrics()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.RecordHTTPRequest("POST", "POST /v1/events/ingest", 201, 2*time.Millisecond)
			m.RecordIngest("created", 101)
			m.RecordIngest("replayed", 0)
			m.RecordIngest("conflict", 0)
			m.RecordReversal("created", 50)
			m.RecordPayoutBatchCreated()
			m.RecordPayoutSettled(500)
			m.RecordOutboxPublished()
			m.RecordReconciliationRun("matched", 0, 0)
			m.RecordReconciliationRun("mismatch", 2, -25)
		}()
	}
	wg.Wait()

	snap := m.Snapshot()
	if snap.IngestCreated != 16 || snap.IngestMinorUnitsTotal != 16*101 {
		t.Fatalf("ingest metrics = (%d, %d), want (16, %d)", snap.IngestCreated, snap.IngestMinorUnitsTotal, 16*101)
	}
	if snap.ReversalsCreated != 16 || snap.ReversalsMinorUnitsTotal != 16*50 {
		t.Fatalf("reversal metrics = (%d, %d), want (16, %d)", snap.ReversalsCreated, snap.ReversalsMinorUnitsTotal, 16*50)
	}
	if snap.PayoutBatchesSettled != 16 || snap.PayoutSettledMinorSum != 16*500 {
		t.Fatalf("payout metrics = (%d, %d)", snap.PayoutBatchesSettled, snap.PayoutSettledMinorSum)
	}
	if snap.OutboxPublished != 16 {
		t.Fatalf("outbox published = %d, want 16", snap.OutboxPublished)
	}
	if snap.ReconciliationMatched != 16 || snap.ReconciliationMismatch != 16 || snap.ReconciliationAbsVariance != 16*25 {
		t.Fatalf("reconciliation metrics = (%d, %d, %d)", snap.ReconciliationMatched, snap.ReconciliationMismatch, snap.ReconciliationAbsVariance)
	}

	var buf bytes.Buffer
	m.WritePrometheus(&buf)
	prom := buf.String()
	for _, needle := range []string{
		`clearinghouse_http_requests_total{method="POST",route="POST /v1/events/ingest",status_class="2xx"} 16`,
		`clearinghouse_ingest_total{outcome="created"} 16`,
		`clearinghouse_reversals_total{outcome="created"} 16`,
		`clearinghouse_payout_batches_total{event="settled"} 16`,
		`clearinghouse_outbox_events_total{event="published"} 16`,
		`clearinghouse_reconciliation_runs_total{status="mismatch"} 16`,
		`clearinghouse_reconciliation_abs_variance_minor_total 400`,
	} {
		if !strings.Contains(prom, needle) {
			t.Errorf("prometheus output missing %q\nfull output:\n%s", needle, prom)
		}
	}
}

func TestSanitizeErrorAndJSONLoggerHygiene(t *testing.T) {
	rawErr := errors.New("dial postgres://clearinghouse:supersecret123@db.internal:5432/prod failed; Authorization: Bearer eyJhbGci.secret.token api_key=sk_live_999")
	sanitized := SanitizeError(rawErr)

	for _, leaked := range []string{"supersecret123", "eyJhbGci.secret.token", "sk_live_999"} {
		if strings.Contains(sanitized, leaked) {
			t.Errorf("SanitizeError leaked secret %q in: %s", leaked, sanitized)
		}
	}
	if !strings.Contains(sanitized, "postgres://[REDACTED]@db.internal:5432/prod") {
		t.Errorf("expected redacted DSN in %q", sanitized)
	}

	longStr := strings.Repeat("x", 800)
	if got := SanitizeString(longStr); !strings.HasSuffix(got, "...[truncated]") || len(got) > 540 {
		t.Errorf("expected truncated error string, got len=%d", len(got))
	}

	var logBuf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, "royalties-clearinghouse", "test", &logBuf)
	logger.Info("hygiene_check", slog.String("error", sanitized))

	var parsed map[string]any
	if err := json.Unmarshal(logBuf.Bytes(), &parsed); err != nil {
		t.Fatalf("logger output is not valid JSON: %v\nraw=%s", err, logBuf.String())
	}
	if parsed["service"] != "royalties-clearinghouse" || parsed["env"] != "test" || parsed["msg"] != "hygiene_check" {
		t.Errorf("unexpected JSON log fields: %+v", parsed)
	}
}
