package observability

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// HTTPRouteMetrics captures request count and duration statistics for one HTTP route/status class.
type HTTPRouteMetrics struct {
	Method      string  `json:"method"`
	Route       string  `json:"route"`
	StatusClass string  `json:"status_class"`
	Count       int64   `json:"count"`
	TotalMS     float64 `json:"total_ms"`
	MaxMS       float64 `json:"max_ms"`
}

// MetricsSnapshot is the JSON-serializable view of all clearinghouse operational counters.
type MetricsSnapshot struct {
	HTTPRequests []HTTPRouteMetrics `json:"http_requests"`

	IngestCreated          int64 `json:"ingest_created"`
	IngestReplayed         int64 `json:"ingest_replayed"`
	IngestConflict         int64 `json:"ingest_conflict"`
	IngestError            int64 `json:"ingest_error"`
	IngestMinorUnitsTotal  int64 `json:"ingest_minor_units_total"`

	ReversalsCreated         int64 `json:"reversals_created"`
	ReversalsReplayed        int64 `json:"reversals_replayed"`
	ReversalsConflict        int64 `json:"reversals_conflict"`
	ReversalsError           int64 `json:"reversals_error"`
	ReversalsMinorUnitsTotal int64 `json:"reversals_minor_units_total"`

	PayoutBatchesCreated  int64 `json:"payout_batches_created"`
	PayoutBatchesSettled  int64 `json:"payout_batches_settled"`
	PayoutBatchesRetried  int64 `json:"payout_batches_retried"`
	PayoutBatchesFailed   int64 `json:"payout_batches_failed"`
	PayoutLeaseLost       int64 `json:"payout_lease_lost"`
	PayoutSettledMinorSum int64 `json:"payout_settled_minor_total"`

	OutboxPublished    int64 `json:"outbox_published"`
	OutboxRetried      int64 `json:"outbox_retried"`
	OutboxDeadLettered int64 `json:"outbox_dead_lettered"`
	OutboxLeaseLost    int64 `json:"outbox_lease_lost"`

	ReconciliationMatched       int64 `json:"reconciliation_matched"`
	ReconciliationMismatch      int64 `json:"reconciliation_mismatch"`
	ReconciliationFailed        int64 `json:"reconciliation_failed"`
	ReconciliationDiscrepancies int64 `json:"reconciliation_discrepancies_total"`
	ReconciliationAbsVariance   int64 `json:"reconciliation_abs_variance_minor_total"`
}

type routeKey struct {
	method      string
	route       string
	statusClass string
}

type routeAccumulator struct {
	count   int64
	totalNS int64
	maxNS   int64
}

// Metrics is a thread-safe, zero-dependency operational metrics registry exporting both
// Prometheus text format and JSON snapshots.
type Metrics struct {
	mu     sync.Mutex
	routes map[routeKey]*routeAccumulator

	ingestCreated  atomic.Int64
	ingestReplayed atomic.Int64
	ingestConflict atomic.Int64
	ingestError    atomic.Int64
	ingestMinorSum atomic.Int64

	revCreated  atomic.Int64
	revReplayed atomic.Int64
	revConflict atomic.Int64
	revError    atomic.Int64
	revMinorSum atomic.Int64

	payoutCreated   atomic.Int64
	payoutSettled   atomic.Int64
	payoutRetried   atomic.Int64
	payoutFailed    atomic.Int64
	payoutLeaseLost atomic.Int64
	payoutMinorSum  atomic.Int64

	outboxPublished    atomic.Int64
	outboxRetried      atomic.Int64
	outboxDeadLettered atomic.Int64
	outboxLeaseLost    atomic.Int64

	reconMatched       atomic.Int64
	reconMismatch      atomic.Int64
	reconFailed        atomic.Int64
	reconDiscrepancies atomic.Int64
	reconAbsVariance   atomic.Int64
}

// NewMetrics constructs an empty Metrics registry.
func NewMetrics() *Metrics {
	return &Metrics{
		routes: make(map[routeKey]*routeAccumulator),
	}
}

// RecordHTTPRequest records request count and duration for an HTTP route and status class.
func (m *Metrics) RecordHTTPRequest(method, route string, status int, dur time.Duration) {
	if m == nil {
		return
	}
	if route == "" {
		route = "unknown"
	}
	key := routeKey{
		method:      method,
		route:       route,
		statusClass: fmt.Sprintf("%dxx", status/100),
	}
	ns := dur.Nanoseconds()

	m.mu.Lock()
	acc, ok := m.routes[key]
	if !ok {
		acc = &routeAccumulator{}
		m.routes[key] = acc
	}
	acc.count++
	acc.totalNS += ns
	if ns > acc.maxNS {
		acc.maxNS = ns
	}
	m.mu.Unlock()
}

// RecordIngest records the outcome and gross minor units of an event ingestion attempt.
func (m *Metrics) RecordIngest(outcome string, amountMinor int64) {
	if m == nil {
		return
	}
	switch outcome {
	case "created":
		m.ingestCreated.Add(1)
		if amountMinor > 0 {
			m.ingestMinorSum.Add(amountMinor)
		}
	case "replayed":
		m.ingestReplayed.Add(1)
	case "conflict":
		m.ingestConflict.Add(1)
	default:
		m.ingestError.Add(1)
	}
}

// RecordReversal records the outcome and minor units of a contra-entry reversal attempt.
func (m *Metrics) RecordReversal(outcome string, amountMinor int64) {
	if m == nil {
		return
	}
	switch outcome {
	case "created":
		m.revCreated.Add(1)
		if amountMinor > 0 {
			m.revMinorSum.Add(amountMinor)
		}
	case "replayed":
		m.revReplayed.Add(1)
	case "conflict":
		m.revConflict.Add(1)
	default:
		m.revError.Add(1)
	}
}

// RecordPayoutBatchCreated increments created payout batch counter.
func (m *Metrics) RecordPayoutBatchCreated() {
	if m != nil {
		m.payoutCreated.Add(1)
	}
}

// RecordPayoutSettled records a settled payout batch and its total settled minor units.
func (m *Metrics) RecordPayoutSettled(amountMinor int64) {
	if m == nil {
		return
	}
	m.payoutSettled.Add(1)
	if amountMinor > 0 {
		m.payoutMinorSum.Add(amountMinor)
	}
}

// RecordPayoutRetried increments payout retry counter.
func (m *Metrics) RecordPayoutRetried() {
	if m != nil {
		m.payoutRetried.Add(1)
	}
}

// RecordPayoutFailed increments permanent payout failure counter.
func (m *Metrics) RecordPayoutFailed() {
	if m != nil {
		m.payoutFailed.Add(1)
	}
}

// RecordPayoutLeaseLost increments payout lease-lost fencing counter.
func (m *Metrics) RecordPayoutLeaseLost() {
	if m != nil {
		m.payoutLeaseLost.Add(1)
	}
}

// RecordOutboxPublished increments published outbox event counter.
func (m *Metrics) RecordOutboxPublished() {
	if m != nil {
		m.outboxPublished.Add(1)
	}
}

// RecordOutboxRetried increments retried outbox event counter.
func (m *Metrics) RecordOutboxRetried() {
	if m != nil {
		m.outboxRetried.Add(1)
	}
}

// RecordOutboxDeadLettered increments dead-lettered outbox event counter.
func (m *Metrics) RecordOutboxDeadLettered() {
	if m != nil {
		m.outboxDeadLettered.Add(1)
	}
}

// RecordOutboxLeaseLost increments outbox lease-lost fencing counter.
func (m *Metrics) RecordOutboxLeaseLost() {
	if m != nil {
		m.outboxLeaseLost.Add(1)
	}
}

// RecordReconciliationRun records the outcome, mismatch count, and absolute variance of a run.
func (m *Metrics) RecordReconciliationRun(status string, mismatchCount int, varianceMinor int64) {
	if m == nil {
		return
	}
	switch status {
	case "matched":
		m.reconMatched.Add(1)
	case "mismatch":
		m.reconMismatch.Add(1)
	default:
		m.reconFailed.Add(1)
	}
	if mismatchCount > 0 {
		m.reconDiscrepancies.Add(int64(mismatchCount))
	}
	if varianceMinor < 0 {
		varianceMinor = -varianceMinor
	}
	if varianceMinor > 0 {
		m.reconAbsVariance.Add(varianceMinor)
	}
}

// Snapshot returns a deterministic point-in-time snapshot of all metrics.
func (m *Metrics) Snapshot() MetricsSnapshot {
	snap := MetricsSnapshot{
		IngestCreated:               m.ingestCreated.Load(),
		IngestReplayed:              m.ingestReplayed.Load(),
		IngestConflict:              m.ingestConflict.Load(),
		IngestError:                 m.ingestError.Load(),
		IngestMinorUnitsTotal:       m.ingestMinorSum.Load(),
		ReversalsCreated:            m.revCreated.Load(),
		ReversalsReplayed:           m.revReplayed.Load(),
		ReversalsConflict:           m.revConflict.Load(),
		ReversalsError:              m.revError.Load(),
		ReversalsMinorUnitsTotal:    m.revMinorSum.Load(),
		PayoutBatchesCreated:        m.payoutCreated.Load(),
		PayoutBatchesSettled:        m.payoutSettled.Load(),
		PayoutBatchesRetried:        m.payoutRetried.Load(),
		PayoutBatchesFailed:         m.payoutFailed.Load(),
		PayoutLeaseLost:             m.payoutLeaseLost.Load(),
		PayoutSettledMinorSum:       m.payoutMinorSum.Load(),
		OutboxPublished:             m.outboxPublished.Load(),
		OutboxRetried:               m.outboxRetried.Load(),
		OutboxDeadLettered:          m.outboxDeadLettered.Load(),
		OutboxLeaseLost:             m.outboxLeaseLost.Load(),
		ReconciliationMatched:       m.reconMatched.Load(),
		ReconciliationMismatch:      m.reconMismatch.Load(),
		ReconciliationFailed:        m.reconFailed.Load(),
		ReconciliationDiscrepancies: m.reconDiscrepancies.Load(),
		ReconciliationAbsVariance:   m.reconAbsVariance.Load(),
	}

	m.mu.Lock()
	routes := make([]HTTPRouteMetrics, 0, len(m.routes))
	for k, acc := range m.routes {
		routes = append(routes, HTTPRouteMetrics{
			Method:      k.method,
			Route:       k.route,
			StatusClass: k.statusClass,
			Count:       acc.count,
			TotalMS:     float64(acc.totalNS) / 1e6,
			MaxMS:       float64(acc.maxNS) / 1e6,
		})
	}
	m.mu.Unlock()

	slices.SortFunc(routes, func(a, b HTTPRouteMetrics) int {
		if c := strings.Compare(a.Route, b.Route); c != 0 {
			return c
		}
		if c := strings.Compare(a.Method, b.Method); c != 0 {
			return c
		}
		return strings.Compare(a.StatusClass, b.StatusClass)
	})
	snap.HTTPRequests = routes
	return snap
}

// WritePrometheus writes all metrics in standard Prometheus 0.0.4 text exposition format.
func (m *Metrics) WritePrometheus(w io.Writer) {
	snap := m.Snapshot()

	_, _ = fmt.Fprintln(w, "# HELP clearinghouse_http_requests_total Total HTTP requests handled by method, route, and status class.")
	_, _ = fmt.Fprintln(w, "# TYPE clearinghouse_http_requests_total counter")
	for _, r := range snap.HTTPRequests {
		_, _ = fmt.Fprintf(w, "clearinghouse_http_requests_total{method=%q,route=%q,status_class=%q} %d\n", r.Method, r.Route, r.StatusClass, r.Count)
	}

	_, _ = fmt.Fprintln(w, "# HELP clearinghouse_http_request_duration_ms_sum Cumulative HTTP request duration in milliseconds.")
	_, _ = fmt.Fprintln(w, "# TYPE clearinghouse_http_request_duration_ms_sum counter")
	for _, r := range snap.HTTPRequests {
		_, _ = fmt.Fprintf(w, "clearinghouse_http_request_duration_ms_sum{method=%q,route=%q,status_class=%q} %.3f\n", r.Method, r.Route, r.StatusClass, r.TotalMS)
	}

	_, _ = fmt.Fprintln(w, "# HELP clearinghouse_ingest_total Royalty ingestion outcomes.")
	_, _ = fmt.Fprintln(w, "# TYPE clearinghouse_ingest_total counter")
	_, _ = fmt.Fprintf(w, "clearinghouse_ingest_total{outcome=\"created\"} %d\n", snap.IngestCreated)
	_, _ = fmt.Fprintf(w, "clearinghouse_ingest_total{outcome=\"replayed\"} %d\n", snap.IngestReplayed)
	_, _ = fmt.Fprintf(w, "clearinghouse_ingest_total{outcome=\"conflict\"} %d\n", snap.IngestConflict)
	_, _ = fmt.Fprintf(w, "clearinghouse_ingest_total{outcome=\"error\"} %d\n", snap.IngestError)
	_, _ = fmt.Fprintf(w, "clearinghouse_ingest_minor_units_total %d\n", snap.IngestMinorUnitsTotal)

	_, _ = fmt.Fprintln(w, "# HELP clearinghouse_reversals_total Contra-entry reversal outcomes.")
	_, _ = fmt.Fprintln(w, "# TYPE clearinghouse_reversals_total counter")
	_, _ = fmt.Fprintf(w, "clearinghouse_reversals_total{outcome=\"created\"} %d\n", snap.ReversalsCreated)
	_, _ = fmt.Fprintf(w, "clearinghouse_reversals_total{outcome=\"replayed\"} %d\n", snap.ReversalsReplayed)
	_, _ = fmt.Fprintf(w, "clearinghouse_reversals_total{outcome=\"conflict\"} %d\n", snap.ReversalsConflict)
	_, _ = fmt.Fprintf(w, "clearinghouse_reversals_total{outcome=\"error\"} %d\n", snap.ReversalsError)
	_, _ = fmt.Fprintf(w, "clearinghouse_reversals_minor_units_total %d\n", snap.ReversalsMinorUnitsTotal)

	_, _ = fmt.Fprintln(w, "# HELP clearinghouse_payout_batches_total Payout batch lifecycle counters.")
	_, _ = fmt.Fprintln(w, "# TYPE clearinghouse_payout_batches_total counter")
	_, _ = fmt.Fprintf(w, "clearinghouse_payout_batches_total{event=\"created\"} %d\n", snap.PayoutBatchesCreated)
	_, _ = fmt.Fprintf(w, "clearinghouse_payout_batches_total{event=\"settled\"} %d\n", snap.PayoutBatchesSettled)
	_, _ = fmt.Fprintf(w, "clearinghouse_payout_batches_total{event=\"retried\"} %d\n", snap.PayoutBatchesRetried)
	_, _ = fmt.Fprintf(w, "clearinghouse_payout_batches_total{event=\"failed\"} %d\n", snap.PayoutBatchesFailed)
	_, _ = fmt.Fprintf(w, "clearinghouse_payout_batches_total{event=\"lease_lost\"} %d\n", snap.PayoutLeaseLost)
	_, _ = fmt.Fprintf(w, "clearinghouse_payout_settled_minor_units_total %d\n", snap.PayoutSettledMinorSum)

	_, _ = fmt.Fprintln(w, "# HELP clearinghouse_outbox_events_total Outbox dispatcher lifecycle counters.")
	_, _ = fmt.Fprintln(w, "# TYPE clearinghouse_outbox_events_total counter")
	_, _ = fmt.Fprintf(w, "clearinghouse_outbox_events_total{event=\"published\"} %d\n", snap.OutboxPublished)
	_, _ = fmt.Fprintf(w, "clearinghouse_outbox_events_total{event=\"retried\"} %d\n", snap.OutboxRetried)
	_, _ = fmt.Fprintf(w, "clearinghouse_outbox_events_total{event=\"dead_lettered\"} %d\n", snap.OutboxDeadLettered)
	_, _ = fmt.Fprintf(w, "clearinghouse_outbox_events_total{event=\"lease_lost\"} %d\n", snap.OutboxLeaseLost)

	_, _ = fmt.Fprintln(w, "# HELP clearinghouse_reconciliation_runs_total Reconciliation run outcomes.")
	_, _ = fmt.Fprintln(w, "# TYPE clearinghouse_reconciliation_runs_total counter")
	_, _ = fmt.Fprintf(w, "clearinghouse_reconciliation_runs_total{status=\"matched\"} %d\n", snap.ReconciliationMatched)
	_, _ = fmt.Fprintf(w, "clearinghouse_reconciliation_runs_total{status=\"mismatch\"} %d\n", snap.ReconciliationMismatch)
	_, _ = fmt.Fprintf(w, "clearinghouse_reconciliation_runs_total{status=\"failed\"} %d\n", snap.ReconciliationFailed)
	_, _ = fmt.Fprintf(w, "clearinghouse_reconciliation_discrepancies_total %d\n", snap.ReconciliationDiscrepancies)
	_, _ = fmt.Fprintf(w, "clearinghouse_reconciliation_abs_variance_minor_total %d\n", snap.ReconciliationAbsVariance)
}
