package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrLeaseLost indicates another worker reclaimed or finalized the outbox row before this worker ACKed it.
	ErrLeaseLost = errors.New("outbox lease lost to another worker")
	// ErrNotDeadLetter indicates a requeue was attempted on an outbox row not in dead_letter status.
	ErrNotDeadLetter = errors.New("outbox event is not in dead_letter status")
)

// Message represents a claimed outbox event ready for broker publication.
type Message struct {
	ID            string          `json:"id"`
	TenantID      string          `json:"tenant_id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
	Attempt       int             `json:"attempt"`
	MaxAttempts   int             `json:"max_attempts"`
	CreatedAt     time.Time       `json:"created_at"`
}

// EventRecord represents a persisted row in outbox_events for inspection APIs.
type EventRecord struct {
	ID            string          `json:"id"`
	TenantID      string          `json:"tenant_id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
	Status        string          `json:"status"`
	Attempts      int             `json:"attempts"`
	MaxAttempts   int             `json:"max_attempts"`
	NextAttemptAt time.Time       `json:"next_attempt_at"`
	LockedBy      *string         `json:"locked_by,omitempty"`
	LockedAt      *time.Time      `json:"locked_at,omitempty"`
	LastError     *string         `json:"last_error,omitempty"`
	PublishedAt   *time.Time      `json:"published_at,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// ListFilter scopes GET /v1/outbox queries.
type ListFilter struct {
	TenantID string
	Status   string
	Limit    int
	Offset   int
}

// ListResponse is returned by GET /v1/outbox.
type ListResponse struct {
	TenantID   string        `json:"tenant_id"`
	TotalCount int           `json:"total_count"`
	Limit      int           `json:"limit"`
	Offset     int           `json:"offset"`
	HasMore    bool          `json:"has_more"`
	Events     []EventRecord `json:"events"`
}

// Publisher delivers outbox messages to an external broker (e.g., Redis Streams).
type Publisher interface {
	Publish(ctx context.Context, msg Message) error
}

// DispatcherConfig tunes polling, leases, exponential backoff, and optional tenant scoping.
type DispatcherConfig struct {
	WorkerID      string
	TenantID      string // optional: empty polls all tenants; set in tests for tenant isolation
	BatchSize     int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	BaseBackoff   time.Duration
	MaxBackoff    time.Duration
	Logger        *slog.Logger
	Metrics       *observability.Metrics
	Clock         func() time.Time
}

// DispatchStats summarizes one ProcessOnce cycle.
type DispatchStats struct {
	Claimed      int
	Published    int
	Retried      int
	DeadLettered int
	LeaseLost    int
	Errors       int
}

// Dispatcher polls outbox_events using SKIP LOCKED, recovers expired leases, publishes via
// Publisher outside DB transactions, applies exponential backoff on transient failures, and
// dead-letters messages that exhaust max_attempts.
type Dispatcher struct {
	pool      *pgxpool.Pool
	publisher Publisher
	cfg       DispatcherConfig
}

// NewDispatcher constructs a configured outbox Dispatcher.
func NewDispatcher(pool *pgxpool.Pool, publisher Publisher, cfg DispatcherConfig) *Dispatcher {
	if strings.TrimSpace(cfg.WorkerID) == "" {
		cfg.WorkerID = "outbox-worker-" + randomHex(6)
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 25
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 1 * time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 60 * time.Second
	}
	if cfg.MaxBackoff < cfg.BaseBackoff {
		cfg.MaxBackoff = cfg.BaseBackoff
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}

	return &Dispatcher{
		pool:      pool,
		publisher: publisher,
		cfg:       cfg,
	}
}

// WorkerID returns this dispatcher's fencing identity.
func (d *Dispatcher) WorkerID() string {
	return d.cfg.WorkerID
}

// ComputeBackoff calculates capped exponential backoff for a 1-indexed failure attempt.
// attempt=1 -> base, attempt=2 -> 2*base, attempt=3 -> 4*base, ..., capped at maxBackoff.
func ComputeBackoff(attempt int, base, maxBackoff time.Duration) time.Duration {
	if base <= 0 {
		base = time.Second
	}
	if maxBackoff < base {
		maxBackoff = base
	}
	if attempt <= 1 {
		return base
	}
	delay := base
	for i := 1; i < attempt; i++ {
		if delay >= maxBackoff/2 {
			return maxBackoff
		}
		delay *= 2
	}
	if delay > maxBackoff {
		return maxBackoff
	}
	return delay
}

// Run polls and dispatches outbox events continuously until ctx is canceled.
func (d *Dispatcher) Run(ctx context.Context) {
	d.cfg.Logger.Info("outbox_dispatcher_started",
		slog.String("worker_id", d.cfg.WorkerID),
		slog.Duration("poll_interval", d.cfg.PollInterval),
		slog.Duration("lease_duration", d.cfg.LeaseDuration),
	)
	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()

	for {
		stats, err := d.ProcessOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			d.cfg.Logger.Error("outbox_dispatch_cycle_error",
				slog.String("worker_id", d.cfg.WorkerID),
				slog.String("error", err.Error()),
			)
		} else if stats.Claimed > 0 {
			d.cfg.Logger.Info("outbox_dispatch_cycle",
				slog.String("worker_id", d.cfg.WorkerID),
				slog.Int("claimed", stats.Claimed),
				slog.Int("published", stats.Published),
				slog.Int("retried", stats.Retried),
				slog.Int("dead_lettered", stats.DeadLettered),
			)
		}

		// Drain immediately when a full batch was processed; otherwise wait for next poll tick.
		if stats.Claimed >= d.cfg.BatchSize && ctx.Err() == nil {
			continue
		}

		select {
		case <-ctx.Done():
			d.cfg.Logger.Info("outbox_dispatcher_stopped", slog.String("worker_id", d.cfg.WorkerID))
			return
		case <-ticker.C:
		}
	}
}

// ProcessOnce claims up to BatchSize eligible outbox events (pending due + expired leases),
// publishes each outside DB transactions, and records success, backoff retry, or dead-letter.
func (d *Dispatcher) ProcessOnce(ctx context.Context) (DispatchStats, error) {
	var stats DispatchStats
	if d.publisher == nil {
		return stats, fmt.Errorf("outbox publisher is nil")
	}

	msgs, err := d.ClaimBatch(ctx)
	if err != nil {
		return stats, err
	}
	stats.Claimed = len(msgs)

	for _, msg := range msgs {
		pubErr := d.publisher.Publish(ctx, msg)
		if pubErr == nil {
			if err := d.MarkPublished(ctx, msg.ID); err != nil {
				if errors.Is(err, ErrLeaseLost) {
					stats.LeaseLost++
					d.cfg.Metrics.RecordOutboxLeaseLost()
				} else {
					stats.Errors++
					d.cfg.Logger.Error("outbox_mark_published_failed",
						slog.String("outbox_id", msg.ID),
						slog.String("error", observability.SanitizeError(err)),
					)
				}
				continue
			}
			stats.Published++
			d.cfg.Metrics.RecordOutboxPublished()
			continue
		}

		deadLettered, err := d.MarkFailed(ctx, msg, pubErr)
		if err != nil {
			if errors.Is(err, ErrLeaseLost) {
				stats.LeaseLost++
				d.cfg.Metrics.RecordOutboxLeaseLost()
			} else {
				stats.Errors++
				d.cfg.Logger.Error("outbox_mark_failed_error",
					slog.String("outbox_id", msg.ID),
					slog.String("error", observability.SanitizeError(err)),
				)
			}
			continue
		}
		if deadLettered {
			stats.DeadLettered++
			d.cfg.Metrics.RecordOutboxDeadLettered()
			d.cfg.Logger.Warn("outbox_event_dead_lettered",
				slog.String("outbox_id", msg.ID),
				slog.String("tenant_id", msg.TenantID),
				slog.String("event_type", msg.EventType),
				slog.Int("attempts", msg.Attempt),
				slog.String("error", observability.SanitizeError(pubErr)),
			)
		} else {
			stats.Retried++
			d.cfg.Metrics.RecordOutboxRetried()
		}
	}

	return stats, nil
}

// ClaimBatch atomically claims pending due events and recovers expired processing leases
// using FOR UPDATE SKIP LOCKED. Increments attempts on claim to bound crash-loop poison pills.
func (d *Dispatcher) ClaimBatch(ctx context.Context) ([]Message, error) {
	now := d.cfg.Clock().UTC()
	leaseCutoff := now.Add(-d.cfg.LeaseDuration)

	tx, err := d.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin outbox claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var tenantParam *string
	if t := strings.ToLower(strings.TrimSpace(d.cfg.TenantID)); t != "" {
		tenantParam = &t
	}

	rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT id
			FROM outbox_events
			WHERE ($5::uuid IS NULL OR tenant_id = $5)
			  AND (
				(status = 'pending' AND next_attempt_at <= $1)
				OR
				(status = 'processing' AND locked_at <= $2)
			  )
			ORDER BY next_attempt_at ASC, created_at ASC
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_events o
		SET status    = 'processing',
		    locked_by = $4,
		    locked_at = $1,
		    attempts  = o.attempts + 1
		FROM candidates c
		WHERE o.id = c.id
		RETURNING o.id, o.tenant_id, o.aggregate_type, o.aggregate_id,
		          o.event_type, o.payload, o.attempts, o.max_attempts, o.created_at
	`, now, leaseCutoff, d.cfg.BatchSize, d.cfg.WorkerID, tenantParam)
	if err != nil {
		return nil, fmt.Errorf("claim outbox batch: %w", err)
	}
	defer rows.Close()

	claimed := make([]Message, 0, d.cfg.BatchSize)
	for rows.Next() {
		var m Message
		var payloadRaw []byte
		if err := rows.Scan(
			&m.ID, &m.TenantID, &m.AggregateType, &m.AggregateID,
			&m.EventType, &payloadRaw, &m.Attempt, &m.MaxAttempts, &m.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan claimed outbox row: %w", err)
		}
		m.Payload = json.RawMessage(payloadRaw)
		m.CreatedAt = m.CreatedAt.UTC()
		claimed = append(claimed, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed outbox rows: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit outbox claim tx: %w", err)
	}
	return claimed, nil
}

// MarkPublished transitions a claimed outbox row to published, fenced by locked_by == WorkerID.
func (d *Dispatcher) MarkPublished(ctx context.Context, outboxID string) error {
	now := d.cfg.Clock().UTC()
	tag, err := d.pool.Exec(ctx, `
		UPDATE outbox_events
		SET status       = 'published',
		    published_at = $1,
		    locked_by    = NULL,
		    locked_at    = NULL,
		    last_error   = NULL
		WHERE id = $2
		  AND status = 'processing'
		  AND locked_by = $3
	`, now, outboxID, d.cfg.WorkerID)
	if err != nil {
		return fmt.Errorf("mark outbox %s published: %w", outboxID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: outbox_id=%s worker=%s", ErrLeaseLost, outboxID, d.cfg.WorkerID)
	}
	return nil
}

// MarkFailed either schedules an exponential-backoff retry (status='pending') or transitions
// the outbox event to 'dead_letter' once msg.Attempt >= msg.MaxAttempts. Fenced by locked_by.
func (d *Dispatcher) MarkFailed(ctx context.Context, msg Message, cause error) (deadLettered bool, err error) {
	now := d.cfg.Clock().UTC()
	errText := "unknown publish error"
	if cause != nil {
		errText = observability.SanitizeError(cause)
	}

	if msg.Attempt >= msg.MaxAttempts {
		tag, execErr := d.pool.Exec(ctx, `
			UPDATE outbox_events
			SET status     = 'dead_letter',
			    last_error = $1,
			    locked_by  = NULL,
			    locked_at  = NULL
			WHERE id = $2
			  AND status = 'processing'
			  AND locked_by = $3
		`, errText, msg.ID, d.cfg.WorkerID)
		if execErr != nil {
			return false, fmt.Errorf("dead-letter outbox %s: %w", msg.ID, execErr)
		}
		if tag.RowsAffected() == 0 {
			return false, fmt.Errorf("%w: outbox_id=%s worker=%s", ErrLeaseLost, msg.ID, d.cfg.WorkerID)
		}
		return true, nil
	}

	delay := ComputeBackoff(msg.Attempt, d.cfg.BaseBackoff, d.cfg.MaxBackoff)
	nextAttempt := now.Add(delay)

	tag, execErr := d.pool.Exec(ctx, `
		UPDATE outbox_events
		SET status          = 'pending',
		    last_error      = $1,
		    next_attempt_at = $2,
		    locked_by       = NULL,
		    locked_at       = NULL
		WHERE id = $3
		  AND status = 'processing'
		  AND locked_by = $4
	`, errText, nextAttempt, msg.ID, d.cfg.WorkerID)
	if execErr != nil {
		return false, fmt.Errorf("schedule retry for outbox %s: %w", msg.ID, execErr)
	}
	if tag.RowsAffected() == 0 {
		return false, fmt.Errorf("%w: outbox_id=%s worker=%s", ErrLeaseLost, msg.ID, d.cfg.WorkerID)
	}
	return false, nil
}

// ListEvents returns paginated tenant-scoped outbox events for operational inspection.
func (d *Dispatcher) ListEvents(ctx context.Context, filter ListFilter) (ListResponse, error) {
	tenantID := strings.ToLower(strings.TrimSpace(filter.TenantID))
	if tenantID == "" {
		return ListResponse{}, fmt.Errorf("%w: tenant_id is required", ledger.ErrInvalidRequest)
	}
	status := strings.TrimSpace(filter.Status)
	if status != "" && status != "pending" && status != "processing" && status != "published" && status != "dead_letter" {
		return ListResponse{}, fmt.Errorf("%w: invalid outbox status %q", ledger.ErrInvalidRequest, status)
	}

	limit := filter.Limit
	if limit < 0 || limit > 200 {
		return ListResponse{}, fmt.Errorf("%w: limit must be between 1 and 200", ledger.ErrInvalidRequest)
	}
	if limit == 0 {
		limit = 50
	}
	if filter.Offset < 0 {
		return ListResponse{}, fmt.Errorf("%w: offset must be >= 0", ledger.ErrInvalidRequest)
	}

	var tenantExists bool
	if err := d.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenants WHERE id = $1::uuid)`, tenantID).Scan(&tenantExists); err != nil {
		return ListResponse{}, fmt.Errorf("%w: invalid tenant_id: %v", ledger.ErrInvalidRequest, err)
	}
	if !tenantExists {
		return ListResponse{}, fmt.Errorf("%w: tenant %s not found", ledger.ErrNotFound, tenantID)
	}

	var totalCount int
	if err := d.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM outbox_events
		WHERE tenant_id = $1::uuid
		  AND ($2 = '' OR status = $2)
	`, tenantID, status).Scan(&totalCount); err != nil {
		return ListResponse{}, fmt.Errorf("count outbox_events: %w", err)
	}

	rows, err := d.pool.Query(ctx, `
		SELECT id, tenant_id, aggregate_type, aggregate_id, event_type, payload,
		       status, attempts, max_attempts, next_attempt_at,
		       locked_by, locked_at, last_error, published_at, created_at, updated_at
		FROM outbox_events
		WHERE tenant_id = $1::uuid
		  AND ($2 = '' OR status = $2)
		ORDER BY created_at DESC, id DESC
		LIMIT $3 OFFSET $4
	`, tenantID, status, limit, filter.Offset)
	if err != nil {
		return ListResponse{}, fmt.Errorf("list outbox_events: %w", err)
	}
	defer rows.Close()

	events := make([]EventRecord, 0)
	for rows.Next() {
		var rec EventRecord
		var payloadRaw []byte
		if err := rows.Scan(
			&rec.ID, &rec.TenantID, &rec.AggregateType, &rec.AggregateID, &rec.EventType, &payloadRaw,
			&rec.Status, &rec.Attempts, &rec.MaxAttempts, &rec.NextAttemptAt,
			&rec.LockedBy, &rec.LockedAt, &rec.LastError, &rec.PublishedAt, &rec.CreatedAt, &rec.UpdatedAt,
		); err != nil {
			return ListResponse{}, fmt.Errorf("scan outbox_event: %w", err)
		}
		rec.Payload = json.RawMessage(payloadRaw)
		rec.NextAttemptAt = rec.NextAttemptAt.UTC()
		rec.CreatedAt = rec.CreatedAt.UTC()
		rec.UpdatedAt = rec.UpdatedAt.UTC()
		events = append(events, rec)
	}
	if err := rows.Err(); err != nil {
		return ListResponse{}, fmt.Errorf("iterate outbox_events: %w", err)
	}

	return ListResponse{
		TenantID:   tenantID,
		TotalCount: totalCount,
		Limit:      limit,
		Offset:     filter.Offset,
		HasMore:    filter.Offset+len(events) < totalCount,
		Events:     events,
	}, nil
}

// RequeueDeadLetter resets a tenant's dead_letter outbox event back to pending (attempts=0).
func (d *Dispatcher) RequeueDeadLetter(ctx context.Context, tenantID, outboxID string) (EventRecord, error) {
	normTenant := strings.ToLower(strings.TrimSpace(tenantID))
	normOutbox := strings.ToLower(strings.TrimSpace(outboxID))
	if normTenant == "" || normOutbox == "" {
		return EventRecord{}, fmt.Errorf("%w: tenant_id and outbox_id are required", ledger.ErrInvalidRequest)
	}

	now := d.cfg.Clock().UTC()
	var currentStatus string
	err := d.pool.QueryRow(ctx, `
		SELECT status FROM outbox_events WHERE tenant_id = $1::uuid AND id = $2::uuid
	`, normTenant, normOutbox).Scan(&currentStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return EventRecord{}, fmt.Errorf("%w: outbox event %s not found", ledger.ErrNotFound, normOutbox)
	}
	if err != nil {
		return EventRecord{}, fmt.Errorf("%w: lookup outbox event: %v", ledger.ErrInvalidRequest, err)
	}
	if currentStatus != "dead_letter" {
		return EventRecord{}, fmt.Errorf("%w: current status is %q", ErrNotDeadLetter, currentStatus)
	}

	var rec EventRecord
	var payloadRaw []byte
	err = d.pool.QueryRow(ctx, `
		UPDATE outbox_events
		SET status          = 'pending',
		    attempts        = 0,
		    next_attempt_at = $1,
		    locked_by       = NULL,
		    locked_at       = NULL,
		    last_error      = NULL
		WHERE tenant_id = $2::uuid AND id = $3::uuid AND status = 'dead_letter'
		RETURNING id, tenant_id, aggregate_type, aggregate_id, event_type, payload,
		          status, attempts, max_attempts, next_attempt_at,
		          locked_by, locked_at, last_error, published_at, created_at, updated_at
	`, now, normTenant, normOutbox).Scan(
		&rec.ID, &rec.TenantID, &rec.AggregateType, &rec.AggregateID, &rec.EventType, &payloadRaw,
		&rec.Status, &rec.Attempts, &rec.MaxAttempts, &rec.NextAttemptAt,
		&rec.LockedBy, &rec.LockedAt, &rec.LastError, &rec.PublishedAt, &rec.CreatedAt, &rec.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return EventRecord{}, fmt.Errorf("%w: outbox event %s is no longer in dead_letter status", ErrNotDeadLetter, normOutbox)
	}
	if err != nil {
		return EventRecord{}, fmt.Errorf("requeue dead_letter outbox event: %w", err)
	}
	rec.Payload = json.RawMessage(payloadRaw)
	rec.NextAttemptAt = rec.NextAttemptAt.UTC()
	rec.CreatedAt = rec.CreatedAt.UTC()
	rec.UpdatedAt = rec.UpdatedAt.UTC()
	return rec, nil
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "000000"
	}
	return hex.EncodeToString(b)
}
