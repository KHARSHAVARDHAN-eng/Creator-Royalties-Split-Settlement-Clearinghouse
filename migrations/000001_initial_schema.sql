-- 000001_initial_schema.sql
-- Creator Royalties & Split-Settlement Clearinghouse
-- Core double-entry ledger, split rules, idempotency, transactional outbox, and reconciliation schema.

-- =============================================================================
-- Helper Triggers
-- =============================================================================

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION '% is strictly append-only; updates and deletes are forbidden (record a contra-entry instead)', TG_TABLE_NAME
        USING ERRCODE = 'restrict_violation';
END;
$$ LANGUAGE plpgsql;

-- =============================================================================
-- 0. Tenants
-- =============================================================================

CREATE TABLE tenants (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    slug             TEXT        NOT NULL UNIQUE CHECK (slug ~ '^[a-z0-9]+(?:-[a-z0-9]+)*$'),
    name             TEXT        NOT NULL CHECK (length(trim(name)) > 0),
    default_currency CHAR(3)     NOT NULL DEFAULT 'USD' CHECK (default_currency ~ '^[A-Z]{3}$'),
    status           TEXT        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TRIGGER trg_tenants_updated_at
    BEFORE UPDATE ON tenants
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- =============================================================================
-- 1. Accounts (including clearing, settlement, suspense_rounding, payables, fee revenue)
-- =============================================================================
-- Balance sign convention:
--   - asset / expense (debit-normal):  balance_minor = posted_debit_minor - posted_credit_minor
--   - liability / equity / revenue (credit-normal): balance_minor = posted_credit_minor - posted_debit_minor
-- Row locks are always acquired via `SELECT ... FROM accounts WHERE id = ANY($1) ORDER BY id ASC FOR UPDATE`.

CREATE TABLE accounts (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID        NOT NULL REFERENCES tenants(id),
    code                TEXT        NOT NULL CHECK (length(trim(code)) > 0),
    name                TEXT        NOT NULL CHECK (length(trim(name)) > 0),
    account_type        TEXT        NOT NULL CHECK (account_type IN ('asset', 'liability', 'equity', 'revenue', 'expense')),
    role                TEXT        NOT NULL CHECK (role IN (
                                        'clearing',
                                        'settlement',
                                        'suspense_rounding',
                                        'chargeback',
                                        'creator',
                                        'producer',
                                        'label',
                                        'platform'
                                    )),
    currency            CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    balance_minor       BIGINT      NOT NULL DEFAULT 0,
    posted_debit_minor  BIGINT      NOT NULL DEFAULT 0 CHECK (posted_debit_minor >= 0),
    posted_credit_minor BIGINT      NOT NULL DEFAULT 0 CHECK (posted_credit_minor >= 0),
    allow_negative      BOOLEAN     NOT NULL DEFAULT FALSE,
    version             BIGINT      NOT NULL DEFAULT 0 CHECK (version >= 0),
    metadata            JSONB       NOT NULL DEFAULT '{}'::jsonb,
    is_active           BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_accounts_tenant_code UNIQUE (tenant_id, code),
    CONSTRAINT chk_accounts_negative_balance CHECK (allow_negative OR balance_minor >= 0),
    CONSTRAINT chk_accounts_balance_matches_totals CHECK (
        (account_type IN ('asset', 'expense') AND balance_minor = posted_debit_minor - posted_credit_minor)
        OR
        (account_type IN ('liability', 'equity', 'revenue') AND balance_minor = posted_credit_minor - posted_debit_minor)
    )
);

-- Guarantee a single canonical suspense_rounding account per (tenant, currency).
CREATE UNIQUE INDEX uq_accounts_tenant_currency_suspense_rounding
    ON accounts (tenant_id, currency)
    WHERE role = 'suspense_rounding';

CREATE INDEX idx_accounts_tenant_role ON accounts (tenant_id, role);
CREATE INDEX idx_accounts_tenant_currency ON accounts (tenant_id, currency);

CREATE TRIGGER trg_accounts_updated_at
    BEFORE UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- =============================================================================
-- 2. Split Rules
-- =============================================================================
-- Allocations use integer basis points (10000 bps = 100.00%) with no floating-point math.
-- Each allocation element shape: {"account_id": "<uuid>", "role": "creator|producer|label|platform", "bps": 5000, "priority": 1}

CREATE TABLE split_rules (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID        NOT NULL REFERENCES tenants(id),
    code                TEXT        NOT NULL CHECK (length(trim(code)) > 0),
    name                TEXT        NOT NULL CHECK (length(trim(name)) > 0),
    version             INT         NOT NULL DEFAULT 1 CHECK (version >= 1),
    currency            CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    source_account_id   UUID        NOT NULL REFERENCES accounts(id),
    suspense_account_id UUID        NOT NULL REFERENCES accounts(id),
    allocations         JSONB       NOT NULL CHECK (
                                        jsonb_typeof(allocations) = 'array'
                                        AND jsonb_array_length(allocations) > 0
                                    ),
    is_active           BOOLEAN     NOT NULL DEFAULT TRUE,
    effective_from      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to        TIMESTAMPTZ NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_split_rules_tenant_code_version UNIQUE (tenant_id, code, version),
    CONSTRAINT chk_split_rules_effective_window CHECK (effective_to IS NULL OR effective_to > effective_from)
);

CREATE INDEX idx_split_rules_tenant_active ON split_rules (tenant_id, code, is_active);

CREATE OR REPLACE FUNCTION validate_split_rule()
RETURNS TRIGGER AS $$
DECLARE
    v_source_tenant   UUID;
    v_source_currency CHAR(3);
    v_susp_tenant     UUID;
    v_susp_currency   CHAR(3);
    v_susp_role       TEXT;
    v_elem            JSONB;
    v_acct_id         UUID;
    v_acct_tenant     UUID;
    v_acct_currency   CHAR(3);
    v_bps             INT;
    v_total_bps       INT := 0;
    v_seen_accounts   UUID[] := ARRAY[]::UUID[];
BEGIN
    SELECT tenant_id, currency
      INTO v_source_tenant, v_source_currency
      FROM accounts
     WHERE id = NEW.source_account_id;

    IF v_source_tenant IS DISTINCT FROM NEW.tenant_id OR v_source_currency IS DISTINCT FROM NEW.currency THEN
        RAISE EXCEPTION 'split_rule source_account_id (%) must match tenant_id and currency', NEW.source_account_id
            USING ERRCODE = 'check_violation';
    END IF;

    SELECT tenant_id, currency, role
      INTO v_susp_tenant, v_susp_currency, v_susp_role
      FROM accounts
     WHERE id = NEW.suspense_account_id;

    IF v_susp_tenant IS DISTINCT FROM NEW.tenant_id
       OR v_susp_currency IS DISTINCT FROM NEW.currency
       OR v_susp_role IS DISTINCT FROM 'suspense_rounding' THEN
        RAISE EXCEPTION 'split_rule suspense_account_id (%) must be a suspense_rounding account matching tenant_id and currency', NEW.suspense_account_id
            USING ERRCODE = 'check_violation';
    END IF;

    FOR v_elem IN SELECT * FROM jsonb_array_elements(NEW.allocations)
    LOOP
        IF jsonb_typeof(v_elem) <> 'object' THEN
            RAISE EXCEPTION 'each split_rule allocation must be a JSON object'
                USING ERRCODE = 'check_violation';
        END IF;

        IF NOT (v_elem ? 'account_id') OR NOT (v_elem ? 'bps') THEN
            RAISE EXCEPTION 'each split_rule allocation must include account_id and bps'
                USING ERRCODE = 'check_violation';
        END IF;

        BEGIN
            v_acct_id := (v_elem->>'account_id')::UUID;
        EXCEPTION WHEN invalid_text_representation THEN
            RAISE EXCEPTION 'invalid allocation account_id: %', v_elem->>'account_id'
                USING ERRCODE = 'check_violation';
        END;

        IF v_acct_id = NEW.source_account_id OR v_acct_id = NEW.suspense_account_id THEN
            RAISE EXCEPTION 'allocation account_id (%) cannot equal source_account_id or suspense_account_id', v_acct_id
                USING ERRCODE = 'check_violation';
        END IF;

        IF v_acct_id = ANY(v_seen_accounts) THEN
            RAISE EXCEPTION 'duplicate allocation account_id (%) in split_rule', v_acct_id
                USING ERRCODE = 'check_violation';
        END IF;
        v_seen_accounts := array_append(v_seen_accounts, v_acct_id);

        SELECT tenant_id, currency
          INTO v_acct_tenant, v_acct_currency
          FROM accounts
         WHERE id = v_acct_id;

        IF NOT FOUND OR v_acct_tenant IS DISTINCT FROM NEW.tenant_id OR v_acct_currency IS DISTINCT FROM NEW.currency THEN
            RAISE EXCEPTION 'allocation account_id (%) must exist and match tenant_id and currency', v_acct_id
                USING ERRCODE = 'check_violation';
        END IF;

        IF jsonb_typeof(v_elem->'bps') <> 'number' OR (v_elem->>'bps') !~ '^[0-9]+$' THEN
            RAISE EXCEPTION 'allocation bps must be a positive integer, got %', v_elem->>'bps'
                USING ERRCODE = 'check_violation';
        END IF;

        v_bps := (v_elem->>'bps')::INT;
        IF v_bps <= 0 OR v_bps > 10000 THEN
            RAISE EXCEPTION 'allocation bps (%) must be between 1 and 10000', v_bps
                USING ERRCODE = 'check_violation';
        END IF;

        v_total_bps := v_total_bps + v_bps;
    END LOOP;

    IF v_total_bps <= 0 OR v_total_bps > 10000 THEN
        RAISE EXCEPTION 'total split_rule bps (%) must be between 1 and 10000', v_total_bps
            USING ERRCODE = 'check_violation';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_split_rules_validate
    BEFORE INSERT OR UPDATE ON split_rules
    FOR EACH ROW EXECUTE FUNCTION validate_split_rule();

CREATE TRIGGER trg_split_rules_updated_at
    BEFORE UPDATE ON split_rules
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- =============================================================================
-- 3. Events (ingested royalty/revenue events, refunds, chargebacks, settlements)
-- =============================================================================

CREATE TABLE events (
    id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id          UUID        NOT NULL REFERENCES tenants(id),
    external_event_id  TEXT        NOT NULL CHECK (length(trim(external_event_id)) > 0),
    event_type         TEXT        NOT NULL CHECK (event_type IN (
                                       'royalty_earned',
                                       'refund',
                                       'chargeback',
                                       'payout_settled',
                                       'adjustment'
                                   )),
    split_rule_id      UUID        NULL REFERENCES split_rules(id),
    parent_event_id    UUID        NULL REFERENCES events(id),
    gross_amount_minor BIGINT      NOT NULL CHECK (gross_amount_minor > 0),
    currency           CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status             TEXT        NOT NULL DEFAULT 'posted' CHECK (status IN (
                                       'received',
                                       'posted',
                                       'partially_reversed',
                                       'reversed',
                                       'failed'
                                   )),
    occurred_at        TIMESTAMPTZ NOT NULL,
    payload            JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_events_tenant_external_id UNIQUE (tenant_id, external_event_id),
    CONSTRAINT chk_events_no_self_parent CHECK (parent_event_id IS NULL OR parent_event_id <> id)
);

CREATE INDEX idx_events_tenant_type_occurred ON events (tenant_id, event_type, occurred_at DESC);
CREATE INDEX idx_events_parent_event_id ON events (parent_event_id) WHERE parent_event_id IS NOT NULL;

CREATE TRIGGER trg_events_updated_at
    BEFORE UPDATE ON events
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- =============================================================================
-- 4. Journal Entries (strictly append-only)
-- =============================================================================

CREATE TABLE journal_entries (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id         UUID        NOT NULL REFERENCES tenants(id),
    event_id          UUID        NULL REFERENCES events(id),
    entry_type        TEXT        NOT NULL CHECK (entry_type IN (
                                      'royalty_split',
                                      'reversal_refund',
                                      'reversal_chargeback',
                                      'payout_batch',
                                      'rounding_sweep',
                                      'adjustment'
                                  )),
    reversed_entry_id UUID        NULL REFERENCES journal_entries(id),
    currency          CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    description       TEXT        NOT NULL CHECK (length(trim(description)) > 0),
    reference_id      TEXT        NULL,
    idempotency_key   TEXT        NULL,
    metadata          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    posted_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_journal_entries_no_self_reversal CHECK (reversed_entry_id IS NULL OR reversed_entry_id <> id)
);

CREATE INDEX idx_journal_entries_tenant_posted ON journal_entries (tenant_id, posted_at DESC);
CREATE INDEX idx_journal_entries_event_id ON journal_entries (event_id) WHERE event_id IS NOT NULL;
CREATE INDEX idx_journal_entries_reversed_entry ON journal_entries (reversed_entry_id) WHERE reversed_entry_id IS NOT NULL;

CREATE TRIGGER trg_journal_entries_append_only
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

-- =============================================================================
-- 5. Postings (strictly append-only, BIGINT minor units, zero-sum enforced on commit)
-- =============================================================================

CREATE TABLE postings (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    journal_entry_id UUID        NOT NULL REFERENCES journal_entries(id),
    tenant_id        UUID        NOT NULL REFERENCES tenants(id),
    account_id       UUID        NOT NULL REFERENCES accounts(id),
    direction        TEXT        NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount_minor     BIGINT      NOT NULL CHECK (amount_minor > 0),
    currency         CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    memo             TEXT        NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_postings_journal_entry_id ON postings (journal_entry_id);
CREATE INDEX idx_postings_tenant_account_created ON postings (tenant_id, account_id, created_at DESC, id);
CREATE INDEX idx_postings_account_direction ON postings (account_id, direction);

CREATE TRIGGER trg_postings_append_only
    BEFORE UPDATE OR DELETE ON postings
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

CREATE OR REPLACE FUNCTION validate_posting_consistency()
RETURNS TRIGGER AS $$
DECLARE
    v_entry_tenant   UUID;
    v_entry_currency CHAR(3);
    v_acct_tenant    UUID;
    v_acct_currency  CHAR(3);
BEGIN
    SELECT tenant_id, currency
      INTO v_entry_tenant, v_entry_currency
      FROM journal_entries
     WHERE id = NEW.journal_entry_id;

    IF v_entry_tenant IS DISTINCT FROM NEW.tenant_id OR v_entry_currency IS DISTINCT FROM NEW.currency THEN
        RAISE EXCEPTION 'posting tenant_id/currency must match journal_entry %', NEW.journal_entry_id
            USING ERRCODE = 'check_violation';
    END IF;

    SELECT tenant_id, currency
      INTO v_acct_tenant, v_acct_currency
      FROM accounts
     WHERE id = NEW.account_id;

    IF v_acct_tenant IS DISTINCT FROM NEW.tenant_id OR v_acct_currency IS DISTINCT FROM NEW.currency THEN
        RAISE EXCEPTION 'posting tenant_id/currency must match account %', NEW.account_id
            USING ERRCODE = 'check_violation';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_postings_validate_consistency
    BEFORE INSERT ON postings
    FOR EACH ROW EXECUTE FUNCTION validate_posting_consistency();

CREATE OR REPLACE FUNCTION enforce_journal_entry_zero_sum()
RETURNS TRIGGER AS $$
DECLARE
    v_entry_id UUID;
    v_count    INT;
    v_debits   BIGINT;
    v_credits  BIGINT;
BEGIN
    IF TG_TABLE_NAME = 'journal_entries' THEN
        v_entry_id := NEW.id;
    ELSE
        v_entry_id := NEW.journal_entry_id;
    END IF;

    SELECT
        COUNT(*),
        COALESCE(SUM(CASE WHEN direction = 'debit'  THEN amount_minor ELSE 0 END), 0),
        COALESCE(SUM(CASE WHEN direction = 'credit' THEN amount_minor ELSE 0 END), 0)
      INTO v_count, v_debits, v_credits
      FROM postings
     WHERE journal_entry_id = v_entry_id;

    IF v_count < 2 THEN
        RAISE EXCEPTION 'journal_entry % must have at least 2 postings (found %)', v_entry_id, v_count
            USING ERRCODE = 'check_violation';
    END IF;

    IF v_debits <= 0 OR v_credits <= 0 OR v_debits <> v_credits THEN
        RAISE EXCEPTION 'double-entry zero-sum violation on journal_entry %: debits=% credits=%',
            v_entry_id, v_debits, v_credits
            USING ERRCODE = 'check_violation';
    END IF;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER trg_journal_entries_zero_sum
    AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION enforce_journal_entry_zero_sum();

CREATE CONSTRAINT TRIGGER trg_postings_zero_sum
    AFTER INSERT ON postings
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION enforce_journal_entry_zero_sum();

-- =============================================================================
-- 6. Idempotency Keys (unique (tenant_id, idempotency_key) + SHA-256 payload hash)
-- =============================================================================

CREATE TABLE idempotency_keys (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL REFERENCES tenants(id),
    idempotency_key TEXT        NOT NULL CHECK (length(trim(idempotency_key)) > 0),
    endpoint        TEXT        NOT NULL CHECK (length(trim(endpoint)) > 0),
    request_hash    CHAR(64)    NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
    status          TEXT        NOT NULL DEFAULT 'in_progress' CHECK (status IN ('in_progress', 'completed', 'failed')),
    response_status INT         NULL CHECK (response_status IS NULL OR (response_status >= 100 AND response_status <= 599)),
    response_body   JSONB       NULL,
    resource_id     UUID        NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '30 days'),

    CONSTRAINT uq_idempotency_tenant_key UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX idx_idempotency_keys_expires_at ON idempotency_keys (expires_at);

CREATE TRIGGER trg_idempotency_keys_updated_at
    BEFORE UPDATE ON idempotency_keys
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- =============================================================================
-- 7. Outbox Events (transactional outbox for reliable async workers & payouts)
-- =============================================================================

CREATE TABLE outbox_events (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID        NOT NULL REFERENCES tenants(id),
    aggregate_type  TEXT        NOT NULL CHECK (length(trim(aggregate_type)) > 0),
    aggregate_id    UUID        NOT NULL,
    event_type      TEXT        NOT NULL CHECK (length(trim(event_type)) > 0),
    payload         JSONB       NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN (
                                    'pending',
                                    'processing',
                                    'published',
                                    'dead_letter'
                                )),
    attempts        INT         NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts    INT         NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by       TEXT        NULL,
    locked_at       TIMESTAMPTZ NULL,
    last_error      TEXT        NULL,
    published_at    TIMESTAMPTZ NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_outbox_events_poll
    ON outbox_events (next_attempt_at ASC, created_at ASC)
    WHERE status IN ('pending', 'processing');

CREATE INDEX idx_outbox_events_tenant_status ON outbox_events (tenant_id, status, created_at DESC);

CREATE TRIGGER trg_outbox_events_updated_at
    BEFORE UPDATE ON outbox_events
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- =============================================================================
-- 8. Reconciliation Runs (ledger vs external settlement/payout report verification)
-- =============================================================================

CREATE TABLE reconciliation_runs (
    id                   UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id            UUID        NOT NULL REFERENCES tenants(id),
    source_name          TEXT        NOT NULL CHECK (length(trim(source_name)) > 0),
    currency             CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    period_start         TIMESTAMPTZ NOT NULL,
    period_end           TIMESTAMPTZ NOT NULL,
    status               TEXT        NOT NULL DEFAULT 'running' CHECK (status IN (
                                         'running',
                                         'matched',
                                         'mismatch',
                                         'failed'
                                     )),
    ledger_total_minor   BIGINT      NOT NULL DEFAULT 0,
    external_total_minor BIGINT      NOT NULL DEFAULT 0,
    variance_minor       BIGINT      NOT NULL DEFAULT 0,
    checked_count        INT         NOT NULL DEFAULT 0 CHECK (checked_count >= 0),
    mismatch_count       INT         NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
    discrepancies        JSONB       NOT NULL DEFAULT '[]'::jsonb,
    error_message        TEXT        NULL,
    started_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at         TIMESTAMPTZ NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_reconciliation_period CHECK (period_end > period_start),
    CONSTRAINT chk_reconciliation_variance CHECK (variance_minor = ledger_total_minor - external_total_minor)
);

CREATE INDEX idx_reconciliation_runs_tenant_created ON reconciliation_runs (tenant_id, created_at DESC);
CREATE INDEX idx_reconciliation_runs_status_created ON reconciliation_runs (status, created_at DESC);
