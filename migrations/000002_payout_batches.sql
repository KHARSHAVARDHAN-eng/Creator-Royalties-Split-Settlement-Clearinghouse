-- 000002_payout_batches.sql
-- Phase 4: Payout Batches & Payout Batch Items for idempotent settlement execution.

CREATE TABLE payout_batches (
    id                    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id             UUID        NOT NULL REFERENCES tenants(id),
    batch_reference       TEXT        NOT NULL CHECK (length(trim(batch_reference)) > 0),
    currency              CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    settlement_account_id UUID        NOT NULL REFERENCES accounts(id),
    status                TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN (
                                          'pending',
                                          'processing',
                                          'settled',
                                          'failed'
                                      )),
    total_amount_minor    BIGINT      NOT NULL CHECK (total_amount_minor > 0),
    item_count            INT         NOT NULL CHECK (item_count > 0),
    event_id              UUID        NULL REFERENCES events(id),
    journal_entry_id      UUID        NULL REFERENCES journal_entries(id),
    idempotency_key       TEXT        NOT NULL CHECK (length(trim(idempotency_key)) > 0),
    provider_batch_id     TEXT        NULL,
    attempts              INT         NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts          INT         NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    next_attempt_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by             TEXT        NULL,
    locked_at             TIMESTAMPTZ NULL,
    last_error            TEXT        NULL,
    settled_at            TIMESTAMPTZ NULL,
    metadata              JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_payout_batches_tenant_ref UNIQUE (tenant_id, batch_reference)
);

CREATE INDEX idx_payout_batches_poll
    ON payout_batches (next_attempt_at ASC, created_at ASC)
    WHERE status IN ('pending', 'processing');

CREATE INDEX idx_payout_batches_tenant_created
    ON payout_batches (tenant_id, created_at DESC, id DESC);

CREATE TRIGGER trg_payout_batches_updated_at
    BEFORE UPDATE ON payout_batches
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE payout_batch_items (
    id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    payout_batch_id    UUID        NOT NULL REFERENCES payout_batches(id),
    tenant_id          UUID        NOT NULL REFERENCES tenants(id),
    account_id         UUID        NOT NULL REFERENCES accounts(id),
    amount_minor       BIGINT      NOT NULL CHECK (amount_minor > 0),
    currency           CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status             TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN (
                                       'pending',
                                       'settled',
                                       'failed'
                                   )),
    external_payout_id TEXT        NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_payout_batch_items_batch_account UNIQUE (payout_batch_id, account_id)
);

CREATE INDEX idx_payout_batch_items_batch_id ON payout_batch_items (payout_batch_id);
CREATE INDEX idx_payout_batch_items_tenant_account_status
    ON payout_batch_items (tenant_id, account_id, status);

CREATE TRIGGER trg_payout_batch_items_updated_at
    BEFORE UPDATE ON payout_batch_items
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
