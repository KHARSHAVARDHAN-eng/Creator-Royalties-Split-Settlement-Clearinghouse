-- 001_sample_tenant.sql
-- Idempotent seed data: sample tenant, chart of accounts (including clearing, settlement,
-- chargeback, and suspense_rounding), and default 4-party royalty split rule (10,000 bps).

INSERT INTO tenants (id, slug, name, default_currency, status)
VALUES (
    '11111111-1111-4111-8111-111111111111',
    'acme-music',
    'Acme Music Collective',
    'USD',
    'active'
)
ON CONFLICT (id) DO NOTHING;

-- Chart of accounts for Acme Music Collective (USD)
INSERT INTO accounts (id, tenant_id, code, name, account_type, role, currency, allow_negative, metadata)
VALUES
    (
        '22222222-2222-4222-8222-222222222201',
        '11111111-1111-4111-8111-111111111111',
        'clearing:royalty_inflow',
        'Royalty Inflow Clearing Receivable',
        'asset',
        'clearing',
        'USD',
        TRUE,
        '{"description": "Inbound DSP and payment processor royalty clearing account"}'::jsonb
    ),
    (
        '22222222-2222-4222-8222-222222222202',
        '11111111-1111-4111-8111-111111111111',
        'settlement:payout_outflow',
        'Payout Settlement Outflow Clearing',
        'asset',
        'settlement',
        'USD',
        TRUE,
        '{"description": "Outbound payout batch settlement account"}'::jsonb
    ),
    (
        '22222222-2222-4222-8222-222222222203',
        '11111111-1111-4111-8111-111111111111',
        'clearing:chargeback',
        'Chargeback & Refund Clearing',
        'asset',
        'chargeback',
        'USD',
        TRUE,
        '{"description": "Contra-entry clearing account for chargebacks and refunds"}'::jsonb
    ),
    (
        '22222222-2222-4222-8222-222222222204',
        '11111111-1111-4111-8111-111111111111',
        'suspense:rounding',
        'Rounding Suspense Account',
        'liability',
        'suspense_rounding',
        'USD',
        TRUE,
        '{"description": "Holds deterministic leftover minor units from royalty split rounding"}'::jsonb
    ),
    (
        '22222222-2222-4222-8222-222222222205',
        '11111111-1111-4111-8111-111111111111',
        'payable:creator:maya',
        'Maya Lin (Creator Payable)',
        'liability',
        'creator',
        'USD',
        FALSE,
        '{"party_name": "Maya Lin", "role": "creator"}'::jsonb
    ),
    (
        '22222222-2222-4222-8222-222222222206',
        '11111111-1111-4111-8111-111111111111',
        'payable:producer:kai',
        'Kai Rivera (Producer Payable)',
        'liability',
        'producer',
        'USD',
        FALSE,
        '{"party_name": "Kai Rivera", "role": "producer"}'::jsonb
    ),
    (
        '22222222-2222-4222-8222-222222222207',
        '11111111-1111-4111-8111-111111111111',
        'payable:label:nova',
        'Nova Records (Label Payable)',
        'liability',
        'label',
        'USD',
        FALSE,
        '{"party_name": "Nova Records", "role": "label"}'::jsonb
    ),
    (
        '22222222-2222-4222-8222-222222222208',
        '11111111-1111-4111-8111-111111111111',
        'revenue:platform_fee',
        'Platform Clearinghouse Fee Revenue',
        'revenue',
        'platform',
        'USD',
        FALSE,
        '{"party_name": "Clearinghouse Platform", "role": "platform"}'::jsonb
    )
ON CONFLICT (id) DO NOTHING;

-- Default 4-party royalty split rule: Creator 50%, Producer 20%, Label 20%, Platform 10% (10,000 bps)
INSERT INTO split_rules (
    id,
    tenant_id,
    code,
    name,
    version,
    currency,
    source_account_id,
    suspense_account_id,
    allocations,
    is_active
)
VALUES (
    '33333333-3333-4333-8333-333333333301',
    '11111111-1111-4111-8111-111111111111',
    'default_royalty_split',
    'Default Creator/Producer/Label/Platform Royalty Split',
    1,
    'USD',
    '22222222-2222-4222-8222-222222222201',
    '22222222-2222-4222-8222-222222222204',
    '[
        {"account_id": "22222222-2222-4222-8222-222222222205", "role": "creator",  "bps": 5000, "priority": 1},
        {"account_id": "22222222-2222-4222-8222-222222222206", "role": "producer", "bps": 2000, "priority": 2},
        {"account_id": "22222222-2222-4222-8222-222222222207", "role": "label",    "bps": 2000, "priority": 3},
        {"account_id": "22222222-2222-4222-8222-222222222208", "role": "platform", "bps": 1000, "priority": 4}
    ]'::jsonb,
    TRUE
)
ON CONFLICT (id) DO NOTHING;
