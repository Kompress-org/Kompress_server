-- Carry-forward is edited as linked tables in the ordinary records UI: a
-- transfer reads one predecessor year, its lines say what is taken and where
-- it lands, and the conditions of a line pick the accounts.
-- Field shapes per kind are checked in Rust when rows are written.
CREATE TABLE carryovers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    -- Annual period of the predecessor year; NULL for a first year.
    source_period_id BIGINT REFERENCES periods(id),
    -- Units of the predecessor's currency per one unit of this profile's.
    conversion_rate NUMERIC,
    conversion_reason TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_transfers_profile
    ON carryovers (schema_id);
CREATE INDEX accounting_carry_forward_transfers_source
    ON carryovers (source_period_id);

-- A line is a small query over the predecessor year's account balances. Its
-- conditions pick the accounts, the line says how much of them it takes and
-- which account of the new year receives it.
CREATE TABLE carryover_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    transfer_id BIGINT NOT NULL REFERENCES carryovers(id),
    transfer_version BIGINT NOT NULL DEFAULT 1,
    label TEXT,
    kind TEXT NOT NULL DEFAULT 'query',
    group_by TEXT NOT NULL DEFAULT 'total',
    take TEXT NOT NULL DEFAULT 'all',
    -- Percent or fixed amount; the typed amount of a line without conditions.
    take_amount NUMERIC,
    -- Foreign quantity of a typed amount whose target is kept in a foreign currency.
    take_quantity NUMERIC,
    when_sign TEXT NOT NULL DEFAULT 'any',
    target_mode TEXT NOT NULL DEFAULT 'fixed',
    -- The receiving account, or the new prefix of a rewrite.
    target_account BIGINT,
    target_account_version BIGINT,
    counter_account BIGINT,
    counter_account_version BIGINT,
    -- Old prefix a rewrite replaces.
    rewrite_from TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_lines_transfer
    ON carryover_lines (schema_id, transfer_id);

CREATE TABLE carryover_conditions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    line_id BIGINT NOT NULL REFERENCES carryover_lines(id),
    line_version BIGINT NOT NULL DEFAULT 1,
    attribute TEXT NOT NULL DEFAULT 'account',
    operator TEXT NOT NULL DEFAULT 'under',
    value TEXT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_conditions_line
    ON carryover_conditions (schema_id, line_id);

-- Written by the server when the predecessor year closes: which part of which
-- predecessor account each line carried to which account. Accounts are kept as
-- paths so the trail stays readable after either account tree changes.
CREATE TABLE carryover_allocations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    transfer_id BIGINT NOT NULL REFERENCES carryovers(id),
    line_id BIGINT NOT NULL REFERENCES carryover_lines(id),
    -- NULL for a typed amount.
    source_account TEXT,
    source_amount NUMERIC,
    share TEXT,
    target_account TEXT NOT NULL,
    amount NUMERIC NOT NULL,
    is_counter BOOLEAN NOT NULL DEFAULT FALSE,
    quantity NUMERIC,
    quantity_currency TEXT,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_allocations_transfer
    ON carryover_allocations (schema_id, transfer_id);

CREATE TABLE carryover_postings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    transfer_id BIGINT NOT NULL REFERENCES carryovers(id),
    line_id BIGINT REFERENCES carryover_lines(id),
    journal_id BIGINT NOT NULL,
    reversal_journal_id BIGINT,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reversed_at TIMESTAMPTZ,
    reversed_by UUID REFERENCES users(id)
);

CREATE INDEX accounting_carry_forward_postings_transfer
    ON carryover_postings (schema_id, transfer_id);
CREATE INDEX accounting_carry_forward_postings_journals
    ON carryover_postings (schema_id, journal_id, reversal_journal_id);
