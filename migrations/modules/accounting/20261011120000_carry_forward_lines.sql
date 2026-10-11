-- Carry-forward becomes one kind of row: a line is a small query over the
-- predecessor year's account balances. Its conditions pick the accounts, the
-- line says how much of them it takes and which account of the new year
-- receives it. Field shapes per kind are checked in Rust when rows are written.
-- Existing values and destinations are not converted.
UPDATE table_definitions SET deleted = TRUE
WHERE canonical_table_name IN ('accounting_carry_forward_values', 'accounting_carry_forward_destinations');

DROP TABLE accounting_carry_forward_destinations;
DROP TABLE accounting_carry_forward_values;

CREATE TABLE accounting_carry_forward_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    transfer_id BIGINT NOT NULL REFERENCES accounting_carry_forward_transfers(id),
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
    -- Old prefix a rewrite replaces.
    rewrite_from TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_lines_transfer
    ON accounting_carry_forward_lines (schema_id, transfer_id);

CREATE TABLE accounting_carry_forward_conditions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    line_id BIGINT NOT NULL REFERENCES accounting_carry_forward_lines(id),
    line_version BIGINT NOT NULL DEFAULT 1,
    attribute TEXT NOT NULL DEFAULT 'account',
    operator TEXT NOT NULL DEFAULT 'under',
    value TEXT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_conditions_line
    ON accounting_carry_forward_conditions (schema_id, line_id);

-- Written by the server when the predecessor year closes: which part of which
-- predecessor account each line carried to which account. Accounts are kept as
-- paths so the trail stays readable after either account tree changes.
CREATE TABLE accounting_carry_forward_allocations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    transfer_id BIGINT NOT NULL REFERENCES accounting_carry_forward_transfers(id),
    line_id BIGINT NOT NULL REFERENCES accounting_carry_forward_lines(id),
    -- NULL for a typed amount.
    source_account TEXT,
    source_amount NUMERIC,
    share NUMERIC,
    target_account TEXT NOT NULL,
    amount NUMERIC NOT NULL,
    quantity NUMERIC,
    quantity_currency TEXT,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_allocations_transfer
    ON accounting_carry_forward_allocations (schema_id, transfer_id);
