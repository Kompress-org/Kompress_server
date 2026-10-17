-- Carry-forward is edited as three linked tables in the ordinary records UI:
-- a transfer reads one predecessor year, its values say what is taken, and
-- each value's destinations say where it lands and how much of it.
-- Field shapes per kind are checked in Rust when rows are written.
CREATE TABLE accounting_carry_forward_transfers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    -- Annual period of the predecessor year; NULL for a first year.
    source_period_id BIGINT REFERENCES accounting_periods(id),
    -- Units of the predecessor's currency per one unit of this profile's.
    conversion_rate NUMERIC,
    conversion_reason TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_transfers_profile
    ON accounting_carry_forward_transfers (schema_id);
CREATE INDEX accounting_carry_forward_transfers_source
    ON accounting_carry_forward_transfers (source_period_id);
