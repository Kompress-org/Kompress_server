-- A new financial year opens from rules of the form `value -> account`.
-- The value shape per kind is checked in Rust when rules are read and written.
CREATE TABLE accounting_carry_forward_rules (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    target_period_id BIGINT NOT NULL REFERENCES accounting_periods(id) ON DELETE CASCADE,
    FOREIGN KEY (schema_id, target_period_id) REFERENCES accounting_periods(schema_id, id) ON DELETE CASCADE,
    value_kind TEXT NOT NULL,
    source_account_segments TEXT[],
    manual_amount NUMERIC,
    manual_quantity NUMERIC,
    target_account_segments TEXT[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_by_user_id UUID NOT NULL REFERENCES users(id)
);

CREATE INDEX accounting_carry_forward_rules_period
    ON accounting_carry_forward_rules (target_period_id);
