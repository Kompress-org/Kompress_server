-- Add migration script here
CREATE TABLE table_scripts (
    id BIGSERIAL PRIMARY KEY,
    table_definitions_id BIGINT NOT NULL
        CONSTRAINT fk_table_definition
        REFERENCES table_definitions(id),
    target_table TEXT NOT NULL,
    target_column TEXT NOT NULL,
    target_column_type TEXT NOT NULL,
    script TEXT NOT NULL,
    description TEXT,
    display_equation TEXT,
    enforcement TEXT NOT NULL DEFAULT 'strict' CHECK (enforcement IN ('strict', 'overridable')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    UNIQUE(table_definitions_id, target_column)
);

-- Every explicit money ledger decision, including returning to automatic.
-- No entry_id means the stream had not started. A NULL amount releases it.
CREATE TABLE table_row_ledger_decisions (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    target_column TEXT NOT NULL,
    entry_id BIGINT,
    currency TEXT NOT NULL,
    balance NUMERIC NOT NULL,
    manual_amount NUMERIC,
    decided_by UUID,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Presence marks manual intent, even for NULL or a value identical to its source.
-- The typed value lives on the row. Copies retain their independent source pins.
CREATE TABLE table_row_value_overrides (
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    target_column TEXT NOT NULL,
    script_baseline JSONB,
    ledger_decision_id BIGINT REFERENCES table_row_ledger_decisions(id),
    overridden_by UUID,
    overridden_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (table_definition_id, row_id, target_column)
);
