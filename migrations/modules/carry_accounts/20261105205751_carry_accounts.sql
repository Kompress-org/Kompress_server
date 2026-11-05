CREATE TABLE carry_account_settings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    target_period_id BIGINT NOT NULL REFERENCES periods(id),
    closing_account BIGINT NOT NULL,
    opening_account BIGINT NOT NULL,
    root_level INTEGER NOT NULL,
    allow_partial_roots BOOLEAN NOT NULL DEFAULT FALSE,
    conversion_rate NUMERIC,
    conversion_reason TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE carry_account_rules (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    settings_id BIGINT NOT NULL REFERENCES carry_account_settings(id),
    source_root TEXT NOT NULL,
    target_root TEXT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE carry_account_closing_rules (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    settings_id BIGINT NOT NULL REFERENCES carry_account_settings(id),
    account_number TEXT,
    account_type TEXT,
    action TEXT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE carry_account_runs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    source_schema_id BIGINT NOT NULL REFERENCES schemas(id),
    target_period_id BIGINT NOT NULL REFERENCES periods(id),
    source_period_id BIGINT NOT NULL REFERENCES periods(id),
    settings_snapshot JSONB NOT NULL,
    preview_snapshot JSONB NOT NULL,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reversed_at TIMESTAMPTZ
);
CREATE TABLE carry_account_rows (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES carry_account_runs(id),
    root TEXT NOT NULL,
    evidence JSONB NOT NULL,
    closing_journal_id BIGINT,
    opening_journal_id BIGINT,
    closing_reversal_id BIGINT,
    opening_reversal_id BIGINT
);
CREATE INDEX carry_account_runs_source ON carry_account_runs(source_period_id);
CREATE INDEX carry_account_runs_target ON carry_account_runs(target_period_id);
