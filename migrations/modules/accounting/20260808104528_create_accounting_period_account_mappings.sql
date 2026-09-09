CREATE TABLE accounting_period_account_mappings (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    FOREIGN KEY (schema_id, target_period_id) REFERENCES accounting_periods(schema_id, id) ON DELETE CASCADE,
    target_period_id BIGINT NOT NULL
        REFERENCES accounting_periods(id) ON DELETE CASCADE,
    source_account_segments TEXT[] NOT NULL,
    target_account_segments TEXT[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_by_user_id UUID NOT NULL REFERENCES users(id),
    PRIMARY KEY (target_period_id, target_account_segments),
    UNIQUE (target_period_id, source_account_segments),
    CHECK (cardinality(source_account_segments) > 0),
    CHECK (cardinality(target_account_segments) > 0)
);
