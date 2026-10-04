ALTER TABLE single_entry_obligations ADD COLUMN statement_item INTEGER NOT NULL DEFAULT 0;
ALTER TABLE single_entry_obligations ADD COLUMN opening_period_id BIGINT;
ALTER TABLE single_entry_obligations ADD FOREIGN KEY (schema_id, opening_period_id) REFERENCES single_entry_periods(schema_id, id);

CREATE TABLE single_entry_table_workflows (
    table_id BIGINT PRIMARY KEY REFERENCES table_definitions(id),
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    revision BIGINT NOT NULL,
    definition JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE single_entry_workflow_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    revision BIGINT NOT NULL,
    definition JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (table_id, revision)
);
CREATE TABLE single_entry_workflow_postings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    record_id BIGINT NOT NULL,
    source_revision BIGINT NOT NULL,
    workflow_revision BIGINT NOT NULL,
    input JSONB NOT NULL,
    result JSONB NOT NULL,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (table_id, record_id)
);
CREATE TABLE single_entry_batch_requests (
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    request_key UUID NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    input JSONB NOT NULL,
    result JSONB NOT NULL,
    PRIMARY KEY (schema_id, request_key)
);
CREATE TABLE single_entry_period_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    statements JSONB NOT NULL,
    statement_fingerprint TEXT NOT NULL,
    reason TEXT NOT NULL,
    reopened_by UUID NOT NULL REFERENCES users(id),
    reopened_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, period_id) REFERENCES single_entry_periods(schema_id, id)
);
