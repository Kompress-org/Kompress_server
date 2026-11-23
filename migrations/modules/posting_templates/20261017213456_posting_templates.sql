CREATE TABLE post_templates (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    target_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    active BOOLEAN NOT NULL DEFAULT FALSE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX post_templates_profile ON post_templates (schema_id, target_table_id);

CREATE TABLE post_inputs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES post_templates(id),
    template_version BIGINT NOT NULL DEFAULT 1,
    ordinal INTEGER NOT NULL DEFAULT 0,
    key TEXT NOT NULL,
    label TEXT NOT NULL,
    kind TEXT NOT NULL,
    required BOOLEAN NOT NULL DEFAULT TRUE,
    target_column_id BIGINT REFERENCES table_definition_columns(id),
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX post_inputs_template ON post_inputs (schema_id, template_id);

CREATE TABLE post_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES post_templates(id),
    template_version BIGINT NOT NULL DEFAULT 1,
    ordinal INTEGER NOT NULL DEFAULT 0,
    account TEXT,
    account_input TEXT,
    side TEXT NOT NULL,
    amount_kind TEXT NOT NULL DEFAULT 'rest',
    amount_input TEXT,
    amount_rate NUMERIC,
    amount_script TEXT,
    when_input TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX post_lines_template ON post_lines (schema_id, template_id);

CREATE TABLE post_values (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES post_templates(id),
    template_version BIGINT NOT NULL DEFAULT 1,
    line_id BIGINT REFERENCES post_lines(id),
    line_version BIGINT,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    value TEXT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX post_values_template ON post_values (schema_id, template_id);

-- Private module storage: one row per applied request, so a retried apply
-- returns the original rows instead of booking the document twice.
CREATE TABLE post_runs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES post_templates(id),
    template_version BIGINT NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    idempotency_key UUID NOT NULL,
    request_hash BYTEA NOT NULL,
    response BYTEA,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (actor_id, idempotency_key)
);

CREATE INDEX post_runs_template ON post_runs (schema_id, template_id);
