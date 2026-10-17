CREATE TABLE posting_templates (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    target_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    active BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX posting_templates_profile ON posting_templates (schema_id, target_table_id);

CREATE TABLE posting_template_inputs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES posting_templates(id),
    template_version BIGINT NOT NULL DEFAULT 1,
    ordinal INTEGER NOT NULL DEFAULT 0,
    key TEXT NOT NULL,
    label TEXT NOT NULL,
    kind TEXT NOT NULL,
    required BOOLEAN NOT NULL DEFAULT TRUE,
    target_column_id BIGINT REFERENCES table_definition_columns(id)
);

CREATE INDEX posting_template_inputs_template ON posting_template_inputs (schema_id, template_id);

CREATE TABLE posting_template_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES posting_templates(id),
    template_version BIGINT NOT NULL DEFAULT 1,
    ordinal INTEGER NOT NULL DEFAULT 0,
    account TEXT,
    account_input TEXT,
    side TEXT NOT NULL,
    amount TEXT,
    when_input TEXT
);

CREATE INDEX posting_template_lines_template ON posting_template_lines (schema_id, template_id);

CREATE TABLE posting_template_values (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES posting_templates(id),
    template_version BIGINT NOT NULL DEFAULT 1,
    line_id BIGINT REFERENCES posting_template_lines(id),
    line_version BIGINT,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    value TEXT NOT NULL
);

CREATE INDEX posting_template_values_template ON posting_template_values (schema_id, template_id);

-- Private module storage: one row per applied request, so a retried apply
-- returns the original rows instead of booking the document twice.
CREATE TABLE posting_template_applications (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_id BIGINT NOT NULL REFERENCES posting_templates(id),
    template_version BIGINT NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    idempotency_key UUID NOT NULL,
    request_hash BYTEA NOT NULL,
    response BYTEA,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (actor_id, idempotency_key)
);

CREATE INDEX posting_template_applications_template ON posting_template_applications (schema_id, template_id);
