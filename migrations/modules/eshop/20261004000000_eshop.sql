CREATE TABLE eshop_connections (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL UNIQUE REFERENCES schemas(id),
    endpoint TEXT NOT NULL,
    token TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    manifest JSONB NOT NULL,
    cursor BIGINT NOT NULL DEFAULT 0,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE eshop_bindings (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    resource TEXT NOT NULL,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    fields JSONB NOT NULL,
    row_revision BIGINT NOT NULL DEFAULT 1,
    UNIQUE (schema_id, resource),
    UNIQUE (schema_id, table_id)
);
CREATE TABLE eshop_records (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    resource TEXT NOT NULL,
    shop_key TEXT NOT NULL,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    row_id BIGINT,
    shop_revision BIGINT NOT NULL DEFAULT 0,
    baseline JSONB,
    erp_revision BIGINT,
    UNIQUE (schema_id, resource, shop_key),
    UNIQUE (schema_id, table_id, row_id)
);
CREATE TABLE eshop_inbox (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    shop_revision BIGINT NOT NULL,
    resource TEXT NOT NULL,
    shop_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    request_id UUID NOT NULL,
    actor_id UUID,
    state TEXT NOT NULL DEFAULT 'pending',
    explanation TEXT,
    row_id BIGINT,
    planned_data JSONB,
    expected_revision BIGINT,
    UNIQUE (schema_id, shop_revision)
);
CREATE TABLE eshop_publications (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    resource TEXT NOT NULL,
    row_id BIGINT NOT NULL,
    request_id UUID NOT NULL UNIQUE,
    payload JSONB NOT NULL,
    erp_revision BIGINT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX eshop_publication_pending ON eshop_publications(schema_id, resource, row_id) WHERE state = 'pending';
CREATE TABLE eshop_actions (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    shop_key TEXT NOT NULL,
    request_id UUID NOT NULL UNIQUE,
    operation TEXT NOT NULL,
    payload JSONB NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending'
);
CREATE UNIQUE INDEX eshop_action_pending ON eshop_actions(schema_id, shop_key) WHERE state = 'pending';
