CREATE TABLE shops (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL UNIQUE REFERENCES schemas(id),
    endpoint TEXT NOT NULL,
    token TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    manifest JSONB NOT NULL,
    -- ISO code of the currency the shop's `*_cents` fields count in.
    currency TEXT NOT NULL,
    cursor TEXT NOT NULL DEFAULT '0.0',
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE shop_links (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    resource TEXT NOT NULL,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1
);
CREATE TABLE shop_syncs (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    resource TEXT NOT NULL,
    shop_key TEXT NOT NULL,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    row_id BIGINT,
    shop_revision BIGINT NOT NULL DEFAULT 0,
    baseline JSONB,
    -- A local-only edit can be up to date for publishing without having
    -- shared that revision with the shop.
    erp_revision BIGINT,
    shared_revision BIGINT,
    UNIQUE (schema_id, resource, shop_key),
    UNIQUE (schema_id, table_id, row_id)
);
-- A stock movement and a product update can describe the same product
-- version at different ledger positions. Keep the identity of each exchange.
CREATE TABLE eshop_ledger_positions (
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    row_id BIGINT NOT NULL,
    resource TEXT NOT NULL,
    shop_key TEXT NOT NULL,
    shop_revision BIGINT NOT NULL,
    record_version BIGINT,
    ledger_entry_ids JSONB NOT NULL,
    PRIMARY KEY (schema_id, table_id, row_id, resource, shop_key, shop_revision)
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
    conflict_fields JSONB,
    CONSTRAINT eshop_inbox_record UNIQUE (schema_id, resource, shop_key)
);
CREATE TABLE eshop_outbox (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    row_id BIGINT NOT NULL,
    resource TEXT NOT NULL,
    actor_id UUID,
    state TEXT NOT NULL DEFAULT 'pending',
    request_id UUID,
    payload JSONB,
    erp_revision BIGINT,
    record_version BIGINT,
    ledger_entry_ids JSONB,
    explanation TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, table_id, row_id)
);
CREATE INDEX eshop_outbox_pending ON eshop_outbox (schema_id, id) WHERE state = 'pending';

CREATE TABLE eshop_actions (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    shop_key TEXT NOT NULL,
    request_id UUID NOT NULL UNIQUE,
    operation TEXT NOT NULL,
    expected_version BIGINT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending'
);
CREATE UNIQUE INDEX eshop_action_pending ON eshop_actions(schema_id, shop_key) WHERE state = 'pending';

CREATE UNIQUE INDEX eshop_binding_resource ON shop_links (schema_id, resource) WHERE NOT deleted;
CREATE UNIQUE INDEX eshop_binding_table ON shop_links (schema_id, table_id) WHERE NOT deleted;

-- One shop field read from and written to one ERP column. `conversion` is
-- direct, cents or record_link. A column used by a live row cannot be
-- removed; removing a column takes its deleted rows along.
CREATE TABLE shop_fields (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    binding_id BIGINT NOT NULL REFERENCES shop_links(id),
    binding_version BIGINT NOT NULL DEFAULT 1,
    field TEXT NOT NULL,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    conversion TEXT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX eshop_binding_field_name ON shop_fields (binding_id, field) WHERE NOT deleted;
CREATE UNIQUE INDEX eshop_binding_field_column ON shop_fields (binding_id, column_id) WHERE NOT deleted;
