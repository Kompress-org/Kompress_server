CREATE TABLE price_rules (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    selection_strategy TEXT NOT NULL DEFAULT 'customer_then_quantity',
    missing_price TEXT NOT NULL DEFAULT 'allow_manual',
    manual_price TEXT NOT NULL DEFAULT 'allowed',
    require_manual_reason BOOLEAN NOT NULL DEFAULT FALSE,
    rounding TEXT NOT NULL DEFAULT 'none',
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX pricing_policies_profile ON price_rules (schema_id);

CREATE TABLE sources (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    entry_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    list_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    item_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    customer_column_id BIGINT REFERENCES table_definition_columns(id),
    quantity_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    price_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    valid_from_column_id BIGINT REFERENCES table_definition_columns(id),
    valid_until_column_id BIGINT REFERENCES table_definition_columns(id),
    assignment_table_id BIGINT REFERENCES table_definitions(id),
    assignment_customer_column_id BIGINT REFERENCES table_definition_columns(id),
    assignment_list_column_id BIGINT REFERENCES table_definition_columns(id),
    assignment_from_column_id BIGINT REFERENCES table_definition_columns(id),
    assignment_until_column_id BIGINT REFERENCES table_definition_columns(id),
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX pricing_sources_profile ON sources (schema_id, entry_table_id);

CREATE TABLE price_lists (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    source_id BIGINT NOT NULL REFERENCES sources(id),
    source_version BIGINT NOT NULL DEFAULT 1,
    publication TEXT NOT NULL DEFAULT 'draft',
    valid_from DATE,
    valid_until DATE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX price_lists_profile ON price_lists (schema_id, source_id);

CREATE TABLE price_links (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    source_id BIGINT NOT NULL REFERENCES sources(id),
    source_version BIGINT NOT NULL DEFAULT 1,
    policy_id BIGINT NOT NULL REFERENCES price_rules(id),
    policy_version BIGINT NOT NULL DEFAULT 1,
    default_list_id BIGINT REFERENCES price_lists(id),
    default_list_version BIGINT,
    sale_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    item_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    customer_link_column_id BIGINT REFERENCES table_definition_columns(id),
    customer_column_id BIGINT REFERENCES table_definition_columns(id),
    quantity_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    date_link_column_id BIGINT REFERENCES table_definition_columns(id),
    date_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    price_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX pricing_bindings_sale ON price_links (schema_id, sale_table_id, price_column_id);

CREATE TABLE list_versions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    list_id BIGINT NOT NULL REFERENCES price_lists(id),
    revision BIGINT NOT NULL,
    list_name TEXT NOT NULL,
    valid_from DATE,
    valid_until DATE,
    currency TEXT NOT NULL,
    snapshot JSONB NOT NULL,
    fingerprint TEXT NOT NULL,
    published_by UUID NOT NULL REFERENCES users(id),
    withdrawn_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX pricing_list_revisions_lookup ON list_versions (schema_id, list_id, revision DESC);

CREATE TABLE price_choices (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES price_links(id),
    sale_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    sale_row_id BIGINT NOT NULL,
    sale_revision BIGINT NOT NULL,
    list_revision_id BIGINT REFERENCES list_versions(id),
    origin TEXT NOT NULL,
    suggested_amount NUMERIC,
    accepted_amount NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    reason TEXT,
    evidence JSONB NOT NULL,
    selected_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX pricing_decisions_sale ON price_choices (schema_id, sale_table_id, sale_row_id, sale_revision DESC);
