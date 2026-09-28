CREATE TABLE sales_quotes (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    revision BIGINT NOT NULL DEFAULT 1,
    number TEXT NOT NULL,
    customer TEXT NOT NULL,
    document BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE sales_orders (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    revision BIGINT NOT NULL DEFAULT 1,
    number TEXT NOT NULL,
    customer TEXT NOT NULL,
    document BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE sales_settings (id INTEGER PRIMARY KEY, revision BIGINT NOT NULL, settings BYTEA NOT NULL);
CREATE TABLE sales_actions (
    operation_id UUID PRIMARY KEY,
    actor UUID NOT NULL,
    request BYTEA NOT NULL,
    result BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE sales_relations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id BIGINT NOT NULL REFERENCES sales_orders(id),
    line_id TEXT NOT NULL,
    kind INTEGER NOT NULL,
    table_id BIGINT NOT NULL,
    row_id BIGINT NOT NULL,
    binding BYTEA NOT NULL,
    UNIQUE (table_id, row_id)
);
CREATE TABLE sales_revisions (
    sale_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    document BYTEA NOT NULL,
    PRIMARY KEY (sale_id, revision)
);
