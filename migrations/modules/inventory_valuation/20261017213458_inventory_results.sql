CREATE TABLE stock_results (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    calculation_id BIGINT NOT NULL REFERENCES stock_calcs(id),
    pool_id BIGINT NOT NULL REFERENCES stock_pools(id),
    event_id BIGINT NOT NULL REFERENCES stock_moves(id),
    previous_result_id BIGINT REFERENCES stock_results(id),
    kind TEXT NOT NULL,
    effective_date DATE,
    effective_instant TIMESTAMPTZ,
    quantity_change NUMERIC NOT NULL,
    acquisition_change NUMERIC NOT NULL,
    carrying_change NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    unit TEXT NOT NULL,
    provisional BOOLEAN NOT NULL,
    source_table_id BIGINT,
    source_row_id BIGINT,
    source_revision BIGINT,
    document_number TEXT NOT NULL,
    reason TEXT NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX inventory_results_event ON stock_results (schema_id, pool_id, event_id, id);
CREATE INDEX inventory_results_calculation ON stock_results (schema_id, calculation_id);

CREATE TRIGGER stock_results_immutable BEFORE UPDATE OR DELETE ON stock_results
FOR EACH STATEMENT EXECUTE FUNCTION prevent_stock_history_mutation();

CREATE TRIGGER stock_results_no_truncate BEFORE TRUNCATE ON stock_results
FOR EACH STATEMENT EXECUTE FUNCTION prevent_stock_history_mutation();

CREATE TABLE result_outputs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    result_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    posting_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE result_uses (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    binding_id BIGINT NOT NULL REFERENCES result_outputs(id),
    result_id BIGINT NOT NULL REFERENCES stock_results(id),
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    record_id BIGINT NOT NULL,
    source_revision BIGINT NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX inventory_result_uses_source ON result_uses (table_id, record_id);
CREATE INDEX inventory_result_uses_result ON result_uses (binding_id, result_id);
