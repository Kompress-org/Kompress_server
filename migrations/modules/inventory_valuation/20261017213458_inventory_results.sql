CREATE TABLE inventory_results (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    calculation_id BIGINT NOT NULL REFERENCES inventory_calculations(id),
    pool_id BIGINT NOT NULL REFERENCES inventory_pools(id),
    event_id BIGINT NOT NULL REFERENCES inventory_events(id),
    previous_result_id BIGINT REFERENCES inventory_results(id),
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

CREATE INDEX inventory_results_event ON inventory_results (schema_id, pool_id, event_id, id);
CREATE INDEX inventory_results_calculation ON inventory_results (schema_id, calculation_id);

CREATE TABLE inventory_result_bindings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    result_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    posting_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id)
);

CREATE TABLE inventory_result_uses (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    binding_id BIGINT NOT NULL REFERENCES inventory_result_bindings(id),
    result_id BIGINT NOT NULL REFERENCES inventory_results(id),
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    record_id BIGINT NOT NULL,
    source_revision BIGINT NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX inventory_result_uses_source ON inventory_result_uses (table_id, record_id);
CREATE INDEX inventory_result_uses_result ON inventory_result_uses (binding_id, result_id);
