-- Results of the physical and documentary count (inventarizácia) for a period.
-- A count is immutable; a later count of the same period supersedes it.
CREATE TABLE se_stock_counts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    counted_on DATE NOT NULL,
    document_number TEXT NOT NULL,
    responsible TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, period_id) REFERENCES se_periods(schema_id, id),
    UNIQUE (schema_id, id)
);

CREATE TABLE se_count_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    count_id BIGINT NOT NULL,
    item_id BIGINT NOT NULL,
    book_quantity NUMERIC NOT NULL,
    book_value_accounting NUMERIC NOT NULL,
    counted_quantity NUMERIC NOT NULL,
    counted_value_accounting NUMERIC NOT NULL,
    FOREIGN KEY (schema_id, count_id) REFERENCES se_stock_counts(schema_id, id),
    FOREIGN KEY (schema_id, item_id) REFERENCES se_stock(schema_id, id),
    UNIQUE (count_id, item_id)
);
