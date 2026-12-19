-- A money column converted on save, and the columns taking part. Kept as keys so
-- the database refuses removing a column another one still depends on.
CREATE TABLE table_definition_conversions (
    amount_column_id BIGINT PRIMARY KEY REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    converted_column_id BIGINT NOT NULL UNIQUE REFERENCES table_definition_columns(id),
    link_column_id BIGINT NOT NULL UNIQUE REFERENCES table_definition_columns(id),
    date_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    selector_amount_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    rate_group TEXT NOT NULL,
    inherit_owner_rate BOOLEAN NOT NULL
);

CREATE INDEX idx_table_definition_conversions_date
    ON table_definition_conversions (date_column_id);
