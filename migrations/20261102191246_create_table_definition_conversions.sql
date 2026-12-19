-- Each declared rate is an independent COPIED link to the accepted quote.
-- A lifecycle owner is resolved after every table in the blueprint exists.
CREATE TABLE table_definition_rates (
    rate_column_id BIGINT PRIMARY KEY REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    target_currency TEXT NOT NULL,
    source_currency TEXT,
    source_currency_column_id BIGINT REFERENCES table_definition_columns(id),
    source_currency_field TEXT,
    date_column_id BIGINT REFERENCES table_definition_columns(id),
    owner_rate_column_id BIGINT REFERENCES table_definition_rates(rate_column_id),
    owner_rate_name TEXT
);

CREATE INDEX idx_table_definition_rates_date ON table_definition_rates (date_column_id);
CREATE INDEX idx_table_definition_rates_owner ON table_definition_rates (owner_rate_column_id);

-- Only the result and proof belong to an individual amount.
CREATE TABLE table_definition_conversions (
    amount_column_id BIGINT PRIMARY KEY REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    converted_column_id BIGINT NOT NULL UNIQUE REFERENCES table_definition_columns(id),
    link_column_id BIGINT NOT NULL UNIQUE REFERENCES table_definition_columns(id),
    rate_column_id BIGINT NOT NULL REFERENCES table_definition_rates(rate_column_id)
);

CREATE INDEX idx_table_definition_conversions_rate ON table_definition_conversions (rate_column_id);
