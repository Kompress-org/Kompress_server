-- A column posting its value into a ledger column of the row one of its
-- table's links points at. A column may post into several ledgers, each link
-- and target pair once. Kept as keys so the database refuses removing a
-- column a posting still needs.
CREATE TABLE table_definition_ledger_postings (
    source_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    link_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    target_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    -- Only for an enum ledger target: the date of each push.
    date_column_id BIGINT REFERENCES table_definition_columns(id),
    -- Quantity ledger targets only: 'add' posts x, 'subtract' posts -x.
    direction TEXT NOT NULL DEFAULT 'add' CHECK (direction IN ('add', 'subtract')),
    same_currency_source BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (source_column_id, link_column_id, target_column_id)
);

CREATE INDEX idx_table_definition_ledger_postings_link
    ON table_definition_ledger_postings (link_column_id);
CREATE INDEX idx_table_definition_ledger_postings_target
    ON table_definition_ledger_postings (target_column_id);
CREATE INDEX idx_table_definition_ledger_postings_date
    ON table_definition_ledger_postings (date_column_id);
