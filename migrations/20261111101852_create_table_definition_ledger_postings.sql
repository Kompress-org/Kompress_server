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
    PRIMARY KEY (source_column_id, link_column_id, target_column_id)
);

CREATE INDEX idx_table_definition_ledger_postings_link
    ON table_definition_ledger_postings (link_column_id);
CREATE INDEX idx_table_definition_ledger_postings_target
    ON table_definition_ledger_postings (target_column_id);
CREATE INDEX idx_table_definition_ledger_postings_date
    ON table_definition_ledger_postings (date_column_id);

-- An unresolved source contributes no number. Remember every affected balance,
-- including the first contribution to an otherwise untouched ledger.
CREATE TABLE pending_ledger_inputs (
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    source_row_id BIGINT NOT NULL,
    source_column TEXT NOT NULL,
    target_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    target_row_id BIGINT NOT NULL,
    target_column TEXT NOT NULL,
    PRIMARY KEY (source_table_id, source_row_id, source_column, target_table_id, target_row_id, target_column)
);

CREATE INDEX pending_ledger_inputs_target ON pending_ledger_inputs (target_table_id, target_row_id);
