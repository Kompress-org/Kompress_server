CREATE TABLE quantity_ledger_contributions (
    source_table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    source_row_id BIGINT NOT NULL,
    -- Who posts it: a script, or a column's ledger posting (by the source
    -- column). Exactly one of the two.
    script_id BIGINT REFERENCES table_scripts(id) ON DELETE CASCADE,
    posting_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    effect_index INTEGER NOT NULL,
    target_table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    target_row_id BIGINT NOT NULL,
    target_physical_column TEXT NOT NULL,
    quantity_type SMALLINT NOT NULL,
    unit TEXT NOT NULL,
    signed_amount NUMERIC NOT NULL,
    CHECK (num_nonnulls(script_id, posting_column_id) = 1),
    CONSTRAINT quantity_ledger_contributions_key UNIQUE NULLS NOT DISTINCT
        (source_table_definition_id, source_row_id, script_id, posting_column_id, effect_index)
);

CREATE INDEX quantity_ledger_contributions_target
ON quantity_ledger_contributions (
    target_table_definition_id,
    target_row_id,
    target_physical_column
);
