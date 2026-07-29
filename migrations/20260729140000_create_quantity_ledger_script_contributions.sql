ALTER TABLE script_dependencies
DROP CONSTRAINT script_dependencies_dependency_type_check;

ALTER TABLE script_dependencies
ADD CONSTRAINT script_dependencies_dependency_type_check
CHECK (dependency_type IN ('column_access', 'related_aggregate', 'quantity_effect'));

CREATE TABLE quantity_ledger_script_contributions (
    source_table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    source_row_id BIGINT NOT NULL,
    script_id BIGINT NOT NULL REFERENCES table_scripts(id) ON DELETE CASCADE,
    effect_index INTEGER NOT NULL,
    target_table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    target_row_id BIGINT NOT NULL,
    target_physical_column TEXT NOT NULL,
    quantity_type SMALLINT NOT NULL,
    unit TEXT NOT NULL,
    signed_amount NUMERIC NOT NULL,
    PRIMARY KEY (source_table_definition_id, source_row_id, script_id, effect_index)
);

CREATE INDEX quantity_ledger_script_contributions_target
ON quantity_ledger_script_contributions (
    target_table_definition_id,
    target_row_id,
    target_physical_column
);
