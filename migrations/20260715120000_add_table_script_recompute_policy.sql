ALTER TABLE table_scripts
ADD COLUMN recompute_on_dependency_change BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX idx_table_scripts_derived
ON table_scripts (table_definitions_id)
WHERE recompute_on_dependency_change = TRUE;
