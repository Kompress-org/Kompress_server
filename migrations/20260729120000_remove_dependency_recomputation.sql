DROP INDEX IF EXISTS idx_table_scripts_derived;

ALTER TABLE table_scripts
DROP COLUMN IF EXISTS recompute_on_dependency_change;

UPDATE table_definitions
SET columns = (
    SELECT jsonb_agg(column_definition - 'recompute_on_dependency_change')
    FROM jsonb_array_elements(columns) AS column_definition
)
WHERE columns @? '$[*].recompute_on_dependency_change';
