WITH preserved AS (
    UPDATE table_definition_columns column_meta
    SET module_display_name_override = column_meta.display_name
    FROM table_storage_bindings binding
    CROSS JOIN LATERAL jsonb_array_elements(binding.defaults->'columns') AS declared(column_default)
    WHERE column_meta.table_definition_id = binding.table_definition_id
      AND binding.storage->>'row_writes' = 'module'
      AND column_meta.physical_name = declared.column_default->>'physical_name'
      AND column_meta.module_display_name_override IS NULL
      AND column_meta.display_name <> declared.column_default->>'display_name'
    RETURNING column_meta.table_definition_id
)
UPDATE table_definitions definition
SET columns = definition.columns
WHERE definition.id IN (SELECT table_definition_id FROM preserved);
