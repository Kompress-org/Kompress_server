ALTER TABLE table_storage_bindings ADD COLUMN defaults JSONB;
ALTER TABLE table_definition_columns ADD COLUMN module_display_name_override TEXT;
ALTER TABLE table_definition_columns ADD COLUMN module_required_override BOOLEAN;
ALTER TABLE table_definitions ADD COLUMN module_row_display_columns_override TEXT[];

UPDATE table_definition_columns column_meta
SET module_display_name_override = CASE
        WHEN column_meta.display_name <> declared.column_spec->>'display_name' THEN column_meta.display_name
    END,
    module_required_override = CASE
        WHEN (configured.column_spec->>'required')::boolean <> (declared.column_spec->>'required')::boolean
        THEN (configured.column_spec->>'required')::boolean
    END
FROM table_storage_bindings binding
JOIN table_definitions definition ON definition.id = binding.table_definition_id
CROSS JOIN LATERAL jsonb_array_elements(binding.storage->'columns') AS declared(column_spec)
CROSS JOIN LATERAL jsonb_array_elements(definition.columns) AS configured(column_spec)
WHERE column_meta.table_definition_id = binding.table_definition_id
  AND binding.storage->>'row_writes' = 'catalog'
  AND column_meta.physical_name = declared.column_spec->>'physical_name'
  AND column_meta.display_name = configured.column_spec->>'name';

UPDATE table_storage_bindings binding
SET defaults = jsonb_build_object(
    'columns', COALESCE((
        SELECT jsonb_agg(jsonb_build_object(
            'physical_name', column_spec->'physical_name',
            'display_name', column_spec->'display_name',
            'required', column_spec->'required'
        ) ORDER BY position)
        FROM jsonb_array_elements(binding.storage->'columns') WITH ORDINALITY AS declared(column_spec, position)
    ), '[]'::jsonb),
    'row_display_columns', COALESCE((
        SELECT jsonb_agg(CASE WHEN alias = 'id' THEN 'id' ELSE column_meta.physical_name END ORDER BY position)
        FROM table_definitions definition
        CROSS JOIN LATERAL unnest(definition.row_display_columns) WITH ORDINALITY AS display(alias, position)
        LEFT JOIN table_definition_columns column_meta
          ON column_meta.table_definition_id = definition.id AND column_meta.display_name = alias
        WHERE definition.id = binding.table_definition_id
    ), '[]'::jsonb)
);

-- Previous registrations did not save module row-label defaults, so preserve
-- existing profiles' selections rather than guessing which ones were customized.
UPDATE table_definitions definition
SET module_row_display_columns_override = ARRAY(
    SELECT jsonb_array_elements_text(binding.defaults->'row_display_columns')
)
FROM table_storage_bindings binding
WHERE binding.table_definition_id = definition.id AND binding.storage->>'row_writes' = 'catalog';

UPDATE table_storage_bindings binding
SET storage = jsonb_set(storage, '{columns}', COALESCE((
    SELECT jsonb_agg((column_spec - 'display_name' - 'required') || jsonb_build_object(
        'not_null', column_spec->'required'
    ) ORDER BY position)
    FROM jsonb_array_elements(binding.storage->'columns') WITH ORDINALITY AS declared(column_spec, position)
), '[]'::jsonb));

ALTER TABLE table_storage_bindings ALTER COLUMN defaults SET NOT NULL;
