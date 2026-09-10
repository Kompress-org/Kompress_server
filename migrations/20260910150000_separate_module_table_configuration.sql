ALTER TABLE table_storage_bindings ADD COLUMN defaults JSONB;
ALTER TABLE table_definition_columns ADD COLUMN module_display_name_override TEXT;
ALTER TABLE table_definition_columns ADD COLUMN module_required_override BOOLEAN;
ALTER TABLE table_definitions ADD COLUMN module_row_display_columns_override TEXT[];

UPDATE table_definition_columns column_meta
SET module_display_name_override = CASE
        WHEN column_meta.display_name <> declared.column_spec->>'display_name' THEN column_meta.display_name
    END,
    module_required_override = CASE
        WHEN COALESCE((rule.config->>'required')::boolean, (configured.column_spec->>'required')::boolean, FALSE)
            <> (declared.column_spec->>'required')::boolean
        THEN COALESCE((rule.config->>'required')::boolean, (configured.column_spec->>'required')::boolean, FALSE)
    END
FROM table_storage_bindings binding
JOIN table_definitions definition ON definition.id = binding.table_definition_id
CROSS JOIN LATERAL jsonb_array_elements(binding.storage->'columns') AS declared(column_spec)
CROSS JOIN LATERAL jsonb_array_elements(definition.columns) AS configured(column_spec)
LEFT JOIN table_validation_rules rule
  ON rule.table_def_id = binding.table_definition_id AND rule.data_key = declared.column_spec->>'physical_name'
WHERE column_meta.table_definition_id = binding.table_definition_id
  AND binding.storage->>'row_writes' = 'catalog'
  AND column_meta.physical_name = declared.column_spec->>'physical_name'
  AND column_meta.display_name = configured.column_spec->>'name';

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM table_storage_bindings binding
        CROSS JOIN LATERAL jsonb_array_elements(binding.storage->'columns') AS declared(column_spec)
        JOIN table_validation_rules rule
          ON rule.table_def_id = binding.table_definition_id AND rule.data_key = declared.column_spec->>'physical_name'
        WHERE binding.storage->>'row_writes' = 'catalog'
          AND (declared.column_spec->>'required')::boolean
          AND NOT (rule.config->>'required')::boolean
          AND (rule.locked OR COALESCE((rule.config->>'locked')::boolean, FALSE))
    ) THEN
        RAISE EXCEPTION 'Module configuration migration blocked: locked optional validation conflicts with required storage';
    END IF;
END;
$$;

UPDATE table_validation_rules rule
SET config = jsonb_set(rule.config, '{required}', 'true'::jsonb), updated_at = now()
FROM table_storage_bindings binding
CROSS JOIN LATERAL jsonb_array_elements(binding.storage->'columns') AS declared(column_spec)
WHERE rule.table_def_id = binding.table_definition_id AND rule.data_key = declared.column_spec->>'physical_name'
  AND binding.storage->>'row_writes' = 'catalog' AND (declared.column_spec->>'required')::boolean
  AND NOT (rule.config->>'required')::boolean;

UPDATE table_definitions definition
SET columns = (
    SELECT jsonb_agg(jsonb_set(configured.column_spec, '{required}', to_jsonb(
        (declared.column_spec->>'required')::boolean
        OR COALESCE((rule.config->>'required')::boolean, (configured.column_spec->>'required')::boolean, FALSE)
    )) ORDER BY configured.position)
    FROM jsonb_array_elements(definition.columns) WITH ORDINALITY AS configured(column_spec, position)
    JOIN table_definition_columns column_meta
      ON column_meta.table_definition_id = definition.id AND column_meta.display_name = configured.column_spec->>'name'
    JOIN LATERAL jsonb_array_elements(binding.storage->'columns') AS declared(column_spec)
      ON declared.column_spec->>'physical_name' = column_meta.physical_name
    LEFT JOIN table_validation_rules rule ON rule.table_def_id = definition.id AND rule.data_key = column_meta.physical_name
)
FROM table_storage_bindings binding
WHERE binding.table_definition_id = definition.id AND binding.storage->>'row_writes' = 'catalog'
  AND jsonb_array_length(definition.columns) > 0;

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
