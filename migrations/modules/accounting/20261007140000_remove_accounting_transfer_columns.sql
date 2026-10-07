-- The ACCOUNTING_TRANSFER column type is removed; years open from carry-forward
-- rules instead. Its twelve connectors stay as ordinary columns with their
-- names and data, only their declared types become plain: periods were BIGINT,
-- amounts NUMERIC, accounts and currencies TEXT, so storage is unchanged.
UPDATE table_definition_columns
SET field_type = CASE lower(field_type)
        WHEN 'accounting_transfer_source_period' THEN 'bigint'
        WHEN 'accounting_transfer_target_period' THEN 'bigint'
        WHEN 'accounting_transfer_source_number' THEN 'numeric'
        WHEN 'accounting_transfer_target_number' THEN 'numeric'
        ELSE 'text'
    END
WHERE lower(field_type) LIKE 'accounting\_transfer\_%';

UPDATE table_definitions definition
SET columns = (
    SELECT jsonb_agg(
        CASE
            WHEN lower(item.value->>'field_type') LIKE 'accounting\_transfer\_%' THEN
                jsonb_set(item.value, '{field_type}', to_jsonb(CASE lower(item.value->>'field_type')
                    WHEN 'accounting_transfer_source_period' THEN 'bigint'
                    WHEN 'accounting_transfer_target_period' THEN 'bigint'
                    WHEN 'accounting_transfer_source_number' THEN 'numeric'
                    WHEN 'accounting_transfer_target_number' THEN 'numeric'
                    ELSE 'text'
                END))
            ELSE item.value
        END
        ORDER BY item.position)
    FROM jsonb_array_elements(definition.columns) WITH ORDINALITY AS item(value, position)
)
WHERE EXISTS (
    SELECT 1 FROM jsonb_array_elements(definition.columns) AS item(value)
    WHERE lower(item.value->>'field_type') LIKE 'accounting\_transfer\_%'
);

UPDATE table_scripts
SET target_column_type = CASE lower(target_column_type)
        WHEN 'accounting_transfer_source_period' THEN 'bigint'
        WHEN 'accounting_transfer_target_period' THEN 'bigint'
        WHEN 'accounting_transfer_source_number' THEN 'numeric'
        WHEN 'accounting_transfer_target_number' THEN 'numeric'
        ELSE 'text'
    END
WHERE lower(target_column_type) LIKE 'accounting\_transfer\_%';

DROP TABLE table_accounting_transfer_definitions;
