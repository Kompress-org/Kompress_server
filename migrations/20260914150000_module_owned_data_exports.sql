ALTER TABLE module_data_grants
    ADD COLUMN providing_module TEXT,
    ADD COLUMN export_name TEXT,
    ADD COLUMN export_version BIGINT;

UPDATE module_data_grants
SET providing_module = 'accounting', export_name = 'period_balances', export_version = 1
WHERE permission = 1;

ALTER TABLE module_data_grants
    ALTER COLUMN providing_module SET NOT NULL,
    ALTER COLUMN export_name SET NOT NULL,
    ALTER COLUMN export_version SET NOT NULL,
    DROP CONSTRAINT module_data_grants_pkey,
    DROP COLUMN permission,
    ADD PRIMARY KEY (schema_id, requesting_module, providing_module, export_name, export_version);
