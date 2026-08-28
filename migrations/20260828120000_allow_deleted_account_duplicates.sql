DO $$
DECLARE
    account_catalog RECORD;
BEGIN
    FOR account_catalog IN
        SELECT profile.name AS profile_name,
               definition.table_name,
               column_definition.physical_name
        FROM profile_account_definitions account_definition
        JOIN schemas profile ON profile.id = account_definition.schema_id
        JOIN table_definitions definition
          ON definition.id = account_definition.table_definition_id
        JOIN table_definition_columns column_definition
          ON column_definition.id = account_definition.account_column_id
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.%I DROP CONSTRAINT IF EXISTS account_catalog_account_unique',
            account_catalog.profile_name,
            account_catalog.table_name
        );
        EXECUTE format(
            'DROP INDEX IF EXISTS %I.account_catalog_account_unique',
            account_catalog.profile_name
        );
        EXECUTE format(
            'CREATE UNIQUE INDEX account_catalog_account_unique ON %I.%I (%I) WHERE deleted = FALSE',
            account_catalog.profile_name,
            account_catalog.table_name,
            account_catalog.physical_name
        );
    END LOOP;
END
$$;
