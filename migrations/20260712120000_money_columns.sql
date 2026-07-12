ALTER TABLE table_definitions
ADD COLUMN base_currency TEXT;

ALTER TABLE table_definitions
ADD CONSTRAINT table_definitions_base_currency_format
CHECK (base_currency IS NULL OR base_currency ~ '^[A-Z]{3}$');

ALTER TABLE table_definition_columns
ADD COLUMN immutable BOOLEAN NOT NULL DEFAULT FALSE,
ADD COLUMN rounding TEXT NOT NULL DEFAULT 'none';

ALTER TABLE table_definition_columns
ADD CONSTRAINT table_definition_columns_rounding_check
CHECK (rounding IN ('none', 'half_up')),
ADD CONSTRAINT table_definition_columns_rounding_requires_immutable
CHECK (rounding = 'none' OR immutable);

CREATE OR REPLACE FUNCTION prevent_immutable_column_update()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    column_name TEXT;
BEGIN
    FOREACH column_name IN ARRAY TG_ARGV LOOP
        IF to_jsonb(NEW) -> column_name IS DISTINCT FROM to_jsonb(OLD) -> column_name THEN
            RAISE EXCEPTION 'immutable column % cannot be updated', column_name
                USING ERRCODE = '23000';
        END IF;
    END LOOP;
    RETURN NEW;
END;
$$;

DO $$
DECLARE
    money_column RECORD;
BEGIN
    FOR money_column IN
        SELECT s.name AS schema_name, td.table_name, tdc.physical_name
        FROM table_definition_columns tdc
        JOIN table_definitions td ON td.id = tdc.table_definition_id
        JOIN schemas s ON s.id = td.schema_id
        WHERE LOWER(tdc.field_type) = 'money'
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.%I ALTER COLUMN %I TYPE NUMERIC',
            money_column.schema_name,
            money_column.table_name,
            money_column.physical_name
        );
    END LOOP;
END;
$$;
