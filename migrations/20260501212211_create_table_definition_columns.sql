CREATE TABLE table_definition_columns (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    physical_name TEXT NOT NULL,
    display_name TEXT NOT NULL,
    field_type TEXT NOT NULL,
    immutable BOOLEAN NOT NULL DEFAULT FALSE,
    rounding TEXT NOT NULL DEFAULT 'none',
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (table_definition_id, ordinal),
    UNIQUE (table_definition_id, physical_name),
    UNIQUE (table_definition_id, display_name)
);

CREATE INDEX idx_table_definition_columns_table_definition_id
    ON table_definition_columns (table_definition_id);

CREATE FUNCTION prevent_immutable_column_update()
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
