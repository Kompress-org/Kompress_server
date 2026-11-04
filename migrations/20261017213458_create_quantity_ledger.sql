CREATE TABLE quantity_ledger (
    id BIGSERIAL PRIMARY KEY,
    corrects_entry_id BIGINT REFERENCES quantity_ledger(id) ON DELETE RESTRICT,
    source_table_definition_id BIGINT,
    source_row_id BIGINT,
    source_row_revision BIGINT,
    source_script_id BIGINT,
    source_effect_index INTEGER,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    quantity_type INTEGER NOT NULL,
    unit TEXT NOT NULL,
    subtracted_amount NUMERIC,
    added_amount NUMERIC,
    balance NUMERIC NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX quantity_ledger_name_latest ON quantity_ledger (schema_id, name, id DESC);

CREATE INDEX quantity_ledger_source ON quantity_ledger (schema_id, source_table_definition_id, source_row_id);

ALTER TABLE quantity_ledger_script_contributions
ADD COLUMN entry_id BIGINT REFERENCES quantity_ledger(id) ON DELETE RESTRICT;

CREATE FUNCTION prevent_quantity_ledger_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Quantity ledger entries cannot be updated or deleted'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER quantity_ledger_no_update_or_delete BEFORE UPDATE OR DELETE ON quantity_ledger
FOR EACH STATEMENT EXECUTE FUNCTION prevent_quantity_ledger_mutation();

CREATE FUNCTION prevent_quantity_ledger_truncation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Quantity ledger cannot be truncated'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER quantity_ledger_no_truncate BEFORE TRUNCATE ON quantity_ledger
FOR EACH STATEMENT EXECUTE FUNCTION prevent_quantity_ledger_truncation();
