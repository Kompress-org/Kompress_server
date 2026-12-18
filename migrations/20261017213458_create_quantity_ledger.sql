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

ALTER TABLE quantity_ledger_contributions
ADD COLUMN entry_id BIGINT REFERENCES quantity_ledger(id) ON DELETE RESTRICT;

-- Check the stream head once at the transaction boundary. A reversal may
-- temporarily overdraw a column before the replacement is posted.
CREATE FUNCTION check_quantity_ledger_balance()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    policy JSONB;
BEGIN
    IF EXISTS (
        SELECT 1 FROM quantity_ledger
        WHERE schema_id = NEW.schema_id AND name = NEW.name AND id > NEW.id
    ) THEN
        RETURN NULL;
    END IF;

    -- Serialize with the definition editor's FOR UPDATE and negative balance scan.
    SELECT lifecycle_policy INTO policy
    FROM table_definitions
    WHERE schema_id = NEW.schema_id AND id = split_part(NEW.name, ':', 2)::bigint
    FOR SHARE;

    IF (policy->'nonnegative_ledger_columns') ? split_part(NEW.name, ':', 4) THEN
        RAISE EXCEPTION 'kompress_negative_column_balance'
            USING ERRCODE = '23514', CONSTRAINT = 'quantity_ledger_nonnegative';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER quantity_ledger_nonnegative
AFTER INSERT ON quantity_ledger DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW WHEN (NEW.balance < 0 AND NEW.name ~ '^column:[0-9]+:[0-9]+:[^:]+$')
EXECUTE FUNCTION check_quantity_ledger_balance();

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
