-- Add migration script here
CREATE TABLE table_posting_scripts (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id),
    trigger_kind TEXT NOT NULL CHECK (trigger_kind = 'after_insert'),
    version INTEGER NOT NULL CHECK (version > 0),
    script TEXT NOT NULL,
    description TEXT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (table_definition_id, trigger_kind, version)
);

CREATE UNIQUE INDEX table_posting_scripts_one_active_trigger
    ON table_posting_scripts (table_definition_id, trigger_kind)
    WHERE active = TRUE;

CREATE FUNCTION enforce_journal_entry_permanent_lock()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.locked_at IS NOT NULL OR NEW.locked_by_user_id IS NOT NULL THEN
            RAISE EXCEPTION 'A journal must be locked through an explicit lock operation after creation'
                USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;

    IF TG_OP = 'DELETE' THEN
        IF OLD.locked_at IS NOT NULL THEN
            RAISE EXCEPTION 'Journal % is permanently locked', OLD.id
                USING ERRCODE = '55000';
        END IF;
        RETURN OLD;
    END IF;

    IF OLD.locked_at IS NOT NULL THEN
        RAISE EXCEPTION 'Journal % is permanently locked', OLD.id
            USING ERRCODE = '55000';
    END IF;

    IF NEW.locked_at IS NOT NULL THEN
        IF NEW.locked_by_user_id IS NULL THEN
            RAISE EXCEPTION 'Journal % lock requires the locking user', OLD.id
                USING ERRCODE = '55000';
        END IF;
        IF NEW.total_debit <> NEW.total_credit THEN
            RAISE EXCEPTION 'Journal % must be balanced before it can be locked', OLD.id
                USING ERRCODE = '55000';
        END IF;
        IF ROW(
            NEW.id,
            NEW.journal_name,
            NEW.currency,
            NEW.description,
            NEW.total_debit,
            NEW.total_credit,
            NEW.active_line_count,
            NEW.created_at
        ) IS DISTINCT FROM ROW(
            OLD.id,
            OLD.journal_name,
            OLD.currency,
            OLD.description,
            OLD.total_debit,
            OLD.total_credit,
            OLD.active_line_count,
            OLD.created_at
        ) THEN
            RAISE EXCEPTION 'Journal % cannot be changed while it is being locked', OLD.id
                USING ERRCODE = '55000';
        END IF;
    END IF;

    RETURN NEW;
END;
$$;

CREATE FUNCTION enforce_journal_line_mutable()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    locked_journal_id BIGINT;
    journal_locked_at TIMESTAMPTZ;
    journal_state RECORD;
BEGIN
    IF TG_OP = 'INSERT' THEN
        EXECUTE format(
            'SELECT locked_at FROM %I.general_ledger WHERE id = $1 FOR UPDATE',
            TG_TABLE_SCHEMA
        ) INTO journal_locked_at USING NEW.journal_entry_id;
        IF journal_locked_at IS NOT NULL THEN
            locked_journal_id := NEW.journal_entry_id;
        END IF;
    ELSIF TG_OP = 'DELETE' THEN
        EXECUTE format(
            'SELECT locked_at FROM %I.general_ledger WHERE id = $1 FOR UPDATE',
            TG_TABLE_SCHEMA
        ) INTO journal_locked_at USING OLD.journal_entry_id;
        IF journal_locked_at IS NOT NULL THEN
            locked_journal_id := OLD.journal_entry_id;
        END IF;
    ELSE
        FOR journal_state IN EXECUTE format(
            'SELECT id, locked_at FROM %I.general_ledger
             WHERE id = ANY($1) ORDER BY id FOR UPDATE',
            TG_TABLE_SCHEMA
        ) USING ARRAY[OLD.journal_entry_id, NEW.journal_entry_id]
        LOOP
            IF journal_state.locked_at IS NOT NULL
                AND locked_journal_id IS NULL THEN
                locked_journal_id := journal_state.id;
            END IF;
        END LOOP;
    END IF;

    IF locked_journal_id IS NOT NULL THEN
        RAISE EXCEPTION 'Journal % is permanently locked', locked_journal_id
            USING ERRCODE = '55000';
    END IF;

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION prevent_accounting_audit_truncation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Accounting audit tables cannot be truncated'
        USING ERRCODE = '55000';
END;
$$;
