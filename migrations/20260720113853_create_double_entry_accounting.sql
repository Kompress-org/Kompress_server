CREATE FUNCTION enforce_journal_entry_closed_state()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.closed_at IS NOT NULL OR NEW.closed_by_user_id IS NOT NULL THEN
            RAISE EXCEPTION 'A journal must be closed through an explicit close operation after creation'
                USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;

    IF TG_OP = 'DELETE' THEN
        IF OLD.closed_at IS NOT NULL THEN
            RAISE EXCEPTION 'Journal % is closed', OLD.id
                USING ERRCODE = '55000';
        END IF;
        RETURN OLD;
    END IF;

    IF OLD.closed_at IS NULL AND NEW.closed_at IS NOT NULL THEN
        IF NEW.closed_by_user_id IS NULL THEN
            RAISE EXCEPTION 'Journal % close requires the closing user', OLD.id
                USING ERRCODE = '55000';
        END IF;
        IF NEW.total_debit <> NEW.total_credit THEN
            RAISE EXCEPTION 'Journal % must be balanced before it can be closed', OLD.id
                USING ERRCODE = '55000';
        END IF;
    ELSIF OLD.closed_at IS NOT NULL AND NEW.closed_at IS NULL THEN
        IF NEW.closed_by_user_id IS NOT NULL THEN
            RAISE EXCEPTION 'Journal % reopen must clear the closing user', OLD.id
                USING ERRCODE = '55000';
        END IF;
    ELSIF OLD.closed_at IS NOT NULL THEN
        RAISE EXCEPTION 'Journal % is closed', OLD.id
            USING ERRCODE = '55000';
    END IF;

    IF OLD.closed_at IS DISTINCT FROM NEW.closed_at THEN
        IF ROW(
            NEW.id,
            NEW.journal_name,
            NEW.currency,
            NEW.description,
            NEW.accounting_date,
            NEW.total_debit,
            NEW.total_credit,
            NEW.active_line_count,
            NEW.created_at
        ) IS DISTINCT FROM ROW(
            OLD.id,
            OLD.journal_name,
            OLD.currency,
            OLD.description,
            OLD.accounting_date,
            OLD.total_debit,
            OLD.total_credit,
            OLD.active_line_count,
            OLD.created_at
        ) THEN
            RAISE EXCEPTION 'Journal % cannot be changed while its state is changing', OLD.id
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
    closed_journal_id BIGINT;
    journal_closed_at TIMESTAMPTZ;
    journal_state RECORD;
BEGIN
    IF TG_OP = 'INSERT' THEN
        EXECUTE format(
            'SELECT closed_at FROM %I.general_ledger WHERE id = $1 FOR UPDATE',
            TG_TABLE_SCHEMA
        ) INTO journal_closed_at USING NEW.journal_entry_id;
        IF journal_closed_at IS NOT NULL THEN
            closed_journal_id := NEW.journal_entry_id;
        END IF;
    ELSIF TG_OP = 'DELETE' THEN
        EXECUTE format(
            'SELECT closed_at FROM %I.general_ledger WHERE id = $1 FOR UPDATE',
            TG_TABLE_SCHEMA
        ) INTO journal_closed_at USING OLD.journal_entry_id;
        IF journal_closed_at IS NOT NULL THEN
            closed_journal_id := OLD.journal_entry_id;
        END IF;
    ELSE
        FOR journal_state IN EXECUTE format(
            'SELECT id, closed_at FROM %I.general_ledger
             WHERE id = ANY($1) ORDER BY id FOR UPDATE',
            TG_TABLE_SCHEMA
        ) USING ARRAY[OLD.journal_entry_id, NEW.journal_entry_id]
        LOOP
            IF journal_state.closed_at IS NOT NULL
                AND closed_journal_id IS NULL THEN
                closed_journal_id := journal_state.id;
            END IF;
        END LOOP;
    END IF;

    IF closed_journal_id IS NOT NULL THEN
        RAISE EXCEPTION 'Journal % is closed', closed_journal_id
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
