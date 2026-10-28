CREATE FUNCTION enforce_journal_entry_closed_state()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.closed_at IS NOT NULL OR NEW.closed_by IS NOT NULL THEN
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
        IF NEW.closed_by IS NULL THEN
            RAISE EXCEPTION 'Journal % close requires the closing user', OLD.id
                USING ERRCODE = '55000';
        END IF;
        IF NEW.total_debit <> NEW.total_credit THEN
            RAISE EXCEPTION 'Journal % must be balanced before it can be closed', OLD.id
                USING ERRCODE = '55000';
        END IF;
    ELSIF OLD.closed_at IS NOT NULL AND NEW.closed_at IS NULL THEN
        IF NEW.closed_by IS NOT NULL THEN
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
            NEW.accounting_period_id,
            NEW.total_debit,
            NEW.total_credit,
            NEW.active_line_count,
            NEW.created_at
        ) IS DISTINCT FROM ROW(
            OLD.id,
            OLD.journal_name,
            OLD.currency,
            OLD.description,
            OLD.accounting_period_id,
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

CREATE TABLE ledger_accounts (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    segment TEXT NOT NULL CHECK (length(segment) > 0),
    full_path TEXT NOT NULL,
    parent_account_id BIGINT,
    denomination_currency TEXT NOT NULL CHECK (denomination_currency ~ '^[A-Z]{3}$'),
    debit NUMERIC NOT NULL DEFAULT 0,
    credit NUMERIC NOT NULL DEFAULT 0,
    subaccount_debit NUMERIC NOT NULL DEFAULT 0,
    subaccount_credit NUMERIC NOT NULL DEFAULT 0,
    closed NUMERIC NOT NULL DEFAULT 0,
    open NUMERIC NOT NULL DEFAULT 0,
    total NUMERIC NOT NULL DEFAULT 0,
    denomination_balance NUMERIC NOT NULL DEFAULT 0,
    deleted BOOLEAN NOT NULL DEFAULT FALSE CHECK (deleted = FALSE),
    version BIGINT NOT NULL DEFAULT 1,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, id),
    FOREIGN KEY (schema_id, parent_account_id) REFERENCES ledger_accounts(schema_id, id),
    CONSTRAINT ledger_accounts_sibling_unique UNIQUE NULLS NOT DISTINCT (schema_id, parent_account_id, segment)
);

CREATE INDEX ledger_accounts_full_path ON ledger_accounts (schema_id, full_path);
CREATE INDEX ledger_accounts_denomination_currency ON ledger_accounts (schema_id, denomination_currency);

CREATE TABLE general_ledger (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    journal_name TEXT NOT NULL,
    currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    description TEXT NOT NULL DEFAULT '',
    accounting_period_id BIGINT NOT NULL,
    total_debit NUMERIC NOT NULL DEFAULT 0,
    total_credit NUMERIC NOT NULL DEFAULT 0,
    active_line_count BIGINT NOT NULL DEFAULT 0 CHECK (active_line_count >= 0),
    balance NUMERIC GENERATED ALWAYS AS (total_credit - total_debit) STORED,
    closed BOOLEAN GENERATED ALWAYS AS (closed_at IS NOT NULL) STORED,
    closed_at TIMESTAMPTZ,
    closed_by UUID REFERENCES users(id),
    deleted BOOLEAN NOT NULL DEFAULT FALSE CHECK (deleted = FALSE),
    version BIGINT NOT NULL DEFAULT 1,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, id),
    CONSTRAINT general_ledger_accounting_period_fk
        FOREIGN KEY (schema_id, accounting_period_id) REFERENCES periods(schema_id, id),
    CONSTRAINT general_ledger_name_unique UNIQUE (schema_id, journal_name),
    CONSTRAINT general_ledger_name_valid CHECK (
        journal_name <> '' AND journal_name = btrim(journal_name) AND char_length(journal_name) <= 10
    ),
    CONSTRAINT general_ledger_close_metadata_consistent CHECK (
        (closed_at IS NULL AND closed_by IS NULL)
        OR (closed_at IS NOT NULL AND closed_by IS NOT NULL)
    ),
    CONSTRAINT general_ledger_closed_balance_zero CHECK (closed_at IS NULL OR total_debit = total_credit)
);

CREATE INDEX general_ledger_created_at ON general_ledger (schema_id, created_at, id);
CREATE INDEX general_ledger_accounting_period ON general_ledger (schema_id, accounting_period_id, id);
CREATE INDEX general_ledger_unbalanced_id ON general_ledger (schema_id, id) WHERE balance <> 0;

CREATE TABLE journal_lines (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    journal_entry_id BIGINT NOT NULL,
    line_number INTEGER NOT NULL CHECK (line_number > 0),
    posting_date DATE NOT NULL,
    source_table_definition_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT CHECK (source_record_id > 0),
    source_component TEXT NOT NULL DEFAULT 'primary',
    source_row_revision BIGINT CHECK (source_row_revision > 0),
    account_ref BIGINT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('debit', 'credit')),
    amount NUMERIC NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    deleted_at TIMESTAMPTZ,
    original_amount NUMERIC,
    original_currency TEXT CHECK (original_currency ~ '^[A-Z]{3}$'),
    conversion_evidence_id BIGINT,
    conversion_table_definition_id BIGINT REFERENCES table_definitions(id),
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    version BIGINT NOT NULL DEFAULT 1,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, id),
    FOREIGN KEY (schema_id, journal_entry_id) REFERENCES general_ledger(schema_id, id),
    FOREIGN KEY (schema_id, account_ref) REFERENCES ledger_accounts(schema_id, id),
    CONSTRAINT journal_lines_source_complete CHECK (
        (source_table_definition_id IS NULL AND source_record_id IS NULL AND source_row_revision IS NULL)
        OR (source_table_definition_id IS NOT NULL AND source_record_id IS NOT NULL AND source_row_revision IS NOT NULL)
    ),
    CONSTRAINT journal_lines_conversion_complete CHECK (
        (original_amount IS NULL AND original_currency IS NULL
            AND conversion_evidence_id IS NULL AND conversion_table_definition_id IS NULL)
        OR (original_amount IS NOT NULL AND original_currency IS NOT NULL
            AND conversion_evidence_id IS NOT NULL AND conversion_table_definition_id IS NOT NULL)
    )
);

CREATE UNIQUE INDEX journal_lines_number_unique ON journal_lines (schema_id, journal_entry_id, line_number) WHERE deleted = FALSE;
CREATE UNIQUE INDEX journal_lines_active_source_record ON journal_lines (schema_id, source_table_definition_id, source_record_id, source_component)
    WHERE deleted = FALSE AND source_table_definition_id IS NOT NULL;
CREATE INDEX journal_lines_account_id ON journal_lines (schema_id, account_ref, journal_entry_id);
CREATE INDEX journal_lines_posting_date ON journal_lines (schema_id, posting_date, journal_entry_id);
CREATE INDEX journal_lines_source_record ON journal_lines (schema_id, source_table_definition_id, source_record_id)
    WHERE source_table_definition_id IS NOT NULL;

CREATE TRIGGER ledger_accounts_bump_revision BEFORE UPDATE ON ledger_accounts
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();
CREATE TRIGGER general_ledger_bump_revision BEFORE UPDATE ON general_ledger
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();
CREATE TRIGGER journal_lines_bump_revision BEFORE UPDATE ON journal_lines
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();
CREATE TRIGGER general_ledger_enforce_closed_state BEFORE INSERT OR UPDATE OR DELETE ON general_ledger
FOR EACH ROW EXECUTE FUNCTION enforce_journal_entry_closed_state();
CREATE TRIGGER journal_lines_enforce_mutable_journal BEFORE INSERT OR UPDATE OR DELETE ON journal_lines
FOR EACH ROW EXECUTE FUNCTION enforce_journal_line_mutable();
CREATE TRIGGER general_ledger_no_truncate BEFORE TRUNCATE ON general_ledger
FOR EACH STATEMENT EXECUTE FUNCTION prevent_accounting_audit_truncation();
CREATE TRIGGER journal_lines_no_truncate BEFORE TRUNCATE ON journal_lines
FOR EACH STATEMENT EXECUTE FUNCTION prevent_accounting_audit_truncation();
