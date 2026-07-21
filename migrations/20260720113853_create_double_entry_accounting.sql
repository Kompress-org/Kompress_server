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

CREATE TABLE journal_entries (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    journal_name TEXT NOT NULL CHECK (
        journal_name <> '' AND journal_name = btrim(journal_name)
    ),
    currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    description TEXT NOT NULL DEFAULT '',
    total_debit NUMERIC NOT NULL DEFAULT 0 CHECK (total_debit >= 0),
    total_credit NUMERIC NOT NULL DEFAULT 0 CHECK (total_credit >= 0),
    active_line_count BIGINT NOT NULL DEFAULT 0 CHECK (active_line_count >= 0),
    balance NUMERIC GENERATED ALWAYS AS (total_credit - total_debit) STORED,
    locked_at TIMESTAMPTZ,
    locked_by_user_id UUID REFERENCES users(id),
    CONSTRAINT journal_entries_lock_metadata_consistent CHECK (
        (locked_at IS NULL AND locked_by_user_id IS NULL)
        OR (locked_at IS NOT NULL AND locked_by_user_id IS NOT NULL)
    ),
    CONSTRAINT journal_entries_locked_balance_zero CHECK (
        locked_at IS NULL OR total_debit = total_credit
    ),
    CONSTRAINT journal_entries_profile_name_unique UNIQUE (schema_id, journal_name),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX journal_entries_schema_created_at
    ON journal_entries (schema_id, created_at, id);

CREATE INDEX journal_entries_schema_unbalanced_id
    ON journal_entries (schema_id, id)
    WHERE balance <> 0;

CREATE FUNCTION provision_journal_entries_system_table(p_schema_id BIGINT, p_schema_name TEXT)
RETURNS VOID
LANGUAGE plpgsql
AS $$
DECLARE
    journal_table_definition_id BIGINT;
    journal_source_schema TEXT := current_schema();
BEGIN
    EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I', p_schema_name);

    EXECUTE format(
        'CREATE VIEW %I.journal_entries AS
         SELECT id,
                FALSE AS deleted,
                1::BIGINT AS row_revision,
                journal_name,
                currency,
                description,
                total_debit,
                total_credit,
                active_line_count,
                balance,
                locked_at IS NOT NULL AS locked,
                locked_at,
                created_at
         FROM %I.journal_entries
         WHERE schema_id = %L',
        p_schema_name,
        journal_source_schema,
        p_schema_id
    );

    INSERT INTO table_definitions (
        schema_id,
        table_name,
        columns,
        indexes,
        table_kind,
        row_display_column
    ) VALUES (
        p_schema_id,
        'journal_entries',
        jsonb_build_array(
            jsonb_build_object('name', 'journal_name', 'field_type', 'TEXT', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'currency', 'field_type', 'TEXT', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'description', 'field_type', 'TEXT', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'total_debit', 'field_type', 'DECIMAL(38,9)', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'total_credit', 'field_type', 'DECIMAL(38,9)', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'active_line_count', 'field_type', 'BIGINT', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'balance', 'field_type', 'DECIMAL(38,9)', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'locked', 'field_type', 'BOOLEAN', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'locked_at', 'field_type', 'INSTANT', 'rounding', 0, 'recompute_on_dependency_change', FALSE),
            jsonb_build_object('name', 'created_at', 'field_type', 'INSTANT', 'rounding', 0, 'recompute_on_dependency_change', FALSE)
        ),
        '[]'::jsonb,
        'system',
        'journal_name'
    )
    RETURNING id INTO journal_table_definition_id;

    INSERT INTO table_definition_columns (
        table_definition_id,
        ordinal,
        physical_name,
        display_name,
        field_type,
        rounding
    ) VALUES
        (journal_table_definition_id, 1, 'journal_name', 'journal_name', 'TEXT', 'none'),
        (journal_table_definition_id, 2, 'currency', 'currency', 'TEXT', 'none'),
        (journal_table_definition_id, 3, 'description', 'description', 'TEXT', 'none'),
        (journal_table_definition_id, 4, 'total_debit', 'total_debit', 'DECIMAL(38,9)', 'none'),
        (journal_table_definition_id, 5, 'total_credit', 'total_credit', 'DECIMAL(38,9)', 'none'),
        (journal_table_definition_id, 6, 'active_line_count', 'active_line_count', 'BIGINT', 'none'),
        (journal_table_definition_id, 7, 'balance', 'balance', 'DECIMAL(38,9)', 'none'),
        (journal_table_definition_id, 8, 'locked', 'locked', 'BOOLEAN', 'none'),
        (journal_table_definition_id, 9, 'locked_at', 'locked_at', 'INSTANT', 'none'),
        (journal_table_definition_id, 10, 'created_at', 'created_at', 'INSTANT', 'none');

END;
$$;

CREATE FUNCTION provision_journal_entries_system_table_on_schema_insert()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM provision_journal_entries_system_table(NEW.id, NEW.name);
    RETURN NEW;
END;
$$;

CREATE TRIGGER provision_journal_entries_system_table
AFTER INSERT ON schemas
FOR EACH ROW
EXECUTE FUNCTION provision_journal_entries_system_table_on_schema_insert();

DO $$
DECLARE
    existing_schema schemas%ROWTYPE;
BEGIN
    FOR existing_schema IN SELECT * FROM schemas LOOP
        PERFORM provision_journal_entries_system_table(existing_schema.id, existing_schema.name);
    END LOOP;
END;
$$;

CREATE TABLE journal_lines (
    id BIGSERIAL PRIMARY KEY,
    journal_entry_id BIGINT NOT NULL REFERENCES journal_entries(id),
    line_number INTEGER NOT NULL CHECK (line_number > 0),
    source_table_definition_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT CHECK (source_record_id > 0),
    source_row_revision BIGINT CHECK (source_row_revision > 0),
    posting_script_id BIGINT REFERENCES table_posting_scripts(id),
    account_code TEXT NOT NULL CHECK (length(btrim(account_code)) > 0),
    side TEXT NOT NULL CHECK (side IN ('debit', 'credit')),
    amount NUMERIC NOT NULL CHECK (amount > 0),
    description TEXT NOT NULL DEFAULT '',
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at TIMESTAMPTZ,
    CHECK (
        (source_table_definition_id IS NULL
            AND source_record_id IS NULL
            AND source_row_revision IS NULL
            AND posting_script_id IS NULL)
        OR
        (source_table_definition_id IS NOT NULL
            AND source_record_id IS NOT NULL
            AND source_row_revision IS NOT NULL
            AND posting_script_id IS NOT NULL)
    ),
    UNIQUE (journal_entry_id, line_number),
    UNIQUE (source_table_definition_id, source_record_id, posting_script_id, line_number)
);

CREATE INDEX journal_lines_account_code
    ON journal_lines (account_code, journal_entry_id);

CREATE INDEX journal_lines_source_record
    ON journal_lines (source_table_definition_id, source_record_id)
    WHERE source_table_definition_id IS NOT NULL;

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
            NEW.schema_id,
            NEW.journal_name,
            NEW.currency,
            NEW.description,
            NEW.total_debit,
            NEW.total_credit,
            NEW.active_line_count,
            NEW.created_at
        ) IS DISTINCT FROM ROW(
            OLD.id,
            OLD.schema_id,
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

CREATE TRIGGER journal_entries_enforce_permanent_lock
BEFORE INSERT OR UPDATE OR DELETE ON journal_entries
FOR EACH ROW
EXECUTE FUNCTION enforce_journal_entry_permanent_lock();

CREATE FUNCTION enforce_journal_line_mutable()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    locked_journal_id BIGINT;
BEGIN
    IF TG_OP = 'INSERT' THEN
        SELECT id INTO locked_journal_id
        FROM journal_entries
        WHERE id = NEW.journal_entry_id AND locked_at IS NOT NULL;
    ELSIF TG_OP = 'DELETE' THEN
        SELECT id INTO locked_journal_id
        FROM journal_entries
        WHERE id = OLD.journal_entry_id AND locked_at IS NOT NULL;
    ELSE
        SELECT id INTO locked_journal_id
        FROM journal_entries
        WHERE id = OLD.journal_entry_id AND locked_at IS NOT NULL;

        IF locked_journal_id IS NULL
            AND NEW.journal_entry_id <> OLD.journal_entry_id THEN
            SELECT id INTO locked_journal_id
            FROM journal_entries
            WHERE id = NEW.journal_entry_id AND locked_at IS NOT NULL;
        END IF;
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

CREATE TRIGGER journal_lines_enforce_mutable_journal
BEFORE INSERT OR UPDATE OR DELETE ON journal_lines
FOR EACH ROW
EXECUTE FUNCTION enforce_journal_line_mutable();

CREATE FUNCTION maintain_journal_entry_totals()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.deleted = FALSE THEN
            UPDATE journal_entries
            SET total_debit = total_debit
                    + CASE WHEN NEW.side = 'debit' THEN NEW.amount ELSE 0 END,
                total_credit = total_credit
                    + CASE WHEN NEW.side = 'credit' THEN NEW.amount ELSE 0 END,
                active_line_count = active_line_count + 1
            WHERE id = NEW.journal_entry_id;
        END IF;
        RETURN NEW;
    END IF;

    IF TG_OP = 'DELETE' THEN
        IF OLD.deleted = FALSE THEN
            UPDATE journal_entries
            SET total_debit = total_debit
                    - CASE WHEN OLD.side = 'debit' THEN OLD.amount ELSE 0 END,
                total_credit = total_credit
                    - CASE WHEN OLD.side = 'credit' THEN OLD.amount ELSE 0 END,
                active_line_count = active_line_count - 1
            WHERE id = OLD.journal_entry_id;
        END IF;
        RETURN OLD;
    END IF;

    IF OLD.deleted = FALSE THEN
        UPDATE journal_entries
        SET total_debit = total_debit
                - CASE WHEN OLD.side = 'debit' THEN OLD.amount ELSE 0 END,
            total_credit = total_credit
                - CASE WHEN OLD.side = 'credit' THEN OLD.amount ELSE 0 END,
            active_line_count = active_line_count - 1
        WHERE id = OLD.journal_entry_id;
    END IF;

    IF NEW.deleted = FALSE THEN
        UPDATE journal_entries
        SET total_debit = total_debit
                + CASE WHEN NEW.side = 'debit' THEN NEW.amount ELSE 0 END,
            total_credit = total_credit
                + CASE WHEN NEW.side = 'credit' THEN NEW.amount ELSE 0 END,
            active_line_count = active_line_count + 1
        WHERE id = NEW.journal_entry_id;
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER journal_lines_maintain_journal_entry_totals
AFTER INSERT OR UPDATE OR DELETE ON journal_lines
FOR EACH ROW
EXECUTE FUNCTION maintain_journal_entry_totals();
