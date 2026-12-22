CREATE TABLE vat_documents (
    schema_id BIGINT NOT NULL REFERENCES schemas ON DELETE CASCADE,
    header BIGINT PRIMARY KEY REFERENCES table_definitions,
    lines BIGINT NOT NULL REFERENCES table_definitions,
    summary BIGINT NOT NULL UNIQUE REFERENCES table_definitions,
    rates BIGINT NOT NULL REFERENCES table_definitions,
    fixed_currency TEXT
);

CREATE INDEX vat_documents_schema ON vat_documents(schema_id);
CREATE INDEX vat_documents_lines ON vat_documents(lines);

CREATE TABLE vat_columns (
    header BIGINT NOT NULL REFERENCES vat_documents ON DELETE CASCADE,
    role INTEGER NOT NULL,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns,
    PRIMARY KEY (header, role),
    UNIQUE (header, column_id)
);

CREATE INDEX vat_columns_column ON vat_columns(column_id);

-- Every column a document's VAT is calculated from, with the ones linked
-- values and scripts reach. A live link reads the linked row as it is now.
CREATE TABLE vat_watches (
    header BIGINT NOT NULL REFERENCES vat_documents ON DELETE CASCADE,
    table_id BIGINT NOT NULL REFERENCES table_definitions ON DELETE CASCADE,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns ON DELETE CASCADE,
    live_link BOOLEAN NOT NULL,
    PRIMARY KEY (table_id, column_id, header)
);

CREATE INDEX vat_watches_header ON vat_watches(header);

-- One row per calculated document. Every calculation writes it, so a second
-- one that started from an older snapshot fails and is retried. Without a digest
-- the document was locked when it should have been calculated.
CREATE TABLE vat_records (
    header BIGINT NOT NULL REFERENCES vat_documents ON DELETE CASCADE,
    record BIGINT NOT NULL,
    digest TEXT,
    failed BOOLEAN NOT NULL,
    PRIMARY KEY (header, record)
);

CREATE INDEX vat_records_failed ON vat_records(header) WHERE failed;

-- Prefilled rates, as they were stored. An unchanged list is not user data.
CREATE TABLE vat_seeds (
    rates BIGINT PRIMARY KEY REFERENCES table_definitions ON DELETE CASCADE,
    digest TEXT NOT NULL
);

-- Marking runs in triggers because many writers store user rows: a writer that
-- does not know about VAT must still not leave an old total behind. A mark is
-- only a question, src/modules/vat/settle.rs answers it before COMMIT.
CREATE FUNCTION vat_require_settled() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_temp.vat_marks AS mark WHERE mark.table_id = NEW.table_id AND mark.row_id = NEW.row_id) THEN
        RAISE EXCEPTION 'VAT of table % row % was not settled before commit', NEW.table_id, NEW.row_id;
    END IF;
    RETURN NULL;
END;
$$;

-- A temporary table takes no predicate locks, so marks of one transaction
-- never conflict with another, and it rolls back with a savepoint.
CREATE FUNCTION vat_mark(marked_table BIGINT, marked_row BIGINT, rerun_scripts BOOLEAN, edited BOOLEAN DEFAULT TRUE) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF to_regclass('pg_temp.vat_marks') IS NULL THEN
        CREATE TEMP TABLE vat_marks (
            table_id BIGINT NOT NULL,
            row_id BIGINT NOT NULL,
            scripts BOOLEAN NOT NULL,
            direct_edit BOOLEAN NOT NULL,
            PRIMARY KEY (table_id, row_id)
        ) ON COMMIT DELETE ROWS;
        CREATE CONSTRAINT TRIGGER vat_marks_settled AFTER INSERT ON pg_temp.vat_marks
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.vat_require_settled();
    END IF;
    INSERT INTO pg_temp.vat_marks AS mark (table_id, row_id, scripts, direct_edit)
    VALUES (marked_table, marked_row, rerun_scripts, edited)
    ON CONFLICT (table_id, row_id) DO UPDATE
    SET scripts = mark.scripts OR EXCLUDED.scripts, direct_edit = mark.direct_edit OR EXCLUDED.direct_edit
    WHERE (EXCLUDED.scripts AND NOT mark.scripts) OR (EXCLUDED.direct_edit AND NOT mark.direct_edit);
END;
$$;

-- Attached only to watched tables and rates tables, with the table definition as its argument.
CREATE FUNCTION vat_mark_row() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    written BIGINT := TG_ARGV[0]::BIGINT;
    old_row JSONB := '{}';
    new_row JSONB := '{}';
    document RECORD;
BEGIN
    IF TG_OP <> 'INSERT' THEN old_row := to_jsonb(OLD); END IF;
    IF TG_OP <> 'DELETE' THEN new_row := to_jsonb(NEW); END IF;

    -- A changed rates list can repair documents without a valid rate. It never changes the others.
    PERFORM public.vat_mark(r.header, r.record, FALSE, FALSE) FROM public.vat_documents d
    JOIN public.vat_records r ON r.header = d.header AND r.failed
    WHERE d.rates = written;

    -- A locked document can have independent lines whose scripts could not run.
    IF TG_OP = 'UPDATE' AND old_row ->> 'freeze_state' = 'frozen' AND new_row ->> 'freeze_state' = 'open' THEN
        PERFORM public.vat_mark(written, (new_row ->> 'id')::BIGINT, TRUE, FALSE);
    END IF;

    IF TG_OP = 'INSERT' THEN
        -- Nothing links to a new row yet, so only documents and lines count.
        IF NOT EXISTS (SELECT 1 FROM public.vat_documents d WHERE written IN (d.header, d.lines)) THEN
            RETURN NULL;
        END IF;
    ELSIF TG_OP = 'UPDATE' AND old_row -> 'deleted' IS NOT DISTINCT FROM new_row -> 'deleted' AND NOT EXISTS (
        SELECT 1 FROM public.vat_watches w
        JOIN public.table_definition_columns c ON c.id = w.column_id
        LEFT JOIN public.table_definition_links l ON l.column_id = c.id
        WHERE w.table_id = written
          AND (old_row -> c.physical_name IS DISTINCT FROM new_row -> c.physical_name
            OR old_row -> l.version_column_name IS DISTINCT FROM new_row -> l.version_column_name)
    ) AND NOT EXISTS (
        -- Unlocking writes the row too, so a document that was skipped while locked follows now.
        SELECT 1 FROM public.vat_records r
        WHERE r.header = written AND r.record = (new_row ->> 'id')::BIGINT AND r.digest IS NULL
    ) THEN
        RETURN NULL;
    END IF;

    -- A moved or removed line also changes the document it left. Role 3 is the owner link.
    FOR document IN
        SELECT d.header, c.physical_name AS link FROM public.vat_documents d
        JOIN public.vat_columns v ON v.header = d.header AND v.role = 3
        JOIN public.table_definition_columns c ON c.id = v.column_id
        WHERE d.lines = written
    LOOP
        IF old_row ->> document.link IS NOT NULL AND old_row -> document.link IS DISTINCT FROM new_row -> document.link THEN
            PERFORM public.vat_mark(document.header, (old_row ->> document.link)::BIGINT, FALSE);
        END IF;
    END LOOP;
    PERFORM public.vat_mark(written, COALESCE(new_row ->> 'id', old_row ->> 'id')::BIGINT, FALSE);
    RETURN NULL;
END;
$$;

-- Copied versions, manual values and held lookups change what a row shows
-- without changing the row. Only the end of a hold also leaves scripts behind.
CREATE FUNCTION vat_mark_effective() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    shown RECORD;
BEGIN
    IF TG_OP = 'DELETE' THEN shown := OLD; ELSE shown := NEW; END IF;
    IF EXISTS (SELECT 1 FROM public.vat_watches w WHERE w.table_id = shown.table_definition_id) THEN
        PERFORM public.vat_mark(shown.table_definition_id, shown.row_id, TG_TABLE_NAME = 'table_row_lookup_suspensions');
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER vat_mark_positions AFTER INSERT OR UPDATE OR DELETE ON table_row_link_positions
FOR EACH ROW EXECUTE FUNCTION vat_mark_effective();
CREATE TRIGGER vat_mark_overrides AFTER INSERT OR UPDATE OR DELETE ON table_row_value_overrides
FOR EACH ROW EXECUTE FUNCTION vat_mark_effective();
CREATE TRIGGER vat_mark_lookups AFTER DELETE ON table_row_lookup_suspensions
FOR EACH ROW EXECUTE FUNCTION vat_mark_effective();
