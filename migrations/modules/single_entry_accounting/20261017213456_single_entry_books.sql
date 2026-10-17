CREATE TABLE single_entry_periods (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    starts_on DATE NOT NULL,
    ends_on DATE NOT NULL,
    state TEXT NOT NULL DEFAULT 'open',
    closed_at TIMESTAMPTZ,
    closed_by UUID REFERENCES users(id),
    statements JSONB,
    statement_fingerprint TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, starts_on),
    UNIQUE (schema_id, id)
);

-- The profile's statement form, the counterpart of a double-entry report
-- definition. A detail line has a `section` and collects the items assigned
-- to it; a total has none and adds or subtracts its parts. Sections, parts and
-- archiving are checked in Rust.
CREATE TABLE single_entry_form_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    statement TEXT NOT NULL,
    form_row INTEGER NOT NULL,
    label TEXT NOT NULL,
    section TEXT,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, id)
);

-- A form row places one current line, also under concurrent writers.
CREATE UNIQUE INDEX single_entry_form_lines_row ON single_entry_form_lines (schema_id, statement, form_row) WHERE NOT archived;

CREATE TRIGGER single_entry_form_lines_bump_revision BEFORE UPDATE ON single_entry_form_lines
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();

CREATE TABLE single_entry_form_line_parts (
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    line_id BIGINT NOT NULL,
    part_id BIGINT NOT NULL,
    subtract BOOLEAN NOT NULL,
    PRIMARY KEY (schema_id, line_id, part_id),
    FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id),
    FOREIGN KEY (schema_id, part_id) REFERENCES single_entry_form_lines(schema_id, id)
);

CREATE TABLE single_entry_form_line_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    line_id BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id)
);

-- The profile's income and expense categories, the counterpart of double-entry
-- revenue and expense accounts. `line_id` is the statement line the category
-- feeds; none keeps it outside the tax base.
CREATE TABLE single_entry_categories (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    line_id BIGINT,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- Names identify categories to people, also under concurrent writers.
    UNIQUE (schema_id, name),
    UNIQUE (schema_id, id),
    FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id)
);

CREATE TRIGGER single_entry_categories_bump_revision BEFORE UPDATE ON single_entry_categories
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();

CREATE TABLE single_entry_category_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    category_id BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, category_id) REFERENCES single_entry_categories(schema_id, id)
);

-- The profile's classes of register items, receivables and payables, the
-- balance-side counterpart of the double-entry account catalogue. `book` is
-- the book whose items a class groups; `line_id` is the statement line they
-- feed unless an obligation names its own.
CREATE TABLE single_entry_book_classes (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    book TEXT NOT NULL,
    line_id BIGINT NOT NULL,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- Names identify classes to people, also under concurrent writers.
    UNIQUE (schema_id, name),
    UNIQUE (schema_id, id),
    FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id)
);

CREATE TRIGGER single_entry_book_classes_bump_revision BEFORE UPDATE ON single_entry_book_classes
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();

CREATE TABLE single_entry_book_class_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    class_id BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, class_id) REFERENCES single_entry_book_classes(schema_id, id)
);

CREATE TABLE single_entry_cash_accounts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    currency TEXT NOT NULL,
    iban TEXT NOT NULL DEFAULT '',
    line_id BIGINT NOT NULL,
    overdraft_line_id BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, name),
    UNIQUE (schema_id, id),
    FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id),
    FOREIGN KEY (schema_id, overdraft_line_id) REFERENCES single_entry_form_lines(schema_id, id)
);

CREATE TABLE single_entry_obligations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    kind TEXT NOT NULL,
    class_id BIGINT NOT NULL,
    line_id BIGINT,
    document_number TEXT NOT NULL,
    counterparty TEXT NOT NULL,
    issued_on DATE NOT NULL,
    due_on DATE NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    currency TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1,
    source_table_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT,
    source_revision BIGINT,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, id),
    UNIQUE (schema_id, source_table_id, source_record_id),
    FOREIGN KEY (schema_id, class_id) REFERENCES single_entry_book_classes(schema_id, id),
    FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id)
);

CREATE TABLE single_entry_obligation_revisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    obligation_id BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, obligation_id) REFERENCES single_entry_obligations(schema_id, id),
    UNIQUE (obligation_id, revision)
);

CREATE TABLE single_entry_register_items (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    class_id BIGINT NOT NULL,
    name TEXT NOT NULL,
    reference TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    quantity_unit TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, reference),
    UNIQUE (schema_id, id),
    FOREIGN KEY (schema_id, class_id) REFERENCES single_entry_book_classes(schema_id, id)
);

CREATE TABLE single_entry_requests (
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    request_key UUID NOT NULL,
    operation TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    result_id BIGINT NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (schema_id, request_key)
);
