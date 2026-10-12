-- Single-entry books post general lines, the counterpart of double-entry
-- journal lines. A posting moves cash and bank accounts, money in transit,
-- receivables and payables, register items and income and expense categories
-- by signed amounts; it does not record which business event it is. Rules per
-- posting kind are checked in Rust. Existing book data is not converted.
UPDATE table_definitions SET deleted = TRUE
WHERE canonical_table_name IN ('single_entry_journal', 'single_entry_allocations',
                               'single_entry_register_movements', 'single_entry_obligation_valuations');

DROP TABLE single_entry_register_movements;
DROP TABLE single_entry_allocations;
DROP TABLE single_entry_obligation_valuations;
DROP TABLE single_entry_journal;

DELETE FROM single_entry_inventory_count_lines;
DELETE FROM single_entry_inventory_counts;
DELETE FROM single_entry_obligation_revisions;
DELETE FROM single_entry_obligations;
DELETE FROM single_entry_requests;
DELETE FROM single_entry_batch_requests;
DELETE FROM single_entry_workflow_postings;
DELETE FROM single_entry_workflow_history;
DELETE FROM single_entry_table_workflows;
DELETE FROM single_entry_comparatives_history;
DELETE FROM single_entry_period_history;
DELETE FROM single_entry_cash_account_history;
DELETE FROM single_entry_cash_accounts;
DELETE FROM single_entry_register_items;
DELETE FROM single_entry_periods;

-- Receivables and payables are book items; their value comes from posting lines.
ALTER TABLE single_entry_obligations
    DROP COLUMN amount,
    DROP COLUMN amount_eur,
    DROP COLUMN allocations,
    DROP COLUMN exchange_rate,
    DROP COLUMN exchange_rate_evidence,
    DROP COLUMN opening_period_id;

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

-- Money in transit feeds the profile's selected asset line.
ALTER TABLE single_entry_settings_history
    ADD COLUMN transit_line_id BIGINT,
    ADD FOREIGN KEY (schema_id, transit_line_id) REFERENCES single_entry_form_lines(schema_id, id);

ALTER TABLE single_entry_cash_accounts
    DROP COLUMN statement_item,
    ADD COLUMN line_id BIGINT NOT NULL,
    ADD COLUMN overdraft_line_id BIGINT,
    ADD FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id),
    ADD FOREIGN KEY (schema_id, overdraft_line_id) REFERENCES single_entry_form_lines(schema_id, id);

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

ALTER TABLE single_entry_register_items
    DROP COLUMN kind,
    ADD COLUMN class_id BIGINT NOT NULL,
    ADD FOREIGN KEY (schema_id, class_id) REFERENCES single_entry_book_classes(schema_id, id);

ALTER TABLE single_entry_obligations
    DROP COLUMN classification,
    DROP COLUMN statement_item,
    ADD COLUMN class_id BIGINT NOT NULL,
    ADD COLUMN line_id BIGINT,
    ADD FOREIGN KEY (schema_id, class_id) REFERENCES single_entry_book_classes(schema_id, id),
    ADD FOREIGN KEY (schema_id, line_id) REFERENCES single_entry_form_lines(schema_id, id);

-- How a foreign cash account or the obligations of a class are valued at the
-- closing rate, the counterpart of double-entry currency revaluation rules.
-- A rule names exactly one account or class; the mode, rate selection and
-- exchange difference categories are checked in Rust.
CREATE TABLE single_entry_revaluation_rules (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    cash_account_id BIGINT,
    class_id BIGINT,
    mode TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    rate_policy TEXT,
    rate_source TEXT NOT NULL DEFAULT '',
    gain_category_id BIGINT,
    loss_category_id BIGINT,
    row_revision BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- One rule per account or class, also under concurrent writers.
    UNIQUE (schema_id, cash_account_id),
    UNIQUE (schema_id, class_id),
    UNIQUE (schema_id, id),
    FOREIGN KEY (schema_id, cash_account_id) REFERENCES single_entry_cash_accounts(schema_id, id),
    FOREIGN KEY (schema_id, class_id) REFERENCES single_entry_book_classes(schema_id, id),
    FOREIGN KEY (schema_id, gain_category_id) REFERENCES single_entry_categories(schema_id, id),
    FOREIGN KEY (schema_id, loss_category_id) REFERENCES single_entry_categories(schema_id, id)
);

CREATE TRIGGER single_entry_revaluation_rules_bump_revision BEFORE UPDATE ON single_entry_revaluation_rules
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();

CREATE TABLE single_entry_revaluation_rule_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    rule_id BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, rule_id) REFERENCES single_entry_revaluation_rules(schema_id, id)
);

CREATE TABLE single_entry_postings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    booked_on DATE NOT NULL,
    document_number TEXT NOT NULL,
    description TEXT NOT NULL,
    kind TEXT NOT NULL,
    exchange_rate NUMERIC,
    exchange_rate_evidence TEXT NOT NULL DEFAULT '',
    reverses_posting_id BIGINT,
    -- A closing operation that completes an earlier posting.
    closes_posting_id BIGINT,
    source_table_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT,
    source_revision BIGINT,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, period_id) REFERENCES single_entry_periods(schema_id, id),
    UNIQUE (schema_id, id),
    -- One reversal per posting and one closing operation per posting, also
    -- under concurrent writers.
    UNIQUE (schema_id, reverses_posting_id),
    UNIQUE (schema_id, closes_posting_id)
);
ALTER TABLE single_entry_postings ADD FOREIGN KEY (schema_id, reverses_posting_id) REFERENCES single_entry_postings(schema_id, id);
ALTER TABLE single_entry_postings ADD FOREIGN KEY (schema_id, closes_posting_id) REFERENCES single_entry_postings(schema_id, id);
CREATE INDEX single_entry_postings_chronology ON single_entry_postings (schema_id, booked_on, id);
CREATE INDEX single_entry_postings_source ON single_entry_postings (schema_id, source_table_id, source_record_id);

-- Exactly one of the target columns is set; `amount` is in the item's
-- currency and equals `amount_eur` for EUR items, transit and categories.
CREATE TABLE single_entry_posting_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    posting_id BIGINT NOT NULL,
    cash_account_id BIGINT,
    transfer_reference TEXT,
    obligation_id BIGINT,
    register_item_id BIGINT,
    category_id BIGINT,
    amount NUMERIC NOT NULL,
    amount_eur NUMERIC NOT NULL,
    quantity NUMERIC,
    FOREIGN KEY (schema_id, posting_id) REFERENCES single_entry_postings(schema_id, id),
    FOREIGN KEY (schema_id, cash_account_id) REFERENCES single_entry_cash_accounts(schema_id, id),
    FOREIGN KEY (schema_id, obligation_id) REFERENCES single_entry_obligations(schema_id, id),
    FOREIGN KEY (schema_id, register_item_id) REFERENCES single_entry_register_items(schema_id, id),
    FOREIGN KEY (schema_id, category_id) REFERENCES single_entry_categories(schema_id, id)
);
CREATE INDEX single_entry_posting_lines_posting ON single_entry_posting_lines (schema_id, posting_id);
CREATE INDEX single_entry_posting_lines_cash_account ON single_entry_posting_lines (schema_id, cash_account_id) WHERE cash_account_id IS NOT NULL;
CREATE INDEX single_entry_posting_lines_obligation ON single_entry_posting_lines (schema_id, obligation_id) WHERE obligation_id IS NOT NULL;
CREATE INDEX single_entry_posting_lines_register_item ON single_entry_posting_lines (schema_id, register_item_id) WHERE register_item_id IS NOT NULL;
CREATE INDEX single_entry_posting_lines_category ON single_entry_posting_lines (schema_id, category_id) WHERE category_id IS NOT NULL;
