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
    UNIQUE (schema_id, closes_posting_id),
    FOREIGN KEY (schema_id, reverses_posting_id) REFERENCES single_entry_postings(schema_id, id),
    FOREIGN KEY (schema_id, closes_posting_id) REFERENCES single_entry_postings(schema_id, id)
);
CREATE INDEX single_entry_postings_chronology ON single_entry_postings (schema_id, booked_on, id);
CREATE INDEX single_entry_postings_source ON single_entry_postings (schema_id, source_table_id, source_record_id);

-- Exactly one of the target columns is set; `amount` is in the item's
-- currency and `amount_accounting` is in the profile's accounting currency.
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
    amount_accounting NUMERIC NOT NULL,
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
