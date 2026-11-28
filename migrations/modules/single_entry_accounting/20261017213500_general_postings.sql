-- How a foreign cash account or the obligations of a class are valued at the
-- closing rate, the counterpart of double-entry currency revaluation rules.
-- A rule names exactly one account or class; the mode, rate selection and
-- exchange difference categories are checked in Rust.
CREATE TABLE se_fx_rules (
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
    FOREIGN KEY (schema_id, cash_account_id) REFERENCES se_cash_accounts(schema_id, id),
    FOREIGN KEY (schema_id, class_id) REFERENCES se_book_classes(schema_id, id),
    FOREIGN KEY (schema_id, gain_category_id) REFERENCES se_categories(schema_id, id),
    FOREIGN KEY (schema_id, loss_category_id) REFERENCES se_categories(schema_id, id)
);

CREATE TRIGGER single_entry_revaluation_rules_bump_revision BEFORE UPDATE ON se_fx_rules
FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision();

CREATE TABLE se_fx_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    rule_id BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, rule_id) REFERENCES se_fx_rules(schema_id, id)
);

CREATE TABLE se_postings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    booked_on DATE NOT NULL,
    document_number TEXT NOT NULL,
    description TEXT NOT NULL,
    kind TEXT NOT NULL,
    exchange_rate NUMERIC,
    exchange_rate_evidence TEXT NOT NULL DEFAULT '',
    conversion_evidence_id BIGINT,
    conversion_table_definition_id BIGINT REFERENCES table_definitions(id),
    CONSTRAINT se_postings_conversion_complete CHECK (
        (conversion_evidence_id IS NULL) = (conversion_table_definition_id IS NULL)
    ),
    reverses_posting_id BIGINT,
    corrects_posting_id BIGINT,
    -- A closing operation that completes an earlier posting.
    closes_posting_id BIGINT,
    source_table_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT,
    source_revision BIGINT,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, period_id) REFERENCES se_periods(schema_id, id),
    UNIQUE (schema_id, id),
    -- One reversal per posting and one closing operation per posting, also
    -- under concurrent writers.
    UNIQUE (schema_id, reverses_posting_id),
    UNIQUE (schema_id, closes_posting_id),
    FOREIGN KEY (schema_id, corrects_posting_id) REFERENCES se_postings(schema_id, id),
    FOREIGN KEY (schema_id, reverses_posting_id) REFERENCES se_postings(schema_id, id),
    FOREIGN KEY (schema_id, closes_posting_id) REFERENCES se_postings(schema_id, id)
);
CREATE INDEX single_entry_postings_chronology ON se_postings (schema_id, booked_on, id);
CREATE INDEX single_entry_postings_source ON se_postings (schema_id, source_table_id, source_record_id);

-- Exactly one of the target columns is set; `amount` is in the item's
-- currency and `amount_accounting` is in the profile's accounting currency.
CREATE TABLE se_posting_lines (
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
    FOREIGN KEY (schema_id, posting_id) REFERENCES se_postings(schema_id, id),
    FOREIGN KEY (schema_id, cash_account_id) REFERENCES se_cash_accounts(schema_id, id),
    FOREIGN KEY (schema_id, obligation_id) REFERENCES se_obligations(schema_id, id),
    FOREIGN KEY (schema_id, register_item_id) REFERENCES se_stock(schema_id, id),
    FOREIGN KEY (schema_id, category_id) REFERENCES se_categories(schema_id, id)
);
CREATE INDEX single_entry_posting_lines_posting ON se_posting_lines (schema_id, posting_id);
CREATE INDEX single_entry_posting_lines_cash_account ON se_posting_lines (schema_id, cash_account_id) WHERE cash_account_id IS NOT NULL;
CREATE INDEX single_entry_posting_lines_obligation ON se_posting_lines (schema_id, obligation_id) WHERE obligation_id IS NOT NULL;
CREATE INDEX single_entry_posting_lines_register_item ON se_posting_lines (schema_id, register_item_id) WHERE register_item_id IS NOT NULL;
CREATE INDEX single_entry_posting_lines_category ON se_posting_lines (schema_id, category_id) WHERE category_id IS NOT NULL;

-- Postings are corrected by reversal, never in place; profile deletion
-- refuses while postings exist.
CREATE FUNCTION prevent_single_entry_posting_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Single-entry postings cannot be changed or deleted'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER se_postings_immutable BEFORE UPDATE OR DELETE ON se_postings
FOR EACH STATEMENT EXECUTE FUNCTION prevent_single_entry_posting_mutation();

CREATE TRIGGER se_postings_no_truncate BEFORE TRUNCATE ON se_postings
FOR EACH STATEMENT EXECUTE FUNCTION prevent_single_entry_posting_mutation();

CREATE TRIGGER se_posting_lines_immutable BEFORE UPDATE OR DELETE ON se_posting_lines
FOR EACH STATEMENT EXECUTE FUNCTION prevent_single_entry_posting_mutation();

CREATE TRIGGER se_posting_lines_no_truncate BEFORE TRUNCATE ON se_posting_lines
FOR EACH STATEMENT EXECUTE FUNCTION prevent_single_entry_posting_mutation();
