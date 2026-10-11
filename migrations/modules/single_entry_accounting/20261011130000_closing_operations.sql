-- The legal case of a closing operation (decree MF/27076/2007-74). The rules of
-- each case are checked in Rust when an entry or movement is written.
ALTER TABLE single_entry_journal ADD COLUMN closing_case TEXT;
-- A closing operation booked on the closing date for a settlement made earlier.
ALTER TABLE single_entry_journal ADD COLUMN closes_entry_id BIGINT;
ALTER TABLE single_entry_journal ADD FOREIGN KEY (schema_id, closes_entry_id) REFERENCES single_entry_journal(schema_id, id);
-- One closing operation per settlement, also under concurrent writers.
ALTER TABLE single_entry_journal ADD UNIQUE (schema_id, closes_entry_id);

ALTER TABLE single_entry_register_movements ADD COLUMN closing_case TEXT;

-- Existing closing adjustments were tax depreciation, the only case allowed so far.
UPDATE single_entry_journal SET closing_case = 'depreciation'
WHERE kind = 'closing_adjustment' AND id IN (SELECT journal_entry_id FROM single_entry_register_movements WHERE journal_entry_id IS NOT NULL);
UPDATE single_entry_register_movements SET closing_case = 'depreciation' WHERE journal_entry_id IS NOT NULL;
UPDATE single_entry_journal SET closing_case = 'other' WHERE kind = 'closing_adjustment' AND closing_case IS NULL;

-- Results of the physical and documentary count (inventarizácia) for a period.
-- A count is immutable; a later count of the same period supersedes it.
CREATE TABLE single_entry_inventory_counts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    counted_on DATE NOT NULL,
    document_number TEXT NOT NULL,
    responsible TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, period_id) REFERENCES single_entry_periods(schema_id, id),
    UNIQUE (schema_id, id)
);

CREATE TABLE single_entry_inventory_count_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    count_id BIGINT NOT NULL,
    item_id BIGINT NOT NULL,
    book_quantity NUMERIC NOT NULL,
    book_value_eur NUMERIC NOT NULL,
    counted_quantity NUMERIC NOT NULL,
    counted_value_eur NUMERIC NOT NULL,
    FOREIGN KEY (schema_id, count_id) REFERENCES single_entry_inventory_counts(schema_id, id),
    FOREIGN KEY (schema_id, item_id) REFERENCES single_entry_register_items(schema_id, id),
    UNIQUE (count_id, item_id)
);
