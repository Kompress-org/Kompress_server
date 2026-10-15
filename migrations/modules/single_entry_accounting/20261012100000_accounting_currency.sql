-- Books are kept in the profile accounting currency, as in double-entry, so
-- accounting values no longer name EUR.
ALTER TABLE single_entry_posting_lines RENAME COLUMN amount_eur TO amount_accounting;
ALTER TABLE single_entry_inventory_count_lines RENAME COLUMN book_value_eur TO book_value_accounting;
ALTER TABLE single_entry_inventory_count_lines RENAME COLUMN counted_value_eur TO counted_value_accounting;
