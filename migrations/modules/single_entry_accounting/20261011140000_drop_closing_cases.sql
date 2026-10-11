-- Closing operations are described by their signed tax allocations, document
-- and reason; the engine no longer classifies them by legal case.
ALTER TABLE single_entry_journal DROP COLUMN closing_case;
ALTER TABLE single_entry_register_movements DROP COLUMN closing_case;
