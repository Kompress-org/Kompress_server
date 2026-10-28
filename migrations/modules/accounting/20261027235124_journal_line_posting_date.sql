-- Temporary upgrade migration. Once every database has run it, delete this file and
-- add posting_date DATE NOT NULL (and the index below) to the journal_lines table
-- in 20260720113853_create_double_entry_accounting.sql.
--
-- Existing lines never stored a date. Their posting date is the day they were
-- created, moved into the period of their journal.

ALTER TABLE journal_lines ADD COLUMN posting_date DATE;

-- The backfill changes closed journals and must not count as an edit.
ALTER TABLE journal_lines DISABLE TRIGGER journal_lines_enforce_mutable_journal;
ALTER TABLE journal_lines DISABLE TRIGGER journal_lines_bump_revision;

UPDATE journal_lines line
SET posting_date = LEAST(GREATEST(line.created_at::DATE, period.period_start), period.period_end)
FROM general_ledger journal
JOIN periods period ON period.schema_id = journal.schema_id AND period.id = journal.accounting_period_id
WHERE journal.schema_id = line.schema_id AND journal.id = line.journal_entry_id;

ALTER TABLE journal_lines ENABLE TRIGGER journal_lines_enforce_mutable_journal;
ALTER TABLE journal_lines ENABLE TRIGGER journal_lines_bump_revision;

ALTER TABLE journal_lines ALTER COLUMN posting_date SET NOT NULL;

CREATE INDEX journal_lines_posting_date ON journal_lines (schema_id, posting_date, journal_entry_id);
