  ## 1. general_ledger

  This is the journal header table. One row represents one journal/accounting transaction.

   Column               PostgreSQL type      Purpose
  ━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   id                   BIGSERIAL            Journal identifier
  ───────────────────  ───────────────────  ──────────────────────────────────────
   journal_name         TEXT                 Unique journal name, 1–10 characters
  ───────────────────  ───────────────────  ──────────────────────────────────────
   currency             TEXT                 Three-letter currency code
  ───────────────────  ───────────────────  ──────────────────────────────────────
   description          TEXT                 Journal description
  ───────────────────  ───────────────────  ──────────────────────────────────────
   total_debit          NUMERIC              Sum of active debit lines
  ───────────────────  ───────────────────  ──────────────────────────────────────
   total_credit         NUMERIC              Sum of active credit lines
  ───────────────────  ───────────────────  ──────────────────────────────────────
   active_line_count    BIGINT               Number of non-deleted lines
  ───────────────────  ───────────────────  ──────────────────────────────────────
   balance              generated NUMERIC    total_credit - total_debit
  ───────────────────  ───────────────────  ──────────────────────────────────────
   locked_at            TIMESTAMPTZ          When journal was finalized
  ───────────────────  ───────────────────  ──────────────────────────────────────
   locked               generated BOOLEAN    Whether locked_at is set
  ───────────────────  ───────────────────  ──────────────────────────────────────
   locked_by_user_id    UUID                 User who locked it
  ───────────────────  ───────────────────  ──────────────────────────────────────
   created_at           TIMESTAMPTZ          Creation timestamp
  ───────────────────  ───────────────────  ──────────────────────────────────────
   deleted              BOOLEAN              Permanently constrained to false
  ───────────────────  ───────────────────  ──────────────────────────────────────
   row_revision         BIGINT               Permanently constrained to 1

  Important constraints:

  - journal_name must be trimmed, non-empty, at most 10 characters and unique within the profile.
  - Currency must match [A-Z]{3} at the database level.
  - Totals and line count cannot be negative.
  - A locked journal must be balanced.
  - locked_at and locked_by_user_id must either both be set or both be absent.
  - balance and locked are calculated by PostgreSQL and cannot be supplied manually.

  The application performs the stronger currency validation through rusty-money; the database only checks the three-
  uppercase-letter format.

  ## 2. journal_lines

  This contains individual debit and credit lines.

   Column                        PostgreSQL type    Purpose
  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   id                            BIGSERIAL          Line identifier
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   journal_entry_id              BIGINT             Parent general_ledger.id
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   line_number                   INTEGER            Position inside the journal
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   account_code                  TEXT               Account receiving the posting
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   side                          TEXT               debit or credit
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   amount                        NUMERIC            Positive monetary amount
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   description                   TEXT               Line description
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   source_table_definition_id    BIGINT             Source business table
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   source_record_id              BIGINT             Source row
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   source_row_revision           BIGINT             Revision that produced the line
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   deleted                       BOOLEAN            Soft-deletion state
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   deleted_at                    TIMESTAMPTZ        Soft-deletion timestamp
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   row_revision                  BIGINT             Line revision
  ────────────────────────────  ─────────────────  ─────────────────────────────────
   created_at                    TIMESTAMPTZ        Creation timestamp

  Important constraints:

  - Every line belongs to an existing journal.
  - line_number must be positive and unique within the journal.
  - amount must be positive.
  - side must be exactly debit or credit.
  - account_code cannot be empty.
  - The three source fields must either all be present or all absent:
      - Automatic line: all present.
      - Manually posted line: all absent.

  - Only one non-deleted automatically generated line may exist for a source record.

  Currency is deliberately absent here. Every line inherits its parent journal’s currency.

  ## Generated indexes

  For general_ledger:

  - (created_at, id) for chronological listing.
  - Partial index on id WHERE balance <> 0 for finding unbalanced journals.
  - Unique index/constraint on journal_name.

  For journal_lines:

  - (account_code, journal_entry_id) for account lookups.
  - (source_table_definition_id, source_record_id) for source tracing.
  - Unique partial index on the source pair where deleted = false.
  - Unique (journal_entry_id, line_number).
