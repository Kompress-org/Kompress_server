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
 accounting_date      DATE                 Date the transaction applies to,
                                           defaults to current UTC date
───────────────────  ───────────────────  ──────────────────────────────────────
 total_debit          NUMERIC              Sum of active debit lines
───────────────────  ───────────────────  ──────────────────────────────────────
 total_credit         NUMERIC              Sum of active credit lines
───────────────────  ───────────────────  ──────────────────────────────────────
 active_line_count    BIGINT               Number of non-deleted lines
───────────────────  ───────────────────  ──────────────────────────────────────
 balance              generated NUMERIC    total_credit - total_debit
───────────────────  ───────────────────  ──────────────────────────────────────
 closed               generated BOOLEAN    Whether closed_at is set
───────────────────  ───────────────────  ──────────────────────────────────────
 closed_at            TIMESTAMPTZ          When journal was finalized
───────────────────  ───────────────────  ──────────────────────────────────────
 closed_by_user_id    UUID                 User who closed it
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
- A closed journal must be balanced (total_debit = total_credit).
- closed_at and closed_by_user_id must either both be set or both be absent.
- balance and closed are calculated by PostgreSQL and cannot be supplied manually.
- closed journals cannot be mutated (enforced by trigger). They can be reopened while their
  accounting period is still open.

The application performs the stronger currency validation through rusty-money; the database only checks the three-
uppercase-letter format.

Closed journals may be reopened (closed_at and closed_by_user_id cleared), making them mutable again.
Reopening is only permitted while the journal's accounting period is still open.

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
 amount                        NUMERIC            Positive monetary amount in
                                                   the profile's book currency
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
 original_amount               NUMERIC            Original amount in the case's currency
────────────────────────────  ─────────────────  ─────────────────────────────────
 original_currency             TEXT               Three-letter code of the case's currency
────────────────────────────  ─────────────────  ─────────────────────────────────
 conversion_evidence_id        BIGINT             ECB conversion evidence record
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
- The three conversion evidence fields must either all be present or all absent:
    - Line posted directly in the profile's book currency: all absent.
    - Line converted from a foreign currency: all present.
- original_amount must be positive when present.
- original_currency must match ^[A-Z]{3}$ when present.

Currency is deliberately absent here. Every line inherits its parent journal's currency.
The profile's book currency is stored as base_currency on the general_ledger table definition.
When a journal line arrives in a currency other than the book currency, the amount stored in
the amount column is the converted euro value (using ECB reference rates), while the original
amount, currency, and conversion evidence are retained in the three evidence columns.

## 3. accounting_periods

Accounting periods lock date ranges inside a profile and freeze account sums without
replacing the live accounts projection.

 Column               PostgreSQL type      Purpose
━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 id                   BIGSERIAL            Period identifier
───────────────────  ───────────────────  ──────────────────────────────────────
 schema_id            BIGINT               Owning profile
───────────────────  ───────────────────  ──────────────────────────────────────
 period_start         DATE                 Inclusive start of the range
───────────────────  ───────────────────  ──────────────────────────────────────
 period_end           DATE                 Inclusive end of the range
───────────────────  ───────────────────  ──────────────────────────────────────
 status               TEXT                 open, closed, or approved
───────────────────  ───────────────────  ──────────────────────────────────────
 previous_period_id   BIGINT               Preceding period in the carry chain
───────────────────  ───────────────────  ──────────────────────────────────────
 closed_at            TIMESTAMPTZ          When the period was closed
───────────────────  ───────────────────  ──────────────────────────────────────
 closed_by_user_id    UUID                 User who closed it
───────────────────  ───────────────────  ──────────────────────────────────────
 approved_at          TIMESTAMPTZ          When the period was approved
───────────────────  ───────────────────  ──────────────────────────────────────
 approved_by_user_id  UUID                 User who approved it
───────────────────  ───────────────────  ──────────────────────────────────────
 created_at           TIMESTAMPTZ          Creation timestamp
───────────────────  ───────────────────  ──────────────────────────────────────
 updated_at           TIMESTAMPTZ          Last update timestamp

Important constraints:

- period_end must be >= period_start.
- Status must be consistent with the timestamp fields:
    - open: closed_at, closed_by_user_id, approved_at, and approved_by_user_id are all NULL.
    - closed: closed_at and closed_by_user_id are set; approved_at and approved_by_user_id are NULL.
    - approved: all four timestamp/user fields are set.
- Periods for the same profile cannot overlap (exclusion constraint with gist).
- Each profile has at most one root period (previous_period_id IS NULL).
- Each period has at most one successor.

## 4. accounting_period_balances

Snapshot of account sums for a closed or approved period.

 Column               PostgreSQL type      Purpose
━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 period_id            BIGINT               Parent accounting period
───────────────────  ───────────────────  ──────────────────────────────────────
 account_code         TEXT                 Account code
───────────────────  ───────────────────  ──────────────────────────────────────
 currency             TEXT                 Three-letter currency code
───────────────────  ───────────────────  ──────────────────────────────────────
 opening_balance      NUMERIC              Balance carried from previous period
───────────────────  ───────────────────  ──────────────────────────────────────
 period_debit         NUMERIC              Total debit in this period
───────────────────  ───────────────────  ──────────────────────────────────────
 period_credit        NUMERIC              Total credit in this period
───────────────────  ───────────────────  ──────────────────────────────────────
 closing_balance      NUMERIC              opening_balance + period_debit - period_credit
───────────────────  ───────────────────  ──────────────────────────────────────
 created_at           TIMESTAMPTZ          Creation timestamp

Important constraints:

- Primary key is (period_id, account_code, currency).
- period_debit and period_credit cannot be negative.
- account_code must be trimmed and non-empty.
- Currency must match ^[A-Z]{3}$.

## Generated indexes

For general_ledger:

- (created_at, id) for chronological listing.
- (accounting_date, id) for period-scoped queries.
- Partial index on id WHERE balance <> 0 for finding unbalanced journals.
- Unique index/constraint on journal_name.

For journal_lines:

- (account_code, journal_entry_id) for account lookups.
- (source_table_definition_id, source_record_id) for source tracing.
- Unique partial index on the source pair where deleted = false.
- Unique (journal_entry_id, line_number).

For accounting_periods:

- (schema_id, period_start) for profile-period lookups.
- Unique partial index on schema_id WHERE previous_period_id IS NULL (one root).
- Unique partial index on previous_period_id (one successor).
- Exclusion constraint on (schema_id, daterange(period_start, period_end)) for non-overlap.

For accounting_period_balances:

- (account_code, currency) for account filtering.
