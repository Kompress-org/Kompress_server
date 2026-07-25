CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE accounting_periods (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    status TEXT NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'locked')),
    previous_period_id BIGINT REFERENCES accounting_periods(id),
    locked_at TIMESTAMPTZ,
    locked_by_user_id UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (period_end >= period_start),
    CHECK (
        (status = 'open' AND locked_at IS NULL AND locked_by_user_id IS NULL)
        OR (status = 'locked' AND locked_at IS NOT NULL AND locked_by_user_id IS NOT NULL)
    )
);

CREATE INDEX accounting_periods_schema_start_idx
    ON accounting_periods (schema_id, period_start);

ALTER TABLE accounting_periods
    ADD CONSTRAINT accounting_periods_no_overlap
    EXCLUDE USING gist (
        schema_id WITH =,
        daterange(period_start, period_end, '[]') WITH &&
    );

CREATE TABLE accounting_period_balances (
    period_id BIGINT NOT NULL REFERENCES accounting_periods(id) ON DELETE CASCADE,
    account_code TEXT NOT NULL,
    currency TEXT NOT NULL,
    opening_balance NUMERIC NOT NULL,
    period_debit NUMERIC NOT NULL CHECK (period_debit >= 0),
    period_credit NUMERIC NOT NULL CHECK (period_credit >= 0),
    closing_balance NUMERIC NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (period_id, account_code, currency),
    CHECK (account_code = btrim(account_code) AND length(account_code) > 0),
    CHECK (currency ~ '^[A-Z]{3}$')
);

CREATE INDEX accounting_period_balances_account_idx
    ON accounting_period_balances (account_code, currency);

-- Upgrade existing profile ledgers and managed-column metadata.
DO $$
DECLARE
    profile RECORD;
    ledger_table_id BIGINT;
    next_ordinal INTEGER;
BEGIN
    FOR profile IN
        SELECT schema_meta.id AS schema_id, schema_meta.name AS profile_name
        FROM schemas schema_meta
        JOIN table_definitions definition
          ON definition.schema_id = schema_meta.id
         AND definition.table_name = 'general_ledger'
         AND definition.table_kind = 'system'
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.general_ledger
                 ADD COLUMN IF NOT EXISTS accounting_date DATE NOT NULL DEFAULT CURRENT_DATE',
            profile.profile_name
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS general_ledger_accounting_date
                 ON %I.general_ledger (accounting_date, id)',
            profile.profile_name
        );

        SELECT definition.id
        INTO ledger_table_id
        FROM table_definitions definition
        WHERE definition.schema_id = profile.schema_id
          AND definition.table_name = 'general_ledger'
          AND definition.table_kind = 'system';

        IF ledger_table_id IS NULL THEN
            CONTINUE;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM table_definition_columns
            WHERE table_definition_id = ledger_table_id
              AND physical_name = 'accounting_date'
        ) THEN
            SELECT COALESCE(MAX(ordinal), 0) + 1
            INTO next_ordinal
            FROM table_definition_columns
            WHERE table_definition_id = ledger_table_id;

            INSERT INTO table_definition_columns (
                table_definition_id,
                ordinal,
                physical_name,
                display_name,
                field_type,
                rounding
            ) VALUES (
                ledger_table_id,
                next_ordinal,
                'accounting_date',
                'accounting_date',
                'DATE',
                'none'
            );
        END IF;
    END LOOP;
END $$;
