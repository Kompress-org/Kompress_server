CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE accounting_periods (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    status TEXT NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'closed', 'approved')),
    previous_period_id BIGINT REFERENCES accounting_periods(id),
    closed_at TIMESTAMPTZ,
    closed_by_user_id UUID REFERENCES users(id),
    approved_at TIMESTAMPTZ,
    approved_by_user_id UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (period_end >= period_start),
    CHECK (
        (status = 'open'
            AND closed_at IS NULL AND closed_by_user_id IS NULL
            AND approved_at IS NULL AND approved_by_user_id IS NULL)
        OR (status = 'closed'
            AND closed_at IS NOT NULL AND closed_by_user_id IS NOT NULL
            AND approved_at IS NULL AND approved_by_user_id IS NULL)
        OR (status = 'approved'
            AND closed_at IS NOT NULL AND closed_by_user_id IS NOT NULL
            AND approved_at IS NOT NULL AND approved_by_user_id IS NOT NULL)
    )
);

CREATE INDEX accounting_periods_schema_start_idx
    ON accounting_periods (schema_id, period_start);

CREATE UNIQUE INDEX accounting_periods_one_root_per_schema
    ON accounting_periods (schema_id)
    WHERE previous_period_id IS NULL;

CREATE UNIQUE INDEX accounting_periods_one_successor
    ON accounting_periods (previous_period_id)
    WHERE previous_period_id IS NOT NULL;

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
                 ADD COLUMN IF NOT EXISTS accounting_date DATE',
            profile.profile_name
        );
        EXECUTE format(
            'UPDATE %I.general_ledger
                SET accounting_date = (created_at AT TIME ZONE ''UTC'')::DATE
              WHERE accounting_date IS NULL',
            profile.profile_name
        );
        EXECUTE format(
            'ALTER TABLE %I.general_ledger
                 ALTER COLUMN accounting_date
                     SET DEFAULT ((CURRENT_TIMESTAMP AT TIME ZONE ''UTC'')::DATE),
                 ALTER COLUMN accounting_date SET NOT NULL',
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


        UPDATE table_definitions
        SET columns = columns || jsonb_build_array(jsonb_build_object(
            'name', 'accounting_date',
            'field_type', 'DATE',
            'rounding', 0,
            'recompute_on_dependency_change', FALSE
        ))
        WHERE id = ledger_table_id
          AND NOT EXISTS (
              SELECT 1
              FROM jsonb_array_elements(columns) AS stored_column
              WHERE stored_column->>'name' = 'accounting_date'
          );

        INSERT INTO table_validation_rules (table_def_id, data_key, config)
        VALUES (
            ledger_table_id,
            'accounting_date',
            jsonb_build_object(
                'data_key', 'accounting_date',
                'limits', NULL,
                'pattern', NULL,
                'allowed_values', NULL,
                'external_validation_enabled', FALSE,
                'mask', NULL,
                'required', FALSE,
                'locked', FALSE
            )
        )
        ON CONFLICT (table_def_id, data_key) DO NOTHING;
    END LOOP;
END $$;
