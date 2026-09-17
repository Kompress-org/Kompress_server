CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE accounting_periods (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    period_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    previous_period_id BIGINT REFERENCES accounting_periods(id),
    financial_year_id BIGINT,
    UNIQUE (schema_id, id),
    CONSTRAINT accounting_periods_financial_year_fk
        FOREIGN KEY (schema_id, financial_year_id) REFERENCES accounting_periods(schema_id, id),
    closed_at TIMESTAMPTZ,
    closed_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- Denominated (foreign-currency) totals for a closed period are frozen once
    -- the marker is set; false by default so a missing snapshot fails closed
    -- instead of reading as zero.
    denomination_balances_frozen BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (period_end >= period_start),
    CONSTRAINT accounting_periods_not_own_predecessor
        CHECK (previous_period_id IS DISTINCT FROM id),
    CONSTRAINT accounting_periods_period_type
        CHECK (period_type IN ('month', 'year', 'partial')),
    CONSTRAINT accounting_periods_status
        CHECK (status IN ('open', 'closed')),
    CONSTRAINT accounting_periods_close_record CHECK (
        (status = 'open' AND closed_at IS NULL AND closed_by IS NULL)
        OR (status = 'closed' AND closed_at IS NOT NULL AND closed_by IS NOT NULL)
    ),
    CONSTRAINT accounting_periods_no_overlap EXCLUDE USING gist (
        schema_id WITH =,
        (COALESCE(financial_year_id, 0)) WITH =,
        daterange(period_start, period_end, '[]') WITH &&
    )
);

CREATE INDEX accounting_periods_schema_start_idx
    ON accounting_periods (schema_id, period_start);

CREATE UNIQUE INDEX accounting_periods_one_financial_year_per_profile
    ON accounting_periods (schema_id)
    WHERE financial_year_id IS NULL;

CREATE UNIQUE INDEX accounting_periods_one_root_per_scope
    ON accounting_periods (schema_id, COALESCE(financial_year_id, 0))
    WHERE previous_period_id IS NULL;

CREATE UNIQUE INDEX accounting_periods_one_successor_per_scope
    ON accounting_periods (previous_period_id, COALESCE(financial_year_id, 0))
    WHERE previous_period_id IS NOT NULL;

-- Frozen per-account totals retain the root-to-leaf path so a closed period's
-- numbers stay stable if the live account hierarchy is later restructured.
CREATE TABLE accounting_period_balances (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    period_id BIGINT NOT NULL,
    FOREIGN KEY (schema_id, period_id) REFERENCES accounting_periods(schema_id, id) ON DELETE CASCADE,
    account_segments TEXT[] NOT NULL,
    currency TEXT NOT NULL,
    opening_balance NUMERIC NOT NULL,
    -- Journal lines carry a side plus a signed amount, so a period's debit or
    -- credit total can be negative once contra lines are posted.
    period_debit NUMERIC NOT NULL,
    period_credit NUMERIC NOT NULL,
    closing_balance NUMERIC NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (period_id, account_segments, currency),
    CHECK (cardinality(account_segments) > 0),
    CHECK (currency ~ '^[A-Z]{3}$')
);

CREATE INDEX accounting_period_balances_account_idx
    ON accounting_period_balances (account_segments, currency);

CREATE INDEX accounting_period_balances_profile ON accounting_period_balances (schema_id, id);
