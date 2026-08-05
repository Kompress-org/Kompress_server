-- Foreign-currency quantities are a separate accounting dimension from the
-- profile's book-currency carrying amounts. They remain attached to the exact
-- denominated account and are never rolled up through the account hierarchy.
CREATE TABLE accounting_period_denomination_balances (
    period_id BIGINT NOT NULL REFERENCES accounting_periods(id) ON DELETE CASCADE,
    account_segments TEXT[] NOT NULL,
    denomination_currency TEXT NOT NULL,
    opening_quantity NUMERIC NOT NULL,
    period_debit_quantity NUMERIC NOT NULL CHECK (period_debit_quantity >= 0),
    period_credit_quantity NUMERIC NOT NULL CHECK (period_credit_quantity >= 0),
    closing_quantity NUMERIC NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (period_id, account_segments, denomination_currency),
    CHECK (cardinality(account_segments) > 0),
    CHECK (denomination_currency ~ '^[A-Z]{3}$')
);

CREATE INDEX accounting_period_denomination_balances_account_idx
    ON accounting_period_denomination_balances (
        account_segments, denomination_currency
    );

-- Existing closed periods predate this snapshot dimension. Leaving the marker
-- false makes them fail closed instead of treating a missing snapshot as zero.
ALTER TABLE accounting_periods
    ADD COLUMN denomination_balances_frozen BOOLEAN NOT NULL DEFAULT FALSE;
