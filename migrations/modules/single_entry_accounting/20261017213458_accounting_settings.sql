CREATE TABLE single_entry_settings_history (
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    revision BIGINT NOT NULL,
    allow_reopening BOOLEAN NOT NULL,
    transit_line_id BIGINT,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (schema_id, revision),
    FOREIGN KEY (schema_id, transit_line_id) REFERENCES single_entry_form_lines(schema_id, id)
);

CREATE TABLE single_entry_cash_account_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    account_id BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, account_id) REFERENCES single_entry_cash_accounts(schema_id, id)
);

CREATE TABLE single_entry_comparatives_history (
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    balances JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (schema_id, period_id, revision),
    FOREIGN KEY (schema_id, period_id) REFERENCES single_entry_periods(schema_id, id)
);
