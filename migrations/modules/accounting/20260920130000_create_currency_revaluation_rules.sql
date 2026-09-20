CREATE TABLE currency_revaluation_rules (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    account BIGINT NOT NULL,
    account_version BIGINT NOT NULL,
    mode TEXT NOT NULL,
    reason TEXT,
    adjustment_account BIGINT,
    adjustment_account_version BIGINT,
    gain_account BIGINT,
    gain_account_version BIGINT,
    loss_account BIGINT,
    loss_account_version BIGINT,
    policy TEXT,
    rate_source TEXT,
    period TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX currency_revaluation_rules_account
    ON currency_revaluation_rules (schema_id, account) WHERE deleted = FALSE;
CREATE INDEX currency_revaluation_rules_adjustment_account
    ON currency_revaluation_rules (schema_id, adjustment_account) WHERE deleted = FALSE;
CREATE INDEX currency_revaluation_rules_gain_account
    ON currency_revaluation_rules (schema_id, gain_account) WHERE deleted = FALSE;
CREATE INDEX currency_revaluation_rules_loss_account
    ON currency_revaluation_rules (schema_id, loss_account) WHERE deleted = FALSE;
