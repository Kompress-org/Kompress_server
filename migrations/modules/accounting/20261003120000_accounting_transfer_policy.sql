CREATE TABLE accounting_transfer_policy (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    automatic_closing BOOLEAN NOT NULL DEFAULT TRUE,
    allow_same_account BOOLEAN NOT NULL DEFAULT TRUE,
    allow_different_account BOOLEAN NOT NULL DEFAULT TRUE,
    close_assets BOOLEAN NOT NULL DEFAULT FALSE,
    close_liabilities BOOLEAN NOT NULL DEFAULT FALSE,
    close_expenses BOOLEAN NOT NULL DEFAULT TRUE,
    close_revenue BOOLEAN NOT NULL DEFAULT TRUE,
    close_unclassified BOOLEAN NOT NULL DEFAULT FALSE,
    destination_assets BOOLEAN NOT NULL DEFAULT FALSE,
    destination_liabilities BOOLEAN NOT NULL DEFAULT TRUE,
    destination_expenses BOOLEAN NOT NULL DEFAULT FALSE,
    destination_revenue BOOLEAN NOT NULL DEFAULT FALSE,
    destination_unclassified BOOLEAN NOT NULL DEFAULT TRUE,
    carry_source_assets BOOLEAN NOT NULL DEFAULT TRUE,
    carry_source_liabilities BOOLEAN NOT NULL DEFAULT TRUE,
    carry_source_expenses BOOLEAN NOT NULL DEFAULT TRUE,
    carry_source_revenue BOOLEAN NOT NULL DEFAULT TRUE,
    carry_source_unclassified BOOLEAN NOT NULL DEFAULT TRUE,
    carry_destination_assets BOOLEAN NOT NULL DEFAULT TRUE,
    carry_destination_liabilities BOOLEAN NOT NULL DEFAULT TRUE,
    carry_destination_expenses BOOLEAN NOT NULL DEFAULT TRUE,
    carry_destination_revenue BOOLEAN NOT NULL DEFAULT TRUE,
    carry_destination_unclassified BOOLEAN NOT NULL DEFAULT TRUE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX accounting_transfer_policy_singleton ON accounting_transfer_policy(schema_id) WHERE deleted = FALSE;

CREATE TABLE accounting_transfer_policy_history (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    policy JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE accounting_profit_loss_transfer_runs ADD COLUMN policy_snapshot JSONB;
