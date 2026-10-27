CREATE TABLE pl_transfers (
    id BIGSERIAL PRIMARY KEY,
    period_id BIGINT NOT NULL REFERENCES periods(id) ON DELETE CASCADE,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    journal_id BIGINT,
    reversal_journal_id BIGINT,
    evidence JSONB NOT NULL,
    policy_snapshot JSONB,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reversed_at TIMESTAMPTZ,
    reversed_by UUID REFERENCES users(id)
);

CREATE UNIQUE INDEX accounting_profit_loss_transfer_active_period
    ON pl_transfers(period_id) WHERE reversed_at IS NULL;
CREATE INDEX accounting_profit_loss_transfer_journals
    ON pl_transfers(schema_id, journal_id);
