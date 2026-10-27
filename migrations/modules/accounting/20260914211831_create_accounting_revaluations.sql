CREATE TABLE fx_runs (
    id BIGSERIAL PRIMARY KEY,
    period_id BIGINT NOT NULL REFERENCES periods(id) ON DELETE CASCADE,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    journal_id BIGINT,
    reversal_journal_id BIGINT,
    evidence JSONB NOT NULL,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reversed_at TIMESTAMPTZ,
    reversed_by UUID REFERENCES users(id)
);

CREATE UNIQUE INDEX accounting_revaluation_active_period
    ON fx_runs(period_id) WHERE reversed_at IS NULL;
CREATE INDEX accounting_revaluation_journals
    ON fx_runs(schema_id, journal_id);
