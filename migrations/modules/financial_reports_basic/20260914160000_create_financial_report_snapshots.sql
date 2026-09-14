-- Private module storage: deliberately absent from the generic table-data API.
CREATE TABLE financial_report_snapshots (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    period_id BIGINT NOT NULL,
    account_catalogue_id BIGINT NOT NULL,
    period_start TEXT NOT NULL,
    period_end TEXT NOT NULL,
    calculation_version INTEGER NOT NULL,
    report_bytes BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_by UUID NOT NULL
);

CREATE INDEX financial_report_snapshots_profile_page
    ON financial_report_snapshots (schema_id, id DESC);
