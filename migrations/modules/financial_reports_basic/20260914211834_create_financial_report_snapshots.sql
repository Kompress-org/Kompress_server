-- Private module storage: deliberately absent from the generic table-data API.
-- Finalized reports never change; the trigger enforces that for every writer.
-- No cascade from schemas: a profile with finalized reports stays.
CREATE TABLE financial_report_snapshots (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    period_id BIGINT NOT NULL,
    account_catalogue_id BIGINT NOT NULL,
    period_start TEXT NOT NULL,
    period_end TEXT NOT NULL,
    calculation_version INTEGER NOT NULL,
    report_bytes BYTEA NOT NULL,
    report_sha256 TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_by UUID NOT NULL
);

CREATE INDEX financial_report_snapshots_profile_page
    ON financial_report_snapshots (schema_id, id DESC);

CREATE FUNCTION prevent_financial_report_snapshot_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Finalized financial reports cannot be changed or deleted'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER financial_report_snapshots_immutable BEFORE UPDATE OR DELETE ON financial_report_snapshots
FOR EACH STATEMENT EXECUTE FUNCTION prevent_financial_report_snapshot_mutation();

CREATE TRIGGER financial_report_snapshots_no_truncate BEFORE TRUNCATE ON financial_report_snapshots
FOR EACH STATEMENT EXECUTE FUNCTION prevent_financial_report_snapshot_mutation();
