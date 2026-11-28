CREATE TABLE row_audit_events (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    table_definition_id BIGINT REFERENCES table_definitions(id) ON DELETE RESTRICT,
    row_id BIGINT,
    event_kind TEXT NOT NULL CHECK (event_kind IN (
        'row_created', 'row_updated', 'version_snapshotted',
        'row_frozen', 'row_unfrozen', 'row_sealed',
        'row_retired', 'row_unretired', 'row_soft_deleted',
        'period_closed', 'period_reopened', 'profile_approved'
    )),
    actor_id UUID REFERENCES users(id) ON DELETE SET NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    row_revision BIGINT CHECK (row_revision IS NULL OR row_revision >= 1),
    version_number BIGINT CHECK (version_number IS NULL OR version_number >= 1),
    reason TEXT NOT NULL DEFAULT '',
    details JSONB NOT NULL DEFAULT '{}'::JSONB
);

CREATE INDEX row_audit_events_target
    ON row_audit_events (schema_id, table_definition_id, row_id, occurred_at DESC);
CREATE INDEX row_audit_events_schema_time
    ON row_audit_events (schema_id, occurred_at DESC);

CREATE FUNCTION reject_row_audit_event_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Row audit events are immutable' USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER row_audit_events_immutable
BEFORE UPDATE OR DELETE OR TRUNCATE ON row_audit_events
FOR EACH STATEMENT EXECUTE FUNCTION reject_row_audit_event_mutation();
