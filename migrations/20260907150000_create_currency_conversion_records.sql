CREATE TABLE currency_conversion_records (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    module_id TEXT NOT NULL,
    table_definition_id BIGINT REFERENCES table_definitions(id) ON DELETE RESTRICT,
    record_id BIGINT,
    row_revision BIGINT,
    column_physical_name TEXT,
    operation_name TEXT,
    operation_reference TEXT,
    original_amount NUMERIC NOT NULL,
    original_currency TEXT NOT NULL,
    accounting_amount NUMERIC NOT NULL,
    accounting_currency TEXT NOT NULL,
    conversion_basis_date DATE NOT NULL,
    rounding_method TEXT NOT NULL,
    source_id TEXT NOT NULL,
    determination_method TEXT NOT NULL,
    conversion_context TEXT NOT NULL,
    rate_date DATE,
    accounting_units NUMERIC,
    foreign_units NUMERIC,
    selection_reason TEXT NOT NULL,
    provider_evidence JSONB NOT NULL,
    requested_selection JSONB,
    selected_by_user_id UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX currency_conversion_records_target
    ON currency_conversion_records (table_definition_id, record_id, column_physical_name, id DESC);
CREATE INDEX currency_conversion_records_operation
    ON currency_conversion_records (schema_id, operation_name, operation_reference, id DESC);

INSERT INTO currency_conversion_records (
    id, schema_id, module_id, table_definition_id, record_id, row_revision,
    column_physical_name, original_amount, original_currency, accounting_amount,
    accounting_currency, conversion_basis_date, rounding_method, source_id,
    determination_method, conversion_context, rate_date, accounting_units,
    foreign_units, selection_reason, provider_evidence, selected_by_user_id, created_at
)
SELECT
    evidence.id, definition.schema_id, 'exchange_rates', evidence.table_definition_id,
    evidence.record_id, evidence.row_revision, evidence.column_physical_name,
    evidence.original_amount, evidence.original_currency, evidence.accounting_amount,
    evidence.accounting_currency, evidence.conversion_basis_date, evidence.rounding_method,
    evidence.source_id, evidence.determination_method, evidence.conversion_context,
    evidence.rate_date, evidence.accounting_units, evidence.foreign_units,
    evidence.selection_reason,
    jsonb_build_object(
        'version', 1,
        'official_observation_id', evidence.official_observation_id,
        'observation_hash', observation.observation_hash,
        'source_payload_hash', observation.source_payload_hash,
        'rate_fetched_at', observation.fetched_at,
        'import_batch_id', observation.import_batch_id,
        'source_endpoint', batch.endpoint,
        'custom_rate_table_definition_id', evidence.custom_rate_table_definition_id,
        'custom_rate_record_id', evidence.custom_rate_record_id,
        'custom_rate_row_revision', evidence.custom_rate_row_revision,
        'custom_rate_note', evidence.custom_rate_note
    ),
    evidence.selected_by_user_id, evidence.created_at
FROM exchange_rate_conversion_evidence evidence
JOIN table_definitions definition
    ON definition.id = evidence.table_definition_id
LEFT JOIN official_direct_rate_observations observation
    ON observation.id = evidence.official_observation_id
LEFT JOIN exchange_rate_import_batches batch
    ON batch.id = observation.import_batch_id;

SELECT setval(
    pg_get_serial_sequence('currency_conversion_records', 'id'),
    COALESCE((SELECT MAX(id) FROM currency_conversion_records), 1),
    EXISTS (SELECT 1 FROM currency_conversion_records)
);

DO $$
DECLARE
    target RECORD;
    control_schema TEXT := current_schema();
BEGIN
    FOR target IN
        SELECT schema.name AS schema_name, definition.table_name
        FROM table_definitions definition
        JOIN schemas schema ON schema.id = definition.schema_id
        WHERE definition.table_kind = 'system' AND definition.table_name = 'journal_lines'
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.%I DROP CONSTRAINT journal_lines_conversion_evidence_fk,
             ADD CONSTRAINT journal_lines_conversion_evidence_fk
             FOREIGN KEY (conversion_evidence_id) REFERENCES %I.currency_conversion_records(id)
             ON DELETE RESTRICT',
            target.schema_name, target.table_name, control_schema
        );
    END LOOP;
END;
$$;

CREATE FUNCTION reject_currency_conversion_mutation() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Currency conversion records are immutable' USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER currency_conversion_records_append_only
BEFORE UPDATE OR DELETE ON currency_conversion_records
FOR EACH ROW EXECUTE FUNCTION reject_currency_conversion_mutation();

CREATE TRIGGER currency_conversion_records_no_truncate
BEFORE TRUNCATE ON currency_conversion_records
FOR EACH STATEMENT EXECUTE FUNCTION reject_currency_conversion_mutation();
