CREATE TABLE ecb_import_batches (
    id BIGSERIAL PRIMARY KEY,
    requested_from DATE NOT NULL,
    requested_through DATE NOT NULL,
    endpoint TEXT NOT NULL CHECK (BTRIM(endpoint) <> ''),
    status TEXT NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'succeeded', 'failed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    verified_through_date DATE,
    source_payload_hash TEXT
        CHECK (source_payload_hash ~ '^[0-9a-f]{64}$'),
    observation_count INTEGER CHECK (observation_count >= 0),
    inserted_observation_count INTEGER
        CHECK (inserted_observation_count >= 0),
    error_message TEXT,
    CHECK (requested_from <= requested_through)
);

CREATE INDEX idx_ecb_import_batches_verified_coverage
    ON ecb_import_batches
       (verified_through_date DESC, completed_at DESC, id DESC)
    WHERE status = 'succeeded';

CREATE INDEX idx_ecb_import_batches_latest_attempt
    ON ecb_import_batches (started_at DESC, id DESC);

CREATE UNIQUE INDEX idx_ecb_import_batches_one_running
    ON ecb_import_batches ((TRUE))
    WHERE status = 'running';

CREATE INDEX idx_ecb_import_batches_payload_hash
    ON ecb_import_batches (source_payload_hash)
    WHERE source_payload_hash IS NOT NULL;

COMMENT ON COLUMN ecb_import_batches.verified_through_date IS
    'Latest date covered by a successful, fully parsed ECB response. A response with no observations may advance coverage only when ECB authoritatively returned no fixture; network and parsing failures must fail the batch.';

COMMENT ON COLUMN ecb_import_batches.inserted_observation_count IS
    'Number of new immutable observations owned by this batch. It may be lower than observation_count when ON CONFLICT DO NOTHING skips observations retained from an earlier batch.';

CREATE FUNCTION enforce_ecb_import_batch_immutability()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'ECB import batches are audit records and cannot be deleted'
            USING ERRCODE = '55000';
    END IF;

    IF OLD.status <> 'running' THEN
        RAISE EXCEPTION 'Completed ECB import batches are immutable'
            USING ERRCODE = '55000';
    END IF;

    IF ROW(
        NEW.id,
        NEW.requested_from,
        NEW.requested_through,
        NEW.endpoint,
        NEW.started_at
    ) IS DISTINCT FROM ROW(
        OLD.id,
        OLD.requested_from,
        OLD.requested_through,
        OLD.endpoint,
        OLD.started_at
    ) THEN
        RAISE EXCEPTION 'An ECB import batch may only transition from running to a terminal status'
            USING ERRCODE = '55000';
    END IF;

    IF NEW.status = 'running' THEN
        RAISE EXCEPTION 'An ECB import batch update must complete the batch'
            USING ERRCODE = '55000';
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER ecb_import_batches_immutable_after_completion
BEFORE UPDATE OR DELETE ON ecb_import_batches
FOR EACH ROW
EXECUTE FUNCTION enforce_ecb_import_batch_immutability();

CREATE TABLE ecb_reference_rate_observations (
    id BIGSERIAL PRIMARY KEY,
    rate_date DATE NOT NULL,
    currency TEXT NOT NULL
        CHECK (currency ~ '^[A-Z]{3}$'),
    units_per_eur NUMERIC NOT NULL
        CHECK (units_per_eur > 0),
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source_payload_hash TEXT NOT NULL
        CHECK (source_payload_hash ~ '^[0-9a-f]{64}$'),
    observation_hash TEXT NOT NULL
        CHECK (observation_hash ~ '^[0-9a-f]{64}$'),
    import_batch_id BIGINT NOT NULL
        REFERENCES ecb_import_batches(id) ON DELETE RESTRICT,
    UNIQUE (rate_date, currency, observation_hash)
);

CREATE TABLE ecb_currency_coverage (
    currency TEXT PRIMARY KEY CHECK (currency ~ '^[A-Z]{3}$'),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'complete')),
    requested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    verified_from_date DATE,
    verified_through_date DATE,
    completed_at TIMESTAMPTZ,
    CHECK (
        (status = 'pending' AND verified_from_date IS NULL
            AND verified_through_date IS NULL AND completed_at IS NULL)
        OR
        (status = 'complete' AND verified_from_date IS NOT NULL
            AND verified_through_date IS NOT NULL AND completed_at IS NOT NULL
            AND verified_from_date <= verified_through_date)
    )
);

COMMENT ON COLUMN ecb_reference_rate_observations.fetched_at IS
    'Database transaction timestamp for the observation import. Import lifecycle timestamps use CURRENT_TIMESTAMP consistently; do not mix clock_timestamp() into only part of the lifecycle.';

CREATE INDEX idx_ecb_reference_rate_observations_lookup
    ON ecb_reference_rate_observations
       (currency, rate_date DESC, fetched_at DESC, id DESC);

CREATE INDEX idx_ecb_reference_rate_observations_batch
    ON ecb_reference_rate_observations (import_batch_id);

CREATE FUNCTION prevent_ecb_reference_rate_observation_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'ECB reference-rate observations are immutable; insert a corrected observation instead'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER ecb_reference_rate_observations_append_only
BEFORE UPDATE OR DELETE ON ecb_reference_rate_observations
FOR EACH ROW
EXECUTE FUNCTION prevent_ecb_reference_rate_observation_mutation();

CREATE TABLE exchange_rate_conversion_evidence (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    record_id BIGINT NOT NULL,
    row_revision BIGINT NOT NULL CHECK (row_revision > 0),
    column_physical_name TEXT NOT NULL
        CHECK (BTRIM(column_physical_name) <> ''),
    original_amount NUMERIC NOT NULL,
    original_currency TEXT NOT NULL
        CHECK (original_currency ~ '^[A-Z]{3}$'),
    accounting_amount NUMERIC NOT NULL,
    accounting_currency TEXT NOT NULL CHECK (accounting_currency ~ '^[A-Z]{3}$'),
    accounting_units NUMERIC NOT NULL CHECK (accounting_units > 0),
    foreign_currency TEXT NOT NULL CHECK (foreign_currency ~ '^[A-Z]{3}$'),
    foreign_units NUMERIC NOT NULL CHECK (foreign_units > 0),
    source_id TEXT NOT NULL CHECK (BTRIM(source_id) <> ''),
    conversion_context TEXT NOT NULL
        CHECK (conversion_context IN (
            'ordinary_transaction',
            'financial_statement',
            'specific_publication_date',
            'manual_rate'
        )),
    conversion_basis_date DATE NOT NULL,
    determination_method TEXT NOT NULL
        CHECK (determination_method IN (
            'ecb_reference_rate',
            'custom_rate',
            'manual_rate'
        )),
    rounding_method TEXT NOT NULL
        CHECK (rounding_method = 'none'),
    rate_date DATE,
    rate_observation_id BIGINT
        REFERENCES ecb_reference_rate_observations(id) ON DELETE RESTRICT,
    custom_rate_table_definition_id BIGINT
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    custom_rate_record_id BIGINT CHECK (custom_rate_record_id > 0),
    custom_rate_row_revision BIGINT CHECK (custom_rate_row_revision > 0),
    custom_rate_note TEXT,
    selection_reason TEXT NOT NULL,
    selected_by_user_id UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT exchange_rate_evidence_exception_reason CHECK (
        conversion_context <> 'specific_publication_date'
        OR BTRIM(selection_reason) <> ''
    ),
    CONSTRAINT exchange_rate_evidence_provenance_exclusive CHECK (
        CASE determination_method
            WHEN 'ecb_reference_rate' THEN
                rate_observation_id IS NOT NULL
                AND rate_date IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
            WHEN 'custom_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND custom_rate_table_definition_id IS NOT NULL
                AND custom_rate_record_id IS NOT NULL
                AND custom_rate_row_revision IS NOT NULL
            WHEN 'manual_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
                AND BTRIM(selection_reason) <> ''
            ELSE FALSE
        END
    )
);

CREATE INDEX idx_exchange_rate_evidence_posted_value
    ON exchange_rate_conversion_evidence
       (table_definition_id, record_id, column_physical_name, created_at DESC, id DESC);

CREATE INDEX idx_exchange_rate_evidence_observation
    ON exchange_rate_conversion_evidence (rate_observation_id)
    WHERE rate_observation_id IS NOT NULL;

CREATE INDEX idx_exchange_rate_evidence_custom_rate
    ON exchange_rate_conversion_evidence (custom_rate_table_definition_id, custom_rate_record_id)
    WHERE custom_rate_table_definition_id IS NOT NULL;

COMMENT ON COLUMN exchange_rate_conversion_evidence.custom_rate_note IS
    'Copy of the note on the custom rate row at the moment of posting. The row stays editable, so the explanation is captured here rather than followed by reference.';

CREATE FUNCTION prevent_exchange_rate_evidence_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'ECB conversion evidence is immutable; insert explicit correction evidence instead'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER exchange_rate_conversion_evidence_append_only
BEFORE UPDATE OR DELETE ON exchange_rate_conversion_evidence
FOR EACH ROW
EXECUTE FUNCTION prevent_exchange_rate_evidence_mutation();

CREATE FUNCTION prevent_ecb_audit_truncation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'ECB audit tables cannot be truncated'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER ecb_import_batches_no_truncate
BEFORE TRUNCATE ON ecb_import_batches
FOR EACH STATEMENT
EXECUTE FUNCTION prevent_ecb_audit_truncation();

CREATE TRIGGER ecb_reference_rate_observations_no_truncate
BEFORE TRUNCATE ON ecb_reference_rate_observations
FOR EACH STATEMENT
EXECUTE FUNCTION prevent_ecb_audit_truncation();

CREATE TRIGGER exchange_rate_conversion_evidence_no_truncate
BEFORE TRUNCATE ON exchange_rate_conversion_evidence
FOR EACH STATEMENT
EXECUTE FUNCTION prevent_ecb_audit_truncation();
