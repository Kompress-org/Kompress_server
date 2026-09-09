CREATE TABLE exchange_rate_import_batches (
    id BIGSERIAL PRIMARY KEY,
    source_id TEXT NOT NULL CHECK (BTRIM(source_id) <> ''),
    requested_from DATE NOT NULL,
    requested_through DATE NOT NULL,
    endpoint TEXT NOT NULL CHECK (BTRIM(endpoint) <> ''),
    status TEXT NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'succeeded', 'failed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    verified_through_date DATE,
    source_payload BYTEA,
    source_payload_hash TEXT CHECK (source_payload_hash ~ '^[0-9a-f]{64}$'),
    observation_count INTEGER CHECK (observation_count >= 0),
    inserted_observation_count INTEGER CHECK (inserted_observation_count >= 0),
    error_message TEXT,
    CHECK (requested_from <= requested_through),
    UNIQUE (id, source_id)
);

CREATE INDEX idx_exchange_rate_import_batches_verified_coverage
    ON exchange_rate_import_batches
       (source_id, verified_through_date DESC, completed_at DESC, id DESC)
    WHERE status = 'succeeded';
CREATE INDEX idx_exchange_rate_import_batches_latest_attempt
    ON exchange_rate_import_batches (source_id, started_at DESC, id DESC);
CREATE UNIQUE INDEX idx_exchange_rate_import_batches_one_running_per_source
    ON exchange_rate_import_batches (source_id) WHERE status = 'running';
CREATE INDEX idx_exchange_rate_import_batches_payload_hash
    ON exchange_rate_import_batches (source_id, source_payload_hash)
    WHERE source_payload_hash IS NOT NULL;

CREATE FUNCTION enforce_exchange_rate_import_batch_immutability()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Exchange-rate import batches are audit records and cannot be deleted'
            USING ERRCODE = '55000';
    END IF;
    IF OLD.status <> 'running' THEN
        RAISE EXCEPTION 'Completed exchange-rate import batches are immutable'
            USING ERRCODE = '55000';
    END IF;
    IF ROW(NEW.id, NEW.source_id, NEW.requested_from, NEW.requested_through,
           NEW.endpoint, NEW.started_at)
       IS DISTINCT FROM
       ROW(OLD.id, OLD.source_id, OLD.requested_from, OLD.requested_through,
           OLD.endpoint, OLD.started_at) THEN
        RAISE EXCEPTION 'An exchange-rate import batch may only transition to a terminal status'
            USING ERRCODE = '55000';
    END IF;
    IF NEW.status = 'running' THEN
        RAISE EXCEPTION 'An exchange-rate import batch update must complete the batch'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER exchange_rate_import_batches_immutable_after_completion
BEFORE UPDATE OR DELETE ON exchange_rate_import_batches
FOR EACH ROW EXECUTE FUNCTION enforce_exchange_rate_import_batch_immutability();

CREATE TABLE official_direct_rate_observations (
    id BIGSERIAL PRIMARY KEY,
    source_id TEXT NOT NULL CHECK (BTRIM(source_id) <> ''),
    rate_date DATE NOT NULL,
    accounting_currency TEXT NOT NULL CHECK (accounting_currency ~ '^[A-Z]{3}$'),
    accounting_units NUMERIC NOT NULL CHECK (accounting_units > 0),
    foreign_currency TEXT NOT NULL CHECK (foreign_currency ~ '^[A-Z]{3}$'),
    foreign_units NUMERIC NOT NULL CHECK (foreign_units > 0),
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source_record_key TEXT NOT NULL CHECK (BTRIM(source_record_key) <> ''),
    source_payload_hash TEXT NOT NULL CHECK (source_payload_hash ~ '^[0-9a-f]{64}$'),
    observation_hash TEXT NOT NULL CHECK (observation_hash ~ '^[0-9a-f]{64}$'),
    import_batch_id BIGINT NOT NULL,
    UNIQUE (id, source_id),
    UNIQUE (source_id, rate_date, accounting_currency, foreign_currency, observation_hash),
    FOREIGN KEY (import_batch_id, source_id)
        REFERENCES exchange_rate_import_batches(id, source_id) ON DELETE RESTRICT
);
CREATE INDEX idx_official_direct_rate_observations_lookup
    ON official_direct_rate_observations
       (source_id, accounting_currency, foreign_currency,
        rate_date DESC, fetched_at DESC, id DESC);
CREATE INDEX idx_official_direct_rate_observations_batch
    ON official_direct_rate_observations (import_batch_id);

CREATE TABLE exchange_rate_coverage (
    source_id TEXT NOT NULL CHECK (BTRIM(source_id) <> ''),
    accounting_currency TEXT NOT NULL CHECK (accounting_currency ~ '^[A-Z]{3}$'),
    foreign_currency TEXT NOT NULL CHECK (foreign_currency ~ '^[A-Z]{3}$'),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'complete')),
    requested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    verified_from_date DATE,
    verified_through_date DATE,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (source_id, accounting_currency, foreign_currency),
    CHECK (accounting_currency <> foreign_currency),
    CHECK (
        (status = 'pending' AND verified_from_date IS NULL
            AND verified_through_date IS NULL AND completed_at IS NULL)
        OR
        (status = 'complete' AND verified_from_date IS NOT NULL
            AND verified_through_date IS NOT NULL AND completed_at IS NOT NULL
            AND verified_from_date <= verified_through_date)
    )
);

CREATE FUNCTION prevent_official_rate_observation_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Official direct-rate observations are immutable; insert a correction instead'
        USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER official_direct_rate_observations_append_only
BEFORE UPDATE OR DELETE ON official_direct_rate_observations
FOR EACH ROW EXECUTE FUNCTION prevent_official_rate_observation_mutation();

CREATE TABLE currency_conversion_metadata (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    module_id TEXT NOT NULL,
    basis_date DATE NOT NULL,
    rate_date DATE,
    target_units NUMERIC,
    source_units NUMERIC,
    context TEXT NOT NULL,
    method TEXT NOT NULL,
    rounding TEXT NOT NULL,
    reason TEXT NOT NULL,
    usage JSONB NOT NULL,
    requested_selection JSONB NOT NULL,
    provider_evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, id)
);

CREATE TABLE currency_conversions (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    original_amount NUMERIC NOT NULL,
    original_currency TEXT NOT NULL,
    converted_amount NUMERIC NOT NULL,
    converted_currency TEXT NOT NULL,
    selected_by_user_id UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    rate_source TEXT NOT NULL,
    metadata_id BIGINT NOT NULL,
    metadata_id_version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, metadata_id) REFERENCES currency_conversion_metadata(schema_id, id)
);

CREATE INDEX currency_conversions_profile ON currency_conversions (schema_id, id);
CREATE INDEX currency_conversions_metadata ON currency_conversions (schema_id, metadata_id);
CREATE INDEX currency_conversion_metadata_usage ON currency_conversion_metadata (
    schema_id, (usage ->> 'table_definition_id'), (usage ->> 'record_id'),
    (usage ->> 'column_physical_name'), id
) WHERE usage ->> 'kind' = 'record';

CREATE FUNCTION prevent_exchange_rate_evidence_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Exchange-rate conversion evidence is immutable; insert correction evidence instead'
        USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER currency_conversions_append_only
BEFORE UPDATE OR DELETE ON currency_conversions
FOR EACH ROW EXECUTE FUNCTION prevent_exchange_rate_evidence_mutation();
CREATE TRIGGER currency_conversion_metadata_append_only
BEFORE UPDATE OR DELETE ON currency_conversion_metadata
FOR EACH ROW EXECUTE FUNCTION prevent_exchange_rate_evidence_mutation();

CREATE FUNCTION prevent_exchange_rate_audit_truncation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Exchange-rate audit tables cannot be truncated'
        USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER exchange_rate_import_batches_no_truncate
BEFORE TRUNCATE ON exchange_rate_import_batches
FOR EACH STATEMENT EXECUTE FUNCTION prevent_exchange_rate_audit_truncation();
CREATE TRIGGER official_direct_rate_observations_no_truncate
BEFORE TRUNCATE ON official_direct_rate_observations
FOR EACH STATEMENT EXECUTE FUNCTION prevent_exchange_rate_audit_truncation();
CREATE TRIGGER currency_conversions_no_truncate
BEFORE TRUNCATE ON currency_conversions
FOR EACH STATEMENT EXECUTE FUNCTION prevent_exchange_rate_audit_truncation();
CREATE TRIGGER currency_conversion_metadata_no_truncate
BEFORE TRUNCATE ON currency_conversion_metadata
FOR EACH STATEMENT EXECUTE FUNCTION prevent_exchange_rate_audit_truncation();
