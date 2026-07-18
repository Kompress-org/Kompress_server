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
    CHECK (requested_from <= requested_through),
    CHECK (
        inserted_observation_count IS NULL
        OR observation_count IS NULL
        OR inserted_observation_count <= observation_count
    ),
    CHECK (
        (status = 'running'
            AND completed_at IS NULL
            AND verified_through_date IS NULL
            AND source_payload_hash IS NULL
            AND observation_count IS NULL
            AND inserted_observation_count IS NULL
            AND error_message IS NULL)
        OR
        (status = 'succeeded'
            AND completed_at IS NOT NULL
            AND completed_at >= started_at
            AND verified_through_date = requested_through
            AND source_payload_hash IS NOT NULL
            AND observation_count IS NOT NULL
            AND inserted_observation_count IS NOT NULL
            AND error_message IS NULL)
        OR
        (status = 'failed'
            AND completed_at IS NOT NULL
            AND completed_at >= started_at
            AND verified_through_date IS NULL
            AND observation_count IS NULL
            AND inserted_observation_count IS NULL
            AND error_message IS NOT NULL
            AND BTRIM(error_message) <> '')
    )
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
        RAISE EXCEPTION
            'ECB import batches are audit records and cannot be deleted';
    END IF;

    IF OLD.status <> 'running' THEN
        RAISE EXCEPTION
            'Completed ECB import batches are immutable';
    END IF;

    IF NEW.id <> OLD.id
        OR NEW.requested_from <> OLD.requested_from
        OR NEW.requested_through <> OLD.requested_through
        OR NEW.endpoint <> OLD.endpoint
        OR NEW.started_at <> OLD.started_at
    THEN
        RAISE EXCEPTION
            'An ECB import batch may only transition from running to a terminal status';
    END IF;

    IF NEW.status = 'running' THEN
        RAISE EXCEPTION
            'An ECB import batch update must complete the batch';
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

COMMENT ON COLUMN ecb_reference_rate_observations.fetched_at IS
    'Database transaction timestamp for the observation import. Import lifecycle timestamps use CURRENT_TIMESTAMP consistently; do not mix clock_timestamp() into only part of the lifecycle.';

CREATE INDEX idx_ecb_reference_rate_observations_lookup
    ON ecb_reference_rate_observations
       (currency, rate_date DESC, fetched_at DESC, id DESC);

CREATE INDEX idx_ecb_reference_rate_observations_batch
    ON ecb_reference_rate_observations (import_batch_id);

CREATE FUNCTION validate_ecb_reference_rate_import_batch()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    batch_status TEXT;
    batch_payload_hash TEXT;
    batch_started_at TIMESTAMPTZ;
    batch_completed_at TIMESTAMPTZ;
    batch_requested_from DATE;
    batch_requested_through DATE;
BEGIN
    SELECT status, source_payload_hash, started_at, completed_at,
           requested_from, requested_through
    INTO batch_status, batch_payload_hash, batch_started_at,
         batch_completed_at, batch_requested_from, batch_requested_through
    FROM ecb_import_batches
    WHERE id = NEW.import_batch_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION
            'ECB import batch % does not exist', NEW.import_batch_id;
    END IF;

    IF batch_status <> 'succeeded' THEN
        RAISE EXCEPTION
            'ECB reference-rate observations require a successful import batch';
    END IF;

    IF batch_payload_hash <> NEW.source_payload_hash THEN
        RAISE EXCEPTION
            'ECB observation payload hash must match its import batch';
    END IF;

    IF NEW.rate_date < batch_requested_from
        OR NEW.rate_date > batch_requested_through
    THEN
        RAISE EXCEPTION
            'ECB observation date must fall within its import batch range';
    END IF;

    IF NEW.fetched_at < batch_started_at
        OR NEW.fetched_at > batch_completed_at
    THEN
        RAISE EXCEPTION
            'ECB observation fetch time must fall within its import batch';
    END IF;

    RETURN NEW;
END;
$$;

CREATE CONSTRAINT TRIGGER ecb_reference_rate_observations_validate_batch
AFTER INSERT ON ecb_reference_rate_observations
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
EXECUTE FUNCTION validate_ecb_reference_rate_import_batch();

CREATE FUNCTION validate_ecb_import_batch_observation_count()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    actual_inserted_observation_count BIGINT;
BEGIN
    IF NEW.status <> 'succeeded' THEN
        RETURN NEW;
    END IF;

    SELECT COUNT(*)
    INTO actual_inserted_observation_count
    FROM ecb_reference_rate_observations
    WHERE import_batch_id = NEW.id;

    IF actual_inserted_observation_count <> NEW.inserted_observation_count THEN
        RAISE EXCEPTION
            'ECB import batch inserted-observation count does not match its observations';
    END IF;

    RETURN NEW;
END;
$$;

CREATE CONSTRAINT TRIGGER ecb_import_batches_validate_observation_count
AFTER INSERT OR UPDATE ON ecb_import_batches
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
EXECUTE FUNCTION validate_ecb_import_batch_observation_count();

CREATE FUNCTION prevent_ecb_reference_rate_observation_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION
        'ECB reference-rate observations are immutable; insert a corrected observation instead';
END;
$$;

CREATE TRIGGER ecb_reference_rate_observations_append_only
BEFORE UPDATE OR DELETE ON ecb_reference_rate_observations
FOR EACH ROW
EXECUTE FUNCTION prevent_ecb_reference_rate_observation_mutation();

CREATE TABLE ecb_conversion_evidence (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    record_id BIGINT NOT NULL,
    column_physical_name TEXT NOT NULL
        CHECK (BTRIM(column_physical_name) <> ''),
    original_amount NUMERIC NOT NULL,
    original_currency TEXT NOT NULL
        CHECK (original_currency ~ '^[A-Z]{3}$'),
    eur_amount NUMERIC NOT NULL,
    conversion_context TEXT NOT NULL
        CHECK (conversion_context IN (
            'ordinary_transaction',
            'financial_statement',
            'decisive_date'
        )),
    anchor_date DATE NOT NULL,
    determination_method TEXT NOT NULL
        CHECK (determination_method IN ('ecb_reference_rate', 'already_eur')),
    rounding_method TEXT NOT NULL
        CHECK (rounding_method IN ('midpoint_away_from_zero_2dp', 'none')),
    rate_date DATE,
    units_per_eur NUMERIC CHECK (units_per_eur > 0),
    rate_observation_id BIGINT
        REFERENCES ecb_reference_rate_observations(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (
        (determination_method = 'already_eur'
            AND original_currency = 'EUR'
            AND original_amount = eur_amount
            AND rounding_method = 'none'
            AND rate_date IS NULL
            AND units_per_eur IS NULL
            AND rate_observation_id IS NULL)
        OR
        (determination_method = 'ecb_reference_rate'
            AND original_currency <> 'EUR'
            AND rounding_method = 'midpoint_away_from_zero_2dp'
            AND rate_date IS NOT NULL
            AND units_per_eur IS NOT NULL
            AND rate_observation_id IS NOT NULL)
    )
);

CREATE INDEX idx_ecb_conversion_evidence_posted_value
    ON ecb_conversion_evidence
       (table_definition_id, record_id, column_physical_name, created_at DESC, id DESC);

CREATE INDEX idx_ecb_conversion_evidence_observation
    ON ecb_conversion_evidence (rate_observation_id)
    WHERE rate_observation_id IS NOT NULL;

CREATE FUNCTION validate_ecb_conversion_evidence()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    observation_currency TEXT;
    observation_rate_date DATE;
    observation_units_per_eur NUMERIC;
BEGIN
    IF NEW.determination_method = 'already_eur' THEN
        RETURN NEW;
    END IF;

    SELECT currency, rate_date, units_per_eur
    INTO observation_currency, observation_rate_date, observation_units_per_eur
    FROM ecb_reference_rate_observations
    WHERE id = NEW.rate_observation_id;

    IF NOT FOUND
        OR observation_currency <> NEW.original_currency
        OR observation_rate_date <> NEW.rate_date
        OR observation_units_per_eur <> NEW.units_per_eur
    THEN
        RAISE EXCEPTION
            'ECB conversion evidence must match its immutable rate observation';
    END IF;

    IF NEW.eur_amount <> ROUND(NEW.original_amount / NEW.units_per_eur, 2) THEN
        RAISE EXCEPTION
            'ECB conversion evidence amount does not match its reference rate';
    END IF;

    IF NEW.conversion_context = 'ordinary_transaction'
        AND (NEW.rate_date >= NEW.anchor_date
            OR NEW.anchor_date - NEW.rate_date > 5)
    THEN
        RAISE EXCEPTION
            'Ordinary ECB conversion evidence must use a recent rate strictly before its transaction date';
    END IF;

    IF NEW.conversion_context <> 'ordinary_transaction'
        AND NEW.rate_date > NEW.anchor_date
    THEN
        RAISE EXCEPTION
            'ECB revaluation evidence cannot use a rate after its anchor date';
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER ecb_conversion_evidence_validate_observation
BEFORE INSERT ON ecb_conversion_evidence
FOR EACH ROW
EXECUTE FUNCTION validate_ecb_conversion_evidence();

CREATE FUNCTION prevent_ecb_conversion_evidence_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION
        'ECB conversion evidence is immutable; insert explicit correction evidence instead';
END;
$$;

CREATE TRIGGER ecb_conversion_evidence_append_only
BEFORE UPDATE OR DELETE ON ecb_conversion_evidence
FOR EACH ROW
EXECUTE FUNCTION prevent_ecb_conversion_evidence_mutation();
