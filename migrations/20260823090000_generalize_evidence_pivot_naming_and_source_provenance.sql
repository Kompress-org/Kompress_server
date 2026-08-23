-- Two corrections to ecb_conversion_evidence, now that a profile's rate source
-- is no longer assumed to be ECB/EUR:
--
-- 1. units_per_eur and source_id were the last EUR/ECB-flavored names on a table
--    that is otherwise already pivot-generic (pivot_currency, converted_currency).
--    Renamed to units_per_pivot and policy_source_id.
--
-- 2. A custom or manual rate previously recorded source_id = 'ecb' as if ECB had
--    supplied it, when in fact a human entered it under ECB's *policy*. Split
--    that one column into policy_source_id (which policy this hop's profile is
--    under -- true for every rate-based hop regardless of who entered the rate)
--    and observation_source_id (which source actually supplied this hop's own
--    official observation -- only true for official_reference_rate hops). A
--    manual override now honestly records policy_source_id = 'ecb',
--    observation_source_id = NULL, instead of implying ECB priced it.

ALTER TABLE ecb_conversion_evidence
    RENAME COLUMN units_per_eur TO units_per_pivot;

ALTER TABLE ecb_conversion_evidence
    RENAME COLUMN source_id TO policy_source_id;

COMMENT ON COLUMN ecb_conversion_evidence.policy_source_id IS
    'Which rate source''s policy governs this hop''s profile (''ecb'' for every hop today). NULL only for already_same_currency, where no policy needed to be consulted. Not necessarily who supplied this specific rate -- see observation_source_id.';

ALTER TABLE ecb_conversion_evidence
    ADD COLUMN observation_source_id TEXT
        CHECK (observation_source_id IS NULL OR BTRIM(observation_source_id) <> '');

ALTER TABLE ecb_conversion_evidence
    ADD COLUMN rate_source_policy_id BIGINT
        REFERENCES profile_rate_source_policy(id) ON DELETE RESTRICT;

COMMENT ON COLUMN ecb_conversion_evidence.observation_source_id IS
    'Which rate source actually supplied this hop''s rate as its own official observation. Present only for official_reference_rate; a custom or manual rate was entered by a human, not produced by the policy''s source, so this stays NULL even though policy_source_id is set.';

-- Snapshot provider-neutral provenance on the evidence row. The provider's raw
-- observation table remains available for validation, but evidence retrieval no
-- longer needs an ECB-specific join and future providers need no new evidence
-- columns merely to expose their immutable provenance.
ALTER TABLE ecb_conversion_evidence
    ADD COLUMN observation_hash TEXT,
    ADD COLUMN source_payload_hash TEXT,
    ADD COLUMN rate_fetched_at TIMESTAMPTZ,
    ADD COLUMN source_import_batch_id BIGINT,
    ADD COLUMN source_endpoint TEXT;

ALTER TABLE ecb_conversion_evidence
    DISABLE TRIGGER ecb_conversion_evidence_append_only;

UPDATE ecb_conversion_evidence
    SET observation_source_id = policy_source_id
    WHERE determination_method = 'official_reference_rate';

UPDATE ecb_conversion_evidence evidence
SET observation_hash = observation.observation_hash,
    source_payload_hash = observation.source_payload_hash,
    rate_fetched_at = observation.fetched_at,
    source_import_batch_id = observation.import_batch_id,
    source_endpoint = batch.endpoint
FROM ecb_reference_rate_observations observation
JOIN ecb_import_batches batch ON batch.id = observation.import_batch_id
WHERE evidence.rate_observation_id = observation.id
  AND evidence.determination_method = 'official_reference_rate';

UPDATE ecb_conversion_evidence evidence
SET rate_source_policy_id = policy.id
FROM table_definitions definition
JOIN profile_rate_source_policy policy ON policy.schema_id = definition.schema_id
WHERE definition.id = evidence.table_definition_id
  AND policy.effective_from <= evidence.conversion_basis_date
  AND policy.effective_from = (
      SELECT MAX(selected.effective_from)
      FROM profile_rate_source_policy selected
      WHERE selected.schema_id = definition.schema_id
        AND selected.effective_from <= evidence.conversion_basis_date
  );

ALTER TABLE ecb_conversion_evidence
    ENABLE TRIGGER ecb_conversion_evidence_append_only;

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_observation_source_exclusive CHECK (
        (determination_method = 'official_reference_rate') = (observation_source_id IS NOT NULL)
    );

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_policy_reference_exclusive CHECK (
        (determination_method = 'already_same_currency') = (rate_source_policy_id IS NULL)
    );

-- A plain FK proves that the policy version exists, but not that it belongs to
-- this value's profile or governed this date/source/pivot. Enforce those
-- cross-table invariants at the database boundary as well as in Rust so audit
-- correctness does not depend on every future writer using one code path.
CREATE FUNCTION validate_conversion_evidence_rate_source_policy()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    selected_policy profile_rate_source_policy%ROWTYPE;
    target_schema_id BIGINT;
BEGIN
    IF NEW.determination_method = 'already_same_currency' THEN
        RETURN NEW;
    END IF;

    SELECT schema_id
      INTO target_schema_id
      FROM table_definitions
     WHERE id = NEW.table_definition_id;

    SELECT *
      INTO selected_policy
      FROM profile_rate_source_policy
     WHERE id = NEW.rate_source_policy_id;

    IF selected_policy.id IS NULL
       OR selected_policy.schema_id IS DISTINCT FROM target_schema_id
       OR selected_policy.source_id IS DISTINCT FROM NEW.policy_source_id
       OR selected_policy.pivot_currency IS DISTINCT FROM NEW.pivot_currency
       OR selected_policy.effective_from > NEW.conversion_basis_date
       OR EXISTS (
            SELECT 1
              FROM profile_rate_source_policy later_policy
             WHERE later_policy.schema_id = selected_policy.schema_id
               AND later_policy.effective_from <= NEW.conversion_basis_date
               AND later_policy.effective_from > selected_policy.effective_from
       )
    THEN
        RAISE EXCEPTION 'Conversion evidence does not reference its profile''s effective rate-source policy'
            USING ERRCODE = '23514';
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER ecb_conversion_evidence_policy_valid
BEFORE INSERT ON ecb_conversion_evidence
FOR EACH ROW
EXECUTE FUNCTION validate_conversion_evidence_rate_source_policy();

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_official_provenance CHECK (
        (determination_method = 'official_reference_rate') = (observation_hash IS NOT NULL)
        AND (determination_method = 'official_reference_rate') = (source_payload_hash IS NOT NULL)
        AND (determination_method = 'official_reference_rate') = (rate_fetched_at IS NOT NULL)
        AND (determination_method = 'official_reference_rate') = (source_endpoint IS NOT NULL)
    );

-- `rate_observation_id` is provider-local and is disambiguated by
-- observation_source_id. Referential validation is delegated to the registered
-- provider because a single FK cannot target several provider-owned tables.
ALTER TABLE ecb_conversion_evidence
    DROP CONSTRAINT ecb_conversion_evidence_rate_observation_id_fkey;

-- ecb_conversion_evidence_rate_source_exclusive was never updated when an
-- earlier migration renamed determination_method's values ('ecb_reference_rate'
-- -> 'official_reference_rate', 'already_eur' -> 'already_same_currency'), so
-- every branch of its CASE had gone stale and silently fell through to the
-- ELSE arm for every real row. Harmless only because no environment had
-- existing evidence rows at the time; replaced here with the current spelling.
ALTER TABLE ecb_conversion_evidence
    DROP CONSTRAINT ecb_conversion_evidence_rate_source_exclusive;

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_rate_source_exclusive CHECK (
        CASE determination_method
            WHEN 'official_reference_rate' THEN
                rate_observation_id IS NOT NULL
                AND rate_date IS NOT NULL
                AND units_per_pivot IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
            WHEN 'custom_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND units_per_pivot IS NOT NULL
                AND custom_rate_table_definition_id IS NOT NULL
                AND custom_rate_record_id IS NOT NULL
                AND custom_rate_row_revision IS NOT NULL
            WHEN 'manual_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND units_per_pivot IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
                AND BTRIM(selection_reason) <> ''
            ELSE
                rate_observation_id IS NULL
                AND rate_date IS NULL
                AND units_per_pivot IS NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
        END
    );

-- Existing administrator-managed custom-rate tables store logical column names
-- in metadata while their physical PostgreSQL columns remain stable. Upgrade the
-- logical name so existing profiles keep working with the generic API.
UPDATE table_definition_columns column_definition
SET display_name = 'units_per_pivot'
FROM table_definitions definition
WHERE definition.id = column_definition.table_definition_id
  AND definition.table_name = 'custom_exchange_rates'
  AND column_definition.display_name = 'units_per_eur';
