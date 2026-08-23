-- A profile's native currency is priced by exactly one effective rate source. The
-- initial choice is made when accounting is provisioned and never changes silently.
-- A deliberate change appends an effective-dated immutable version. Today only
-- ECB is implemented (pivot EUR), but pinning the source and its pivot explicitly,
-- rather than assuming EUR everywhere, is what lets a second source (for example a
-- national central bank whose own currency is the pivot) be added later without
-- reworking this table or the evidence schema again.
CREATE TABLE profile_rate_source_policy (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    native_currency TEXT NOT NULL CHECK (native_currency ~ '^[A-Z]{3}$'),
    source_id TEXT NOT NULL CHECK (BTRIM(source_id) <> ''),
    pivot_currency TEXT NOT NULL CHECK (pivot_currency ~ '^[A-Z]{3}$'),
    effective_from DATE NOT NULL,
    reason TEXT NOT NULL CHECK (BTRIM(reason) <> ''),
    created_by_user_id UUID REFERENCES users(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, effective_from)
);

COMMENT ON TABLE profile_rate_source_policy IS
    'Immutable, effective-dated profile policy. Changes append a new version; historical versions and the conversions that reference them never change.';

CREATE INDEX idx_profile_rate_source_policy_effective
    ON profile_rate_source_policy (schema_id, effective_from DESC);

CREATE FUNCTION prevent_profile_rate_source_policy_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Rate-source policy versions are immutable; append a new effective-dated version'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER profile_rate_source_policy_immutable
BEFORE UPDATE OR DELETE ON profile_rate_source_policy
FOR EACH ROW
EXECUTE FUNCTION prevent_profile_rate_source_policy_mutation();

CREATE TRIGGER profile_rate_source_policy_no_truncate
BEFORE TRUNCATE ON profile_rate_source_policy
FOR EACH STATEMENT
EXECUTE FUNCTION prevent_ecb_audit_truncation();

-- Every profile that already completed accounting provisioning before this table
-- existed was, in practice, priced by ECB -- it was the only rate source there
-- ever was. Backfill their policy so posting continues to resolve a pinned
-- source instead of finding none and refusing every future conversion.
INSERT INTO profile_rate_source_policy (
    schema_id, native_currency, source_id, pivot_currency,
    effective_from, reason
)
SELECT id, accounting_currency, 'ecb', 'EUR', '-infinity'::DATE,
       'Backfilled from the pre-policy ECB accounting configuration'
FROM schemas
WHERE accounting_currency = 'EUR'
ON CONFLICT (schema_id, effective_from) DO NOTHING;

-- ecb_conversion_evidence generalization: record the pivot a hop's rate was quoted
-- against, and which rate source produced it, as data rather than assuming both
-- are always EUR and ECB. Provider-specific provenance (today: rate_observation_id,
-- an FK into ECB's own observations table) sits behind this generic source_id --
-- a second source would populate source_id the same way while pointing its own
-- observation reference through its own, differently-shaped columns.

ALTER TABLE ecb_conversion_evidence
    ADD COLUMN pivot_currency TEXT NOT NULL DEFAULT 'EUR'
        CHECK (pivot_currency ~ '^[A-Z]{3}$');

ALTER TABLE ecb_conversion_evidence
    ALTER COLUMN pivot_currency DROP DEFAULT;

COMMENT ON COLUMN ecb_conversion_evidence.pivot_currency IS
    'The pivot currency of the rate source that priced this hop (EUR for every ECB-sourced hop today). A rate-based hop always has this currency on exactly one side.';

ALTER TABLE ecb_conversion_evidence
    ADD COLUMN source_id TEXT
        CHECK (source_id IS NULL OR BTRIM(source_id) <> '');

COMMENT ON COLUMN ecb_conversion_evidence.source_id IS
    'Which rate source priced this hop (''ecb'' for every hop today). NULL only for already_same_currency, where no source was consulted at all.';

ALTER TABLE ecb_conversion_evidence
    DISABLE TRIGGER ecb_conversion_evidence_append_only;

-- The original constraint branches on the old determination-method names. Drop
-- it before renaming those values; otherwise updating an existing official row
-- falls through to its no-rate ELSE branch and the migration fails.
ALTER TABLE ecb_conversion_evidence
    DROP CONSTRAINT ecb_conversion_evidence_rate_source_exclusive;

UPDATE ecb_conversion_evidence
    SET determination_method = 'already_same_currency'
    WHERE determination_method = 'already_eur';

UPDATE ecb_conversion_evidence
    SET determination_method = 'official_reference_rate'
    WHERE determination_method = 'ecb_reference_rate';

UPDATE ecb_conversion_evidence
    SET source_id = 'ecb'
    WHERE determination_method IN ('official_reference_rate', 'custom_rate', 'manual_rate');

ALTER TABLE ecb_conversion_evidence
    ENABLE TRIGGER ecb_conversion_evidence_append_only;

ALTER TABLE ecb_conversion_evidence
    DROP CONSTRAINT ecb_conversion_evidence_determination_method_check;

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_determination_method_check CHECK (
        determination_method IN (
            'official_reference_rate',
            'custom_rate',
            'manual_rate',
            'already_same_currency'
        )
    );

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_source_id_exclusive CHECK (
        (determination_method = 'already_same_currency') = (source_id IS NULL)
    );

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_rate_source_exclusive CHECK (
        CASE determination_method
            WHEN 'official_reference_rate' THEN
                rate_observation_id IS NOT NULL
                AND rate_date IS NOT NULL
                AND units_per_eur IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
            WHEN 'custom_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND units_per_eur IS NOT NULL
                AND custom_rate_table_definition_id IS NOT NULL
                AND custom_rate_record_id IS NOT NULL
                AND custom_rate_row_revision IS NOT NULL
            WHEN 'manual_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND units_per_eur IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
                AND BTRIM(selection_reason) <> ''
            ELSE
                rate_observation_id IS NULL
                AND rate_date IS NULL
                AND units_per_eur IS NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
        END
    );

ALTER TABLE ecb_conversion_evidence
    DROP CONSTRAINT ecb_conversion_evidence_eur_pivot;

-- A same-currency hop needs no rate and involves only its own currency on both
-- sides; any other hop is priced by a source whose pivot is on exactly one side
-- (ECB, and anything standing in for it, never quotes two non-pivot currencies
-- against each other directly).
ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_pivot_exclusive CHECK (
        (determination_method = 'already_same_currency'
            AND original_currency = converted_currency)
        OR (determination_method <> 'already_same_currency'
            AND (original_currency = pivot_currency) IS DISTINCT FROM (converted_currency = pivot_currency))
    );
