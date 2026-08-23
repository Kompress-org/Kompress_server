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

COMMENT ON COLUMN ecb_conversion_evidence.observation_source_id IS
    'Which rate source actually supplied this hop''s rate as its own official observation. Present only for official_reference_rate; a custom or manual rate was entered by a human, not produced by the policy''s source, so this stays NULL even though policy_source_id is set.';

ALTER TABLE ecb_conversion_evidence
    DISABLE TRIGGER ecb_conversion_evidence_append_only;

UPDATE ecb_conversion_evidence
    SET observation_source_id = policy_source_id
    WHERE determination_method = 'official_reference_rate';

ALTER TABLE ecb_conversion_evidence
    ENABLE TRIGGER ecb_conversion_evidence_append_only;

ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_observation_source_exclusive CHECK (
        (determination_method = 'official_reference_rate') = (observation_source_id IS NOT NULL)
    );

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
