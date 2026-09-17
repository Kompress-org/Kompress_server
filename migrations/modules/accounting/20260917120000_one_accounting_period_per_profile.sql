-- Keep existing configurations intact. A multi-period profile requires an
-- explicit data migration; choosing a period or merging snapshots loses meaning.
DO $$
DECLARE
    conflicting_profiles TEXT;
BEGIN
    SELECT string_agg(profile.name, ', ' ORDER BY profile.name)
    INTO conflicting_profiles
    FROM schemas profile
    WHERE (SELECT COUNT(*) FROM accounting_periods period WHERE period.schema_id = profile.id) > 1;
    IF conflicting_profiles IS NOT NULL THEN
        RAISE EXCEPTION 'One accounting period per profile is required. Review these profiles before upgrading: %', conflicting_profiles;
    END IF;
END $$;

CREATE UNIQUE INDEX accounting_periods_one_per_profile ON accounting_periods (schema_id);
ALTER TABLE accounting_periods ADD CONSTRAINT accounting_periods_not_own_predecessor
    CHECK (previous_period_id IS DISTINCT FROM id);
