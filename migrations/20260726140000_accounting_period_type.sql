-- An accounting period is no longer an arbitrary date range. It is a calendar
-- month, twelve months, or a partial span left over when the entity was formed
-- or terminated part-way through one.
ALTER TABLE accounting_periods
    ADD COLUMN IF NOT EXISTS period_type TEXT;

-- Existing periods carry their type in their shape, so derive it rather than
-- guess. Anything that is neither one month nor twelve becomes 'partial'.
UPDATE accounting_periods
SET period_type = CASE
        WHEN period_start = date_trunc('month', period_start)::DATE
             AND period_end = (period_start + INTERVAL '1 month' - INTERVAL '1 day')::DATE
            THEN 'month'
        WHEN period_start = date_trunc('month', period_start)::DATE
             AND period_end = (period_start + INTERVAL '12 months' - INTERVAL '1 day')::DATE
            THEN 'year'
        ELSE 'partial'
    END
WHERE period_type IS NULL;

ALTER TABLE accounting_periods
    ALTER COLUMN period_type SET NOT NULL,
    ADD CONSTRAINT accounting_periods_period_type
        CHECK (period_type IN ('month', 'year', 'partial'));

-- Approval is a fact about the whole profile, not about a period inside it.
-- One profile is one accounting period, and its financial statement is approved
-- once, by the competent body, after every period in it has been closed.
CREATE TABLE accounting_profile_approvals (
    schema_id BIGINT PRIMARY KEY REFERENCES schemas(id) ON DELETE CASCADE,
    approved_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    approved_by_user_id UUID NOT NULL REFERENCES users(id)
);

-- Carry any period-level approval up to its profile, keeping the earliest
-- approval as the profile's own.
INSERT INTO accounting_profile_approvals (schema_id, approved_at, approved_by_user_id)
SELECT DISTINCT ON (schema_id) schema_id, approved_at, approved_by_user_id
FROM accounting_periods
WHERE status = 'approved'
ORDER BY schema_id, approved_at
ON CONFLICT (schema_id) DO NOTHING;

-- The status CHECK constraint names the approval columns, so it has to go
-- before they can be dropped. It is unnamed in the original migration.
DO $$
DECLARE
    constraint_name TEXT;
BEGIN
    FOR constraint_name IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'accounting_periods'::REGCLASS
          AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%approved_at%'
    LOOP
        EXECUTE format('ALTER TABLE accounting_periods DROP CONSTRAINT %I', constraint_name);
    END LOOP;
END $$;

UPDATE accounting_periods
SET status = 'closed'
WHERE status = 'approved';

ALTER TABLE accounting_periods
    DROP COLUMN approved_at,
    DROP COLUMN approved_by_user_id,
    DROP CONSTRAINT IF EXISTS accounting_periods_status_check;

ALTER TABLE accounting_periods
    ADD CONSTRAINT accounting_periods_status
        CHECK (status IN ('open', 'closed')),
    ADD CONSTRAINT accounting_periods_close_record
        CHECK (
            (status = 'open' AND closed_at IS NULL AND closed_by_user_id IS NULL)
            OR (status = 'closed' AND closed_at IS NOT NULL AND closed_by_user_id IS NOT NULL)
        );
