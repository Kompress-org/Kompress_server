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
