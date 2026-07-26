-- An accounting period is no longer an arbitrary date range. It is a calendar
-- month, twelve months aligned to the entity's fiscal year, or a partial span
-- left over when the entity was formed or terminated part-way through one.

-- The fiscal year an entity keeps. One profile is one accounting entity, so it
-- has exactly one, and periods are checked against it: a period may never span
-- two fiscal years, which is what makes a year the sum of its months.
CREATE TABLE accounting_settings (
    schema_id BIGINT PRIMARY KEY REFERENCES schemas(id) ON DELETE CASCADE,
    fiscal_year_start_month SMALLINT NOT NULL
        CHECK (fiscal_year_start_month BETWEEN 1 AND 12),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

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

-- Profiles that already keep books need a fiscal year. Where a period chain
-- exists the root period states it; where it does not, no answer can be
-- inferred and inventing one would silently misdate someone's year-end.
INSERT INTO accounting_settings (schema_id, fiscal_year_start_month)
SELECT root.schema_id, EXTRACT(MONTH FROM root.period_start)::SMALLINT
FROM accounting_periods root
WHERE root.previous_period_id IS NULL
ON CONFLICT (schema_id) DO NOTHING;

DO $$
DECLARE
    unanswered TEXT;
BEGIN
    SELECT string_agg(schema_meta.name, ', ' ORDER BY schema_meta.name)
    INTO unanswered
    FROM schemas schema_meta
    JOIN table_definitions definition
      ON definition.schema_id = schema_meta.id
     AND definition.table_name = 'general_ledger'
     AND definition.table_kind = 'system'
    LEFT JOIN accounting_settings settings
      ON settings.schema_id = schema_meta.id
    WHERE settings.schema_id IS NULL;

    IF unanswered IS NOT NULL THEN
        RAISE EXCEPTION
            'These profiles keep books but have no fiscal year recorded: %. '
            'Insert one per profile before applying this migration, for example '
            'INSERT INTO accounting_settings (schema_id, fiscal_year_start_month) '
            'SELECT id, 1 FROM schemas WHERE name = ''<profile>''; '
            '(1 = calendar year).', unanswered;
    END IF;
END $$;
