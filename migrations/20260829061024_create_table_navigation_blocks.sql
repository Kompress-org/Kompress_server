-- Exact, incrementally maintained row-position metadata for dynamic tables.
-- Physical row ids are split into fixed 65,536-id blocks. Sixteen counter
-- stripes avoid a single hot row during concurrent inserts and soft deletes.
CREATE TABLE table_navigation_blocks (
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE CASCADE,
    -- -1 is the table-total counter; nonnegative values are id blocks.
    block_number BIGINT NOT NULL CHECK (block_number >= -1),
    stripe SMALLINT NOT NULL CHECK (stripe >= 0 AND stripe < 16),
    visible_count BIGINT NOT NULL CHECK (visible_count >= 0),
    PRIMARY KEY (table_definition_id, block_number, stripe)
);

CREATE INDEX idx_table_navigation_blocks_lookup
    ON table_navigation_blocks (table_definition_id, block_number);

CREATE FUNCTION public.track_table_navigation_visibility()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    definition_id BIGINT := TG_ARGV[0]::BIGINT;
    affected_id BIGINT;
    delta BIGINT := 0;
    affected_block BIGINT;
    affected_stripe SMALLINT;
    old_visible BOOLEAN := FALSE;
    new_visible BOOLEAN := FALSE;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        old_visible := NOT COALESCE(OLD.deleted, TRUE) AND (to_jsonb(OLD) ->> 'archived_at') IS NULL;
        affected_id := OLD.id;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        new_visible := NOT COALESCE(NEW.deleted, TRUE) AND (to_jsonb(NEW) ->> 'archived_at') IS NULL;
        affected_id := NEW.id;
    END IF;
    delta := new_visible::INTEGER - old_visible::INTEGER;

    IF delta <> 0 THEN
        affected_stripe := MOD(affected_id, 16)::SMALLINT;
        FOREACH affected_block IN ARRAY ARRAY[affected_id / 65536, -1] LOOP
            IF delta > 0 THEN
                INSERT INTO public.table_navigation_blocks (
                    table_definition_id, block_number, stripe, visible_count
                ) VALUES (
                    definition_id, affected_block, affected_stripe, 1
                )
                ON CONFLICT (table_definition_id, block_number, stripe)
                DO UPDATE SET visible_count =
                    public.table_navigation_blocks.visible_count + 1;
            ELSE
                UPDATE public.table_navigation_blocks
                SET visible_count = visible_count - 1
                WHERE table_definition_id = definition_id
                  AND block_number = affected_block
                  AND stripe = affected_stripe
                  AND visible_count > 0;
                IF NOT FOUND THEN
                    RAISE EXCEPTION 'navigation metadata missing for table definition %, row %',
                        definition_id, affected_id;
                END IF;
            END IF;

            DELETE FROM public.table_navigation_blocks
            WHERE table_definition_id = definition_id
              AND block_number = affected_block
              AND stripe = affected_stripe
              AND visible_count = 0;
        END LOOP;
    END IF;

    RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
END;
$$;
