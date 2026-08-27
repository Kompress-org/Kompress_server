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

CREATE OR REPLACE FUNCTION public.track_table_navigation_visibility()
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
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.deleted = FALSE THEN
            affected_id := NEW.id;
            delta := 1;
        END IF;
    ELSIF TG_OP = 'DELETE' THEN
        IF OLD.deleted = FALSE THEN
            affected_id := OLD.id;
            delta := -1;
        END IF;
    ELSIF OLD.deleted IS DISTINCT FROM NEW.deleted THEN
        affected_id := NEW.id;
        delta := CASE WHEN NEW.deleted = FALSE THEN 1 ELSE -1 END;
    END IF;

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

DO $$
DECLARE
    managed RECORD;
    qualified_table TEXT;
BEGIN
    FOR managed IN
        SELECT definition.id, definition.table_name, schema_meta.name AS schema_name
        FROM table_definitions definition
        JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
        WHERE definition.deleted = FALSE
        ORDER BY definition.id
    LOOP
        qualified_table := format('%I.%I', managed.schema_name, managed.table_name);

        -- Keep the initial snapshot and trigger installation atomic with
        -- respect to writers. The migration transaction releases this lock
        -- only after every table has its counters and trigger.
        EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE', qualified_table);

        EXECUTE format(
            'INSERT INTO public.table_navigation_blocks '
            '(table_definition_id, block_number, stripe, visible_count) '
            'SELECT %s, id / 65536, MOD(id, 16)::SMALLINT, COUNT(*) '
            'FROM %s WHERE deleted = FALSE '
            'GROUP BY id / 65536, MOD(id, 16)',
            managed.id,
            qualified_table
        );

        EXECUTE format(
            'INSERT INTO public.table_navigation_blocks '
            '(table_definition_id, block_number, stripe, visible_count) '
            'SELECT %s, -1, MOD(id, 16)::SMALLINT, COUNT(*) '
            'FROM %s WHERE deleted = FALSE '
            'GROUP BY MOD(id, 16)',
            managed.id,
            qualified_table
        );

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS %I ON %s (id) WHERE deleted = FALSE',
            'idx_nav_visible_' || managed.id,
            qualified_table
        );

        EXECUTE format(
            'DROP TRIGGER IF EXISTS track_table_navigation_visibility ON %s',
            qualified_table
        );
        EXECUTE format(
            'CREATE TRIGGER track_table_navigation_visibility '
            'AFTER INSERT OR DELETE OR UPDATE OF deleted ON %s '
            'FOR EACH ROW EXECUTE FUNCTION public.track_table_navigation_visibility(%L)',
            qualified_table,
            managed.id
        );
    END LOOP;
END;
$$;
