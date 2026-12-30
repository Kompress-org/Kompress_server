-- Only table and row identities cross the channel. PostgreSQL discards rolled
-- back notifications and folds identical payloads within one transaction.
CREATE FUNCTION public.notify_record_change(definition_id BIGINT, row_id BIGINT)
RETURNS VOID LANGUAGE SQL AS $$
    SELECT pg_notify('kompress_record_change', definition_id::TEXT || ':' ||
        CASE WHEN current_setting('kompress.bulk_import', TRUE) = 'on' THEN '0' ELSE row_id::TEXT END)
$$;

-- Most tables have no readers. Check before materializing a managed row or
-- allocating a queue. Intermediate tables on an aggregate path count too.
CREATE FUNCTION public.has_live_readers(definition_id BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql STABLE SET search_path = public, pg_temp AS $$
BEGIN
    RETURN EXISTS (SELECT 1 FROM table_definitions WHERE id = definition_id AND lifecycle_policy ? 'closed_period_date_column')
        OR EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = definition_id)
        OR EXISTS (SELECT 1 FROM record_version_hooks WHERE table_id = definition_id AND bindings <> '{}'::jsonb)
        OR EXISTS (
            SELECT 1 FROM script_dependencies dependency
            JOIN table_definition_links link ON link.column_id = dependency.link_column_id
            WHERE dependency.target_table_id = definition_id AND dependency.dependency_type = 'column_access'
              AND link.mode = 0
        )
        OR EXISTS (
            SELECT 1 FROM table_definition_links link
            JOIN table_definition_link_projections projection ON projection.link_column_id = link.column_id
            WHERE link.linked_table_id = definition_id AND projection.mode = 0
        )
        OR EXISTS (
            SELECT 1 FROM script_dependencies dependency
            JOIN active_table_definitions owner ON owner.id = dependency.source_table_id
            JOIN active_table_definitions written ON written.id = definition_id
            WHERE dependency.dependency_type = 'related_aggregate'
              AND (written.is_global OR written.schema_id = owner.schema_id)
              AND EXISTS (SELECT 1 FROM jsonb_array_elements(dependency.context_info -> 'path') hop
                          WHERE hop ->> 'to_table' = written.table_name)
        )
        OR EXISTS (
            SELECT 1 FROM table_definition_columns col
            WHERE col.table_definition_id = definition_id
              AND (col.generated_role = 'exchange_rate'
                   OR EXISTS (SELECT 1 FROM table_definition_ledger_postings WHERE source_column_id = col.id))
        );
END;
$$;

CREATE FUNCTION public.require_live_results()
RETURNS TRIGGER LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
DECLARE
    pending RECORD;
BEGIN
    SELECT definition.table_name, change.row_id INTO pending
    FROM pg_temp.live_changes change
    JOIN active_table_definitions definition ON definition.id = change.table_id
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'Live results were not settled for table %, row %', pending.table_name, pending.row_id;
    END IF;
    RETURN NULL;
END;
$$;

-- Temp rows roll back with savepoints. Unrelated serializable writers never
-- scan one another's changes. Arm one deferred check per transaction.
CREATE FUNCTION public.note_live_change(
    definition_id BIGINT, record_id BIGINT, columns_changed TEXT[], previous_row JSONB,
    refresh_all BOOLEAN DEFAULT FALSE, held_values JSONB DEFAULT NULL,
    date_schema BIGINT DEFAULT NULL, row_dates DATE[] DEFAULT NULL
) RETURNS VOID LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
DECLARE
    old_links JSONB;
    first_change BOOLEAN := current_setting('kompress.live_changes', TRUE) IS DISTINCT FROM 'on';
BEGIN
    IF first_change AND to_regclass('pg_temp.live_changes') IS NULL THEN
        CREATE TEMP TABLE live_changes (
            table_id BIGINT, row_id BIGINT, changed TEXT[], previous JSONB, recalculate BOOLEAN, held JSONB, date_schema BIGINT, row_dates DATE[]
        ) ON COMMIT DELETE ROWS;
        CREATE CONSTRAINT TRIGGER live_results_settled AFTER INSERT ON pg_temp.live_changes
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
            WHEN (current_setting('kompress.live_changes', TRUE) IS DISTINCT FROM 'on')
            EXECUTE FUNCTION public.require_live_results();
    END IF;
    IF previous_row IS NOT NULL THEN
        SELECT jsonb_object_agg(col.physical_name, (previous_row ->> col.physical_name)::BIGINT)
        INTO old_links
        FROM table_definition_links link
        JOIN table_definition_columns col ON col.id = link.column_id
        WHERE link.source_table_id = definition_id AND previous_row ->> col.physical_name IS NOT NULL;
    END IF;
    INSERT INTO pg_temp.live_changes
    VALUES (definition_id, record_id, columns_changed, old_links, refresh_all, held_values, date_schema, row_dates);
    IF first_change THEN
        PERFORM set_config('kompress.live_changes', 'on', TRUE);
    END IF;
END;
$$;

CREATE FUNCTION public.take_live_changes()
RETURNS TABLE(table_id BIGINT, row_id BIGINT, changed TEXT[], previous JSONB, recalculate BOOLEAN, held JSONB, date_schema BIGINT, row_dates DATE[])
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
    IF current_setting('kompress.live_changes', TRUE) = 'on' THEN
        RETURN QUERY DELETE FROM pg_temp.live_changes pending
        WHERE EXISTS (SELECT 1 FROM active_table_definitions WHERE id = pending.table_id)
        RETURNING pending.*;
    END IF;
END;
$$;

CREATE FUNCTION public.note_live_row(
    definition_id BIGINT, record_id BIGINT, previous_row JSONB, current_row JSONB
) RETURNS VOID LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
DECLARE
    changed TEXT[];
    date_column TEXT;
    date_schema BIGINT;
    row_dates DATE[];
BEGIN
    SELECT schema_id, lifecycle_policy->>'closed_period_date_column' INTO date_schema, date_column
    FROM table_definitions WHERE id = definition_id AND lifecycle_policy ? 'closed_period_date_column';
    -- NULL columns mean membership changed, including a soft delete or restore.
    IF previous_row IS NOT NULL AND current_row IS NOT NULL
       AND previous_row -> 'deleted' IS NOT DISTINCT FROM current_row -> 'deleted' THEN
        SELECT array_agg(col.physical_name) INTO changed
        FROM table_definition_columns col
        LEFT JOIN table_definition_links link ON link.column_id = col.id
        WHERE col.table_definition_id = definition_id
          AND (previous_row -> col.physical_name IS DISTINCT FROM current_row -> col.physical_name
               OR previous_row -> link.version_column_name IS DISTINCT FROM current_row -> link.version_column_name);
        IF changed IS NULL THEN
            IF date_column IS NULL OR previous_row -> 'retired_at' IS NOT DISTINCT FROM current_row -> 'retired_at' THEN
                RETURN;
            END IF;
            changed := ARRAY[]::TEXT[];
        END IF;
    END IF;
    -- A posting or deferred formula can update a record more than once.
    -- Keep its first and final states across drains of the live result queue.
    IF current_setting('kompress.bulk_import', TRUE) IS DISTINCT FROM 'on'
       AND EXISTS (SELECT 1 FROM record_version_hooks WHERE table_id = definition_id AND bindings <> '{}'::jsonb) THEN
        IF to_regclass('pg_temp.record_version_events') IS NULL THEN
            CREATE TEMP TABLE record_version_events (
                table_id BIGINT, row_id BIGINT, initial JSONB, final_row JSONB,
                PRIMARY KEY (table_id, row_id)
            ) ON COMMIT DELETE ROWS;
        END IF;
        INSERT INTO pg_temp.record_version_events VALUES (definition_id, record_id, previous_row, current_row)
        ON CONFLICT (table_id, row_id) DO UPDATE SET final_row = EXCLUDED.final_row;
        PERFORM set_config('kompress.version_events', 'on', TRUE);
    END IF;
    -- Keep both sides of each write, even if a later write changes the date again.
    -- A missing row contributes no date. An undated row contributes a NULL.
    IF date_column IS NOT NULL THEN
        row_dates := ARRAY[]::DATE[];
        IF previous_row IS NOT NULL THEN
            row_dates := array_append(row_dates, (previous_row ->> date_column)::DATE);
        END IF;
        IF current_row IS NOT NULL THEN
            row_dates := array_append(row_dates, (current_row ->> date_column)::DATE);
        END IF;
    END IF;
    PERFORM public.note_live_change(definition_id, record_id, changed, previous_row, changed IS NULL,
                                    NULL, date_schema, row_dates);
END;
$$;

CREATE FUNCTION public.track_managed_record_change()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    PERFORM public.notify_record_change(
        TG_ARGV[0]::BIGINT, CASE WHEN TG_OP = 'DELETE' THEN OLD.id ELSE NEW.id END
    );
    IF public.has_live_readers(TG_ARGV[0]::BIGINT) THEN
        IF TG_OP = 'UPDATE' AND OLD.id <> NEW.id THEN
            PERFORM public.note_live_row(TG_ARGV[0]::BIGINT, OLD.id, to_jsonb(OLD), NULL);
            PERFORM public.note_live_row(TG_ARGV[0]::BIGINT, NEW.id, NULL, to_jsonb(NEW));
        ELSE
            PERFORM public.note_live_row(
                TG_ARGV[0]::BIGINT, CASE WHEN TG_OP = 'DELETE' THEN OLD.id ELSE NEW.id END,
                CASE WHEN TG_OP <> 'INSERT' THEN to_jsonb(OLD) END,
                CASE WHEN TG_OP <> 'DELETE' THEN to_jsonb(NEW) END
            );
        END IF;
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.enqueue_exposed_table_search(
    control_schema TEXT, storage_schema TEXT, storage_relation TEXT,
    previous_row JSONB, current_row JSONB
) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    binding RECORD;
    old_visible BOOLEAN;
    new_visible BOOLEAN;
    change RECORD;
BEGIN
    FOR binding IN EXECUTE format(
        'SELECT definition.id, definition.schema_id, definition.table_name, definition.is_global,
                owner.name AS profile_name, binding.storage
         FROM %I.table_storage_bindings binding
         JOIN %I.table_definitions definition ON definition.id = binding.table_definition_id
         JOIN %I.schemas owner ON owner.id = definition.schema_id
         WHERE NOT definition.deleted AND binding.storage->>''schema'' = $1
           AND binding.storage->>''relation'' = $2
           AND (binding.storage->''row_scope''->>''kind'' IS DISTINCT FROM ''profile''
                OR definition.schema_id IN (
                    ($3::JSONB->>(binding.storage->''row_scope''->>''column''))::BIGINT,
                    ($4::JSONB->>(binding.storage->''row_scope''->>''column''))::BIGINT
                ))',
        control_schema, control_schema, control_schema
    ) USING storage_schema, storage_relation, previous_row, current_row LOOP
        old_visible := previous_row IS NOT NULL;
        new_visible := current_row IS NOT NULL;
        IF binding.storage->'row_scope'->>'kind' = 'profile' THEN
            old_visible := old_visible AND (previous_row->>(binding.storage->'row_scope'->>'column'))::BIGINT = binding.schema_id;
            new_visible := new_visible AND (current_row->>(binding.storage->'row_scope'->>'column'))::BIGINT = binding.schema_id;
        END IF;
        FOR change IN
            SELECT (previous_row->>'id')::BIGINT AS row_id, 'delete'::TEXT AS operation
            WHERE old_visible AND (NOT new_visible OR previous_row->>'id' IS DISTINCT FROM current_row->>'id')
            UNION ALL
            SELECT (current_row->>'id')::BIGINT, 'upsert'::TEXT WHERE new_visible
        LOOP
            PERFORM public.notify_record_change(binding.id, change.row_id);
            IF public.has_live_readers(binding.id) THEN
                PERFORM public.note_live_row(
                    binding.id, change.row_id,
                    CASE WHEN old_visible AND (previous_row->>'id')::BIGINT = change.row_id THEN previous_row END,
                    CASE WHEN new_visible AND (current_row->>'id')::BIGINT = change.row_id THEN current_row END
                );
            END IF;
            EXECUTE format(
                'INSERT INTO %I.search_index_outbox AS pending
                    (profile_name, table_name, row_id, operation, priority)
                 SELECT profile.name, $2, $3, $4, 0 FROM %I.schemas profile
                 WHERE ($5 AND profile.name <> ''global'') OR (NOT $5 AND profile.name = $1)
                 ORDER BY profile.name
                 ON CONFLICT (profile_name, table_name, row_id, (fanout_depth > 0)) DO UPDATE
                 SET operation = EXCLUDED.operation, fanout_depth = 0, priority = LEAST(pending.priority, EXCLUDED.priority),
                     generation = pending.generation + 1, attempts = 0,
                     available_at = LEAST(pending.available_at, CURRENT_TIMESTAMP), last_error = NULL',
                control_schema, control_schema
            ) USING binding.profile_name, binding.table_name, change.row_id, change.operation, binding.is_global;
        END LOOP;
    END LOOP;
END;
$$;

CREATE FUNCTION public.track_exposed_table_search()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    previous_row JSONB;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        FOR previous_row IN EXECUTE format('SELECT to_jsonb(stored) FROM %I.%I stored', TG_TABLE_SCHEMA, TG_TABLE_NAME) LOOP
            PERFORM public.enqueue_exposed_table_search(TG_ARGV[0], TG_TABLE_SCHEMA, TG_TABLE_NAME, previous_row, NULL);
        END LOOP;
    ELSE
        PERFORM public.enqueue_exposed_table_search(
            TG_ARGV[0], TG_TABLE_SCHEMA, TG_TABLE_NAME,
            CASE WHEN TG_OP <> 'INSERT' THEN to_jsonb(OLD) ELSE NULL END,
            CASE WHEN TG_OP <> 'DELETE' THEN to_jsonb(NEW) ELSE NULL END
        );
    END IF;
    RETURN NULL;
END;
$$;
