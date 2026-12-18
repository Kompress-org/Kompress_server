-- Only table and row identities cross the channel. PostgreSQL discards rolled
-- back notifications and folds identical payloads within one transaction.
CREATE FUNCTION public.notify_record_change(definition_id BIGINT, row_id BIGINT)
RETURNS VOID LANGUAGE SQL AS $$
    SELECT pg_notify('kompress_record_change', definition_id::TEXT || ':' ||
        CASE WHEN current_setting('kompress.bulk_import', TRUE) = 'on' THEN '0' ELSE row_id::TEXT END)
$$;

CREATE FUNCTION public.track_managed_record_change()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    PERFORM public.notify_record_change(
        TG_ARGV[0]::BIGINT, CASE WHEN TG_OP = 'DELETE' THEN OLD.id ELSE NEW.id END
    );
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
            EXECUTE format(
                'INSERT INTO %I.search_index_outbox AS pending
                    (profile_name, table_name, row_id, operation, priority)
                 SELECT profile.name, $2, $3, $4, 0 FROM %I.schemas profile
                 WHERE ($5 AND profile.name <> ''global'') OR (NOT $5 AND profile.name = $1)
                 ON CONFLICT (profile_name, table_name, row_id) DO UPDATE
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
