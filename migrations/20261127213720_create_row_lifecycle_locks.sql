-- Row lifecycle locks: modules freeze, seal or column-lock individual managed
-- rows. A row's effective state is mirrored into its physical `freeze_state`
-- column; the database trigger enforces permanent immutability for `sealed`
-- rows, while `frozen` and column locks are enforced in application code.

CREATE TABLE record_unlocks (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE RESTRICT,
    row_id BIGINT NOT NULL,
    unlocked_by UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    unlocked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    locks_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP + INTERVAL '30 minutes',
    UNIQUE (schema_id, table_definition_id, row_id)
);

CREATE INDEX record_unlocks_expiry ON record_unlocks (locks_at);

CREATE TABLE table_row_locks (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE RESTRICT,
    row_id BIGINT NOT NULL,
    owner_module TEXT NOT NULL CHECK (btrim(owner_module) <> ''),
    owner_ref TEXT NOT NULL CHECK (btrim(owner_ref) <> ''),
    lock_level TEXT NOT NULL CHECK (lock_level IN ('columns', 'frozen', 'sealed')),
    unlock_id BIGINT REFERENCES record_unlocks(id) ON DELETE SET NULL,
    CHECK (lock_level <> 'sealed' OR unlock_id IS NULL),
    locked_columns TEXT[] NOT NULL DEFAULT '{}'::TEXT[],
    locked_by UUID REFERENCES users(id) ON DELETE RESTRICT,
    locked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reason TEXT NOT NULL DEFAULT '',
    -- A document can be issued from calculated values alone. Its lock then names no column.
    CHECK (lock_level = 'columns' OR cardinality(locked_columns) = 0),
    UNIQUE (schema_id, table_definition_id, row_id, owner_module, owner_ref)
);

CREATE INDEX table_row_locks_unlock ON table_row_locks (unlock_id) WHERE unlock_id IS NOT NULL;
CREATE INDEX table_row_locks_target ON table_row_locks (schema_id, table_definition_id, row_id);

-- Expand frozen paths only for readers that actually navigate them. SQL
-- projections and labels read their one state directly by its id.
CREATE FUNCTION public.read_link_positions(pins JSONB)
RETURNS JSONB LANGUAGE sql STABLE STRICT SET search_path = public, pg_temp AS $$
    SELECT COALESCE(jsonb_object_agg(pin.key, state.content || pin.value || jsonb_build_object(
        'table', state.table_definition_id, 'id', state.row_id,
        'links', COALESCE(public.read_link_positions(path.links), '{}'::jsonb)
    )), '{}'::jsonb)
    FROM jsonb_each(pins) pin
    JOIN record_states state ON state.id = (pin.value ->> 'state')::bigint
    LEFT JOIN record_paths path ON path.id = (pin.value ->> 'path')::bigint
$$;

-- An edge records its acceptance separately from the immutable state.
-- Two receipts can accept one stock card at different ledger positions.
CREATE TABLE table_row_link_positions (
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    positions JSONB NOT NULL,
    PRIMARY KEY (table_definition_id, row_id)
);

-- The last unlock reconnects the row to live LOOKUPs in the same transaction.
-- The snapshot contains physical output names, including captured SQL NULLs.
CREATE TABLE table_row_lookup_suspensions (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    lookup_values JSONB NOT NULL,
    PRIMARY KEY (schema_id, table_definition_id, row_id)
);

-- A sealed lock is permanent: no writer may change or remove it.
CREATE FUNCTION public.protect_table_row_locks()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'Row locks cannot be truncated'
            USING ERRCODE = '55000';
    END IF;
    IF OLD.lock_level = 'sealed' THEN
        RAISE EXCEPTION 'Sealed row lock is permanent'
            USING ERRCODE = '55000';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER table_row_locks_protect_sealed BEFORE UPDATE OR DELETE ON table_row_locks
FOR EACH ROW EXECUTE FUNCTION public.protect_table_row_locks();

CREATE TRIGGER table_row_locks_no_truncate BEFORE TRUNCATE ON table_row_locks
FOR EACH STATEMENT EXECUTE FUNCTION public.protect_table_row_locks();

-- An unlock ends with its last lock. Decided at commit, because a connection
-- takes its locks anew within the same save.
CREATE FUNCTION public.end_empty_unlock()
RETURNS TRIGGER LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
DECLARE
    ended record_unlocks;
BEGIN
    DELETE FROM record_unlocks r WHERE r.id = OLD.unlock_id
        AND NOT EXISTS (SELECT 1 FROM table_row_locks WHERE unlock_id = r.id)
    RETURNING * INTO ended;
    IF FOUND THEN
        PERFORM public.notify_record_change(ended.table_definition_id, ended.row_id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER table_row_locks_end_unlock AFTER DELETE OR UPDATE OF unlock_id ON table_row_locks
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.unlock_id IS NOT NULL)
EXECUTE FUNCTION public.end_empty_unlock();

-- Attached to every managed table carrying `freeze_state`. Enforces the hard
-- database invariant that `sealed` rows are permanently immutable. `frozen`
-- locks, column locks, retirement, and inherited locks are enforced in
-- Rust so lifecycle transitions do not depend on session GUC flags or trigger
-- firing order.
CREATE FUNCTION public.enforce_row_immutability()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF OLD.freeze_state = 'sealed' THEN
        IF TG_OP = 'DELETE' THEN
            RAISE EXCEPTION 'Cannot delete sealed row'
                USING ERRCODE = '55000';
        END IF;
        RAISE EXCEPTION 'Sealed row is permanently immutable'
            USING ERRCODE = '55000';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

-- The same physical row can show different values after a change of pins,
-- manual intent or suspension. Ignore bookkeeping such as an additional hold.
CREATE FUNCTION public.track_live_values()
RETURNS TRIGGER LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
DECLARE
    definition_id BIGINT := COALESCE(NEW.table_definition_id, OLD.table_definition_id);
    record_id BIGINT := COALESCE(NEW.row_id, OLD.row_id);
    changed TEXT[];
    previous_values JSONB;
    held_values JSONB;
    resume BOOLEAN := FALSE;
BEGIN
    IF NOT public.has_live_readers(definition_id) THEN RETURN NULL; END IF;
    IF TG_TABLE_NAME = 'table_row_value_overrides' THEN
        IF TG_OP = 'UPDATE' AND NEW.target_column = OLD.target_column THEN RETURN NULL; END IF;
        changed := ARRAY[COALESCE(NEW.target_column, OLD.target_column)];
        resume := TG_OP = 'DELETE';
    ELSIF TG_TABLE_NAME = 'table_row_lookup_suspensions' THEN
        -- Capture changes no value. On release Rust compares the captured
        -- outputs with the live ones once all rows have reconnected.
        SELECT COALESCE(jsonb_object_agg(output.physical_name, OLD.lookup_values -> output.physical_name), '{}'::jsonb)
        INTO held_values
        FROM table_definition_link_projections projection
        JOIN table_definition_columns output ON output.id = projection.output_column_id
        WHERE output.table_definition_id = definition_id AND projection.mode = 0;
        previous_values := held_values;
        changed := '{}';
        resume := TRUE;
    ELSE
        IF OLD.positions IS NOT DISTINCT FROM NEW.positions THEN RETURN NULL; END IF;
        -- The shared pin belongs to the link. A selective refresh can
        -- replace it for just one copied output, including a projected link.
        SELECT array_agg(name), jsonb_object_agg(name, previous_id)
        INTO changed, previous_values
        FROM (
            SELECT col.physical_name AS name, OLD.positions -> link.version_column_name -> 'id' AS previous_id
            FROM table_definition_links link
            JOIN table_definition_columns col ON col.id = link.column_id
            WHERE link.source_table_id = definition_id AND link.mode = 1
              AND OLD.positions -> link.version_column_name IS DISTINCT FROM NEW.positions -> link.version_column_name
            UNION ALL
            SELECT output.physical_name, path.links -> source.version_column_name -> 'id'
            FROM table_definition_links link
            JOIN table_definition_link_projections projection ON projection.link_column_id = link.column_id
            JOIN table_definition_columns output ON output.id = projection.output_column_id
            LEFT JOIN table_definition_links source ON source.column_id = projection.source_column_id
            CROSS JOIN LATERAL (SELECT '$field:' || link.version_column_name || ':' || output.physical_name AS key) field
            CROSS JOIN LATERAL (
                SELECT COALESCE(OLD.positions -> field.key, OLD.positions -> link.version_column_name) AS before_pin,
                       COALESCE(NEW.positions -> field.key, NEW.positions -> link.version_column_name) AS after_pin
            ) pin
            LEFT JOIN record_paths path ON path.id = (pin.before_pin ->> 'path')::bigint
            WHERE link.source_table_id = definition_id AND projection.mode = 1
              AND pin.before_pin IS DISTINCT FROM pin.after_pin
        ) pins;
        IF changed IS NULL THEN RETURN NULL; END IF;
    END IF;
    PERFORM public.note_live_change(definition_id, record_id, changed, previous_values, resume, held_values);
    RETURN NULL;
END;
$$;

CREATE TRIGGER track_override_change AFTER INSERT OR UPDATE OR DELETE ON table_row_value_overrides
FOR EACH ROW EXECUTE FUNCTION public.track_live_values();

CREATE TRIGGER track_link_position_change AFTER INSERT OR UPDATE OR DELETE ON table_row_link_positions
FOR EACH ROW EXECUTE FUNCTION public.track_live_values();

CREATE TRIGGER track_lookup_change AFTER DELETE ON table_row_lookup_suspensions
FOR EACH ROW EXECUTE FUNCTION public.track_live_values();
