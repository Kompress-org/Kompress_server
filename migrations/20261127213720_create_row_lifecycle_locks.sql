-- Row lifecycle locks: modules freeze, seal or column-lock individual managed
-- rows. A row's effective state is mirrored into its physical `freeze_state`
-- column so the database itself refuses writes that bypass the server.

CREATE TABLE table_row_locks (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE RESTRICT,
    row_id BIGINT NOT NULL,
    owner_module TEXT NOT NULL CHECK (btrim(owner_module) <> ''),
    owner_ref TEXT NOT NULL CHECK (btrim(owner_ref) <> ''),
    lock_level TEXT NOT NULL CHECK (lock_level IN ('columns', 'frozen', 'sealed')),
    locked_columns TEXT[] NOT NULL DEFAULT '{}'::TEXT[],
    allow_projection_columns TEXT[] NOT NULL DEFAULT '{}'::TEXT[],
    locked_by UUID REFERENCES users(id) ON DELETE SET NULL,
    locked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reason TEXT NOT NULL DEFAULT '',
    CHECK (
        (lock_level = 'columns' AND cardinality(locked_columns) > 0)
        OR (lock_level <> 'columns' AND cardinality(locked_columns) = 0)
    ),
    CHECK (lock_level <> 'sealed' OR cardinality(allow_projection_columns) = 0),
    UNIQUE (schema_id, table_definition_id, row_id, owner_module, owner_ref)
);

CREATE INDEX table_row_locks_target ON table_row_locks (schema_id, table_definition_id, row_id);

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

-- Attached to every managed table carrying `freeze_state`. It runs after
-- `bump_row_revision` (triggers fire alphabetically), so `row_revision` is
-- always ignored when comparing the old and new row.
--
-- `komp_ac.allow_freeze_transition = 'on'` lets the lock engine change only
-- the lifecycle fields. `komp_ac.allowed_frozen_columns` is a comma separated list
-- of physical columns a ledger projection may write on a frozen row.
CREATE FUNCTION public.enforce_row_immutability()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    old_doc JSONB;
    new_doc JSONB;
    allowed_cols TEXT[];
    transition_allowed BOOLEAN;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.freeze_state IN ('frozen', 'sealed') THEN
            RAISE EXCEPTION 'Cannot delete % row', OLD.freeze_state
                USING ERRCODE = '55000';
        END IF;
        RETURN OLD;
    END IF;

    transition_allowed := COALESCE(current_setting('komp_ac.allow_freeze_transition', true), '') = 'on';

    IF OLD.freeze_state = 'sealed' THEN
        RAISE EXCEPTION 'Sealed row is permanently immutable'
            USING ERRCODE = '55000';
    END IF;

    IF OLD.freeze_state = 'frozen' THEN
        old_doc := to_jsonb(OLD) - 'row_revision';
        new_doc := to_jsonb(NEW) - 'row_revision';


        IF (new_doc -> 'deleted') IS DISTINCT FROM (old_doc -> 'deleted') THEN
            RAISE EXCEPTION 'Cannot change deleted flag on frozen row'
                USING ERRCODE = '55000';
        END IF;
        IF (old_doc ? 'version') AND (new_doc -> 'version') IS DISTINCT FROM (old_doc -> 'version') THEN
            RAISE EXCEPTION 'Cannot advance version on frozen row'
                USING ERRCODE = '55000';
        END IF;

        -- Case A: the lifecycle operation changes only lifecycle fields.
        IF transition_allowed AND (new_doc - 'freeze_state' - 'archived_at' - 'archived_by')
            = (old_doc - 'freeze_state' - 'archived_at' - 'archived_by') THEN
            RETURN NEW;
        END IF;

        -- Case B: an allowlisted ledger projection on a row that stays frozen.
        IF NEW.freeze_state = 'frozen'
           AND (old_doc ->> 'archived_at') IS NULL
           AND (new_doc -> 'archived_at') IS NOT DISTINCT FROM (old_doc -> 'archived_at')
           AND (new_doc -> 'archived_by') IS NOT DISTINCT FROM (old_doc -> 'archived_by')
           AND COALESCE(current_setting('komp_ac.allowed_frozen_columns', true), '') <> '' THEN
            allowed_cols := string_to_array(current_setting('komp_ac.allowed_frozen_columns', true), ',');
            IF NOT EXISTS (
                SELECT 1
                FROM (SELECT jsonb_object_keys(old_doc) AS k UNION SELECT jsonb_object_keys(new_doc)) changed
                WHERE (new_doc -> changed.k) IS DISTINCT FROM (old_doc -> changed.k)
                  AND NOT (changed.k = ANY(allowed_cols))
            ) THEN
                RETURN NEW;
            END IF;
        END IF;

        RAISE EXCEPTION 'Frozen row cannot be modified'
            USING ERRCODE = '55000';
    END IF;

    IF NOT transition_allowed AND (
        NEW.freeze_state IS DISTINCT FROM OLD.freeze_state
        OR NEW.archived_at IS DISTINCT FROM OLD.archived_at
        OR NEW.archived_by IS DISTINCT FROM OLD.archived_by
    ) THEN
        RAISE EXCEPTION 'Row lifecycle fields are changed only by lifecycle operations'
            USING ERRCODE = '55000';
    END IF;

    RETURN NEW;
END;
$$;
