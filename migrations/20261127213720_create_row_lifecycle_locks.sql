-- Row lifecycle locks: modules freeze, seal or column-lock individual managed
-- rows. A row's effective state is mirrored into its physical `freeze_state`
-- column; the database trigger enforces permanent immutability for `sealed`
-- rows, while `frozen` and column locks are enforced in application code.

CREATE TABLE table_row_locks (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE RESTRICT,
    row_id BIGINT NOT NULL,
    owner_module TEXT NOT NULL CHECK (btrim(owner_module) <> ''),
    owner_ref TEXT NOT NULL CHECK (btrim(owner_ref) <> ''),
    lock_level TEXT NOT NULL CHECK (lock_level IN ('columns', 'frozen', 'sealed')),
    locked_columns TEXT[] NOT NULL DEFAULT '{}'::TEXT[],
    locked_by UUID REFERENCES users(id) ON DELETE RESTRICT,
    locked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- Shared by overlapping full-row locks. The last release ends the interval.
    held_since TIMESTAMPTZ,
    reason TEXT NOT NULL DEFAULT '',
    CHECK (
        (lock_level = 'columns' AND cardinality(locked_columns) > 0)
        OR (lock_level <> 'columns' AND cardinality(locked_columns) = 0)
    ),
    UNIQUE (schema_id, table_definition_id, row_id, owner_module, owner_ref)
);

CREATE INDEX table_row_locks_target ON table_row_locks (schema_id, table_definition_id, row_id);

-- Two receipts can copy the same stock card version at different ledger positions.
-- This belongs to the referencing row. Its saved versions embed their own positions.
CREATE TABLE table_row_link_positions (
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    positions JSONB NOT NULL,
    nested_pins JSONB NOT NULL,
    PRIMARY KEY (table_definition_id, row_id)
);

CREATE INDEX table_row_link_position_targets
    ON table_row_link_positions USING GIN (nested_pins jsonb_path_ops);

-- A suspension outlives the lock and is removed only on explicit restoration
-- or row deletion. The snapshot contains physical output names, including
-- captured SQL NULLs. A lookup target remains protected until restoration.
CREATE TABLE table_row_lookup_suspensions (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    lookup_values JSONB NOT NULL,
    PRIMARY KEY (schema_id, table_definition_id, row_id)
);

CREATE INDEX table_row_lookup_targets
    ON table_row_lookup_suspensions USING GIN ((lookup_values -> '$pins') jsonb_path_ops);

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
