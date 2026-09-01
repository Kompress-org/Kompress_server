CREATE TABLE alias_change_history (
    id BIGSERIAL PRIMARY KEY,
    change_set_id UUID NOT NULL,
    alias_kind TEXT NOT NULL CHECK (alias_kind IN ('column', 'option')),
    profile_name TEXT NOT NULL,
    table_definition_id BIGINT NOT NULL,
    table_name TEXT NOT NULL,
    column_id BIGINT,
    column_name TEXT NOT NULL,
    option_value TEXT,
    old_alias TEXT,
    new_alias TEXT,
    changed_by_user_id UUID,
    changed_by_user_name TEXT,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK ((alias_kind = 'column' AND option_value IS NULL)
        OR (alias_kind = 'option' AND option_value IS NOT NULL)),
    CHECK (old_alias IS DISTINCT FROM new_alias),
    CHECK (old_alias IS NOT NULL OR new_alias IS NOT NULL)
);

CREATE INDEX idx_alias_change_history_profile_changed_at
    ON alias_change_history (profile_name, changed_at DESC, id DESC);

CREATE INDEX idx_alias_change_history_table_changed_at
    ON alias_change_history (table_definition_id, changed_at DESC, id DESC);

CREATE INDEX idx_alias_change_history_column_changed_at
    ON alias_change_history (column_id, changed_at DESC, id DESC)
    WHERE column_id IS NOT NULL;

CREATE INDEX idx_alias_change_history_actor_changed_at
    ON alias_change_history (changed_by_user_id, changed_at DESC, id DESC)
    WHERE changed_by_user_id IS NOT NULL;

INSERT INTO alias_change_history (
    id, change_set_id, alias_kind, profile_name, table_definition_id,
    table_name, column_name, old_alias, new_alias, changed_at
)
SELECT id, gen_random_uuid(), 'column', profile_name, table_definition_id,
       table_name, new_column_name, old_column_name, new_column_name, created_at
FROM column_alias_rename_history
ORDER BY id;

SELECT setval(
    pg_get_serial_sequence('alias_change_history', 'id'),
    GREATEST(COALESCE((SELECT MAX(id) FROM alias_change_history), 0), 1),
    EXISTS (SELECT 1 FROM alias_change_history)
);

DROP TABLE column_alias_rename_history;

-- Read compatibility for existing server code and external reports. New
-- writes go only through alias_change_history.
CREATE VIEW column_alias_rename_history AS
SELECT id, profile_name, table_definition_id, table_name,
       old_alias AS old_column_name, new_alias AS new_column_name,
       changed_at AS created_at
FROM alias_change_history
WHERE alias_kind = 'column';
