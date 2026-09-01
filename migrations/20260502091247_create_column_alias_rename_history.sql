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
