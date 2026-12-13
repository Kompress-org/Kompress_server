-- Interaction rules: dialogs a table shows before a save or a delete, and
-- what their buttons do. `config` is a common::interaction::TableInteractionRule
-- as JSON, which names columns by display name. Its shape and its columns are
-- checked by the server when the rules are saved.
CREATE TABLE table_interactions (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    position INTEGER NOT NULL DEFAULT 0,
    config JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (table_definition_id, name)
);

CREATE INDEX idx_table_interactions_table_order
    ON table_interactions (table_definition_id, position, name);
