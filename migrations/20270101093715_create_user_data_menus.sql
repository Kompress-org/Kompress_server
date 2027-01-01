-- Per-user layout only. A NULL layout restores defaults without losing the revision.
CREATE TABLE user_data_menus (
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    profile_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    revision BIGINT NOT NULL CHECK (revision > 0),
    layout BYTEA,
    PRIMARY KEY (user_id, profile_id, table_definition_id)
);
