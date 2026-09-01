-- User-selected labels for stable machine option values. The table is generic:
-- Rows contain only overrides; every allowed option implicitly has an identity
-- alias. Any column with allowed-values validation can use this storage and
-- input-resolution path.
CREATE TABLE column_option_value_aliases (
    column_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    canonical_value TEXT NOT NULL,
    display_alias TEXT NOT NULL,
    canonical_display_alias TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (column_id, canonical_value),
    UNIQUE (column_id, canonical_display_alias),
    CHECK (canonical_value = BTRIM(canonical_value) AND canonical_value <> ''),
    CHECK (display_alias = BTRIM(display_alias) AND display_alias <> ''),
    CHECK (canonical_display_alias <> '')
);

CREATE INDEX idx_column_option_value_aliases_column
    ON column_option_value_aliases (column_id);
