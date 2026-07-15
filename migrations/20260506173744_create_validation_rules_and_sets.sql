CREATE TABLE validation_rule_definitions (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT
        REFERENCES schemas(id)
        ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT,
    config JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, name)
);

CREATE TABLE validation_sets (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT
        REFERENCES schemas(id)
        ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, name)
);

CREATE TABLE validation_set_rules (
    id BIGSERIAL PRIMARY KEY,
    set_id BIGINT NOT NULL
        REFERENCES validation_sets(id)
        ON DELETE CASCADE,
    rule_id BIGINT
        REFERENCES validation_rule_definitions(id)
        ON DELETE CASCADE,
    position INT NOT NULL,
    item_kind TEXT NOT NULL,
    inline_name TEXT,
    inline_description TEXT,
    inline_config JSONB,
    UNIQUE (set_id, position),
    CONSTRAINT validation_set_rules_item_kind_check
        CHECK (item_kind IN ('global_rule', 'inline_rule')),
    CONSTRAINT validation_set_rules_item_source_check
        CHECK (
            (
                item_kind = 'global_rule'
                AND rule_id IS NOT NULL
                AND inline_config IS NULL
            )
            OR
            (
                item_kind = 'inline_rule'
                AND rule_id IS NULL
                AND inline_config IS NOT NULL
            )
        )
);

CREATE INDEX idx_validation_rule_definitions_schema
    ON validation_rule_definitions (schema_id);

CREATE UNIQUE INDEX validation_rule_definitions_global_name_key
    ON validation_rule_definitions (name)
    WHERE schema_id IS NULL;

CREATE INDEX idx_validation_sets_schema
    ON validation_sets (schema_id);

CREATE UNIQUE INDEX validation_sets_global_name_key
    ON validation_sets (name)
    WHERE schema_id IS NULL;

CREATE INDEX idx_validation_set_rules_set
    ON validation_set_rules (set_id, position);
