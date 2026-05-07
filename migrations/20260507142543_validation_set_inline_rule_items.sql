ALTER TABLE validation_set_rules
    DROP CONSTRAINT validation_set_rules_pkey;

ALTER TABLE validation_set_rules
    ADD COLUMN id BIGSERIAL,
    ADD COLUMN item_kind TEXT,
    ADD COLUMN inline_name TEXT,
    ADD COLUMN inline_description TEXT,
    ADD COLUMN inline_config JSONB;

UPDATE validation_set_rules
SET item_kind = 'global_rule'
WHERE item_kind IS NULL;

ALTER TABLE validation_set_rules
    ALTER COLUMN id SET NOT NULL,
    ALTER COLUMN item_kind SET NOT NULL,
    ALTER COLUMN rule_id DROP NOT NULL,
    ADD PRIMARY KEY (id),
    ADD CONSTRAINT validation_set_rules_item_kind_check
        CHECK (item_kind IN ('global_rule', 'inline_rule')),
    ADD CONSTRAINT validation_set_rules_item_source_check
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
        );
