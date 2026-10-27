CREATE TABLE pl_rules (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    result_account BIGINT NOT NULL,
    result_account_version BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX profit_loss_transfer_rule_singleton
    ON pl_rules(schema_id) WHERE deleted = FALSE;
