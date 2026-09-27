CREATE TABLE quantity_ledger_owners (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    owner_kind SMALLINT NOT NULL,
    owner_id BIGINT NOT NULL,
    PRIMARY KEY (schema_id, name)
);
