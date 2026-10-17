-- Bindings and their field mappings are catalog rows edited in ordinary forms.
-- A binding is used by the exchange only once it is enabled; enabling checks
-- the whole mapping against the shop's manifest.
ALTER TABLE eshop_bindings DROP COLUMN fields;
ALTER TABLE eshop_bindings ADD COLUMN enabled BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE eshop_bindings ADD COLUMN deleted BOOLEAN NOT NULL DEFAULT FALSE;

-- Uniqueness covers live rows only, since deleted rows keep their values. It
-- stays in the database so concurrent writes cannot bind a resource or table twice.
ALTER TABLE eshop_bindings DROP CONSTRAINT eshop_bindings_schema_id_resource_key;
ALTER TABLE eshop_bindings DROP CONSTRAINT eshop_bindings_schema_id_table_id_key;
CREATE UNIQUE INDEX eshop_binding_resource ON eshop_bindings (schema_id, resource) WHERE NOT deleted;
CREATE UNIQUE INDEX eshop_binding_table ON eshop_bindings (schema_id, table_id) WHERE NOT deleted;

-- One shop field read from and written to one ERP column. `conversion` is
-- direct, eur_cents or record_link. A column used by a live row cannot be
-- removed; removing a column takes its deleted rows along.
CREATE TABLE eshop_binding_fields (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    binding_id BIGINT NOT NULL REFERENCES eshop_bindings(id),
    binding_version BIGINT NOT NULL DEFAULT 1,
    field TEXT NOT NULL,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    conversion TEXT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX eshop_binding_field_name ON eshop_binding_fields (binding_id, field) WHERE NOT deleted;
CREATE UNIQUE INDEX eshop_binding_field_column ON eshop_binding_fields (binding_id, column_id) WHERE NOT deleted;
