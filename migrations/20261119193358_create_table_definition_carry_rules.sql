-- Carry rules: what one field of a new record is filled with when the record
-- is opened from a record of table_definition_id. Rules name columns by id,
-- so they follow renames and go away with the columns and links they use.
-- Their shape (which destination needs a link, which rule needs a source,
-- which table each column must belong to) is checked by the server.
CREATE TABLE table_definition_carry_rules (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    -- 'this', 'child' or 'parent'
    destination TEXT NOT NULL,
    -- NULL for 'this'. For 'child' the child table's link to this table, for
    -- 'parent' this table's link to the parent.
    link_column_id BIGINT REFERENCES table_definition_links(column_id) ON DELETE CASCADE,
    -- Column of the new record.
    target_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    -- 'copy', 'increment', 'sticky', 'today' or 'clear'
    rule TEXT NOT NULL,
    -- Column of the record you are on; set only for 'copy' and 'increment'.
    source_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    CONSTRAINT table_definition_carry_rules_one_rule_per_field UNIQUE NULLS NOT DISTINCT
        (table_definition_id, destination, link_column_id, target_column_id)
);

CREATE INDEX idx_table_definition_carry_rules_table
    ON table_definition_carry_rules (table_definition_id);
