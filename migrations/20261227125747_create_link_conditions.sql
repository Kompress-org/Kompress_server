-- The linked row's column and the owning row's column must point to the same row.
CREATE TABLE table_definition_link_conditions (
    link_column_id BIGINT NOT NULL REFERENCES table_definition_links(column_id) ON DELETE CASCADE,
    -- Checked at commit: deleting a whole table removes its columns in any order.
    linked_column_id BIGINT NOT NULL REFERENCES table_definition_links(column_id) DEFERRABLE INITIALLY DEFERRED,
    own_column_id BIGINT NOT NULL REFERENCES table_definition_links(column_id) DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (link_column_id, linked_column_id)
);

CREATE INDEX idx_link_conditions_linked ON table_definition_link_conditions (linked_column_id);
CREATE INDEX idx_link_conditions_own ON table_definition_link_conditions (own_column_id);
