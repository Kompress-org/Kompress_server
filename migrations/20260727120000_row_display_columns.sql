-- A table names the columns that identify its rows to users, in display order,
-- rather than a single one. An empty list means the row is identified by its id
-- alone, which replaces the previous 'id' sentinel value.

ALTER TABLE table_definitions
    DROP COLUMN row_display_column,
    ADD COLUMN row_display_columns TEXT[] NOT NULL DEFAULT '{}';

-- Every entry must name a real column; 'id' is no longer spelled out, an empty
-- list says the same thing. Enforced here because table definitions are written
-- by several code paths and this keeps the invariant true for all of them.
ALTER TABLE table_definitions
    ADD CONSTRAINT row_display_columns_are_not_id
    CHECK (NOT ('id' = ANY (row_display_columns)));
