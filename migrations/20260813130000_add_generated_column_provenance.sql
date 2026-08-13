-- Records a generated column's stable parent and its role for that parent.
ALTER TABLE table_definition_columns
    ADD COLUMN generated_from_physical_column TEXT,
    ADD COLUMN generated_role TEXT,
    -- A generated column has both or neither: a role with nothing to be a role
    -- of, or a parent with no role in it, is a half-written relationship.
    ADD CONSTRAINT table_definition_columns_generated_provenance_complete CHECK (
        (generated_from_physical_column IS NULL AND generated_role IS NULL)
        OR (generated_from_physical_column IS NOT NULL AND generated_role IS NOT NULL)
    ),
    -- Nothing is generated from itself.
    ADD CONSTRAINT table_definition_columns_generated_from_is_another_column CHECK (
        generated_from_physical_column IS DISTINCT FROM physical_name
    );

-- One role per parent: two columns cannot both be the country of one phone.
CREATE UNIQUE INDEX table_definition_columns_one_column_per_generated_role
    ON table_definition_columns (
        table_definition_id, generated_from_physical_column, generated_role
    )
    WHERE generated_from_physical_column IS NOT NULL;
