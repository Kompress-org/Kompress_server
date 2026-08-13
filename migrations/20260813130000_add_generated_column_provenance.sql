-- Records where a generated column came from, so it can be found without
-- knowing its name.
--
-- ACCOUNTING has had this since the beginning: table_accounting_definitions
-- names its columns by physical column, and the posting engine reads them from
-- there, which is why an ACCOUNTING column can be renamed freely. The PHONE and
-- IBAN companions had no equivalent. They were found by rebuilding their names
-- from the parent column's name -- enrich_phone_values asked for
-- format!("{parent}_country") -- so a renamed companion, or a renamed parent,
-- was a column the write path could no longer find.
--
-- These two columns are that missing relationship. The physical column is what
-- is stored, because it is the one name that never changes.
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

-- Backfill by the expansion order and field types, not by display names: either
-- the parent or a companion may already have been renamed. PHONE and IBAN have
-- always emitted their four companions immediately after the parent, in this
-- order.
UPDATE table_definition_columns AS companion
SET generated_from_physical_column = parent.physical_name,
    generated_role = mapping.role
FROM (
    VALUES
        ('phone_extension', 'phone', 1, 'extension'),
        ('phone_type', 'phone', 2, 'type'),
        ('phone_country', 'phone', 3, 'country'),
        ('phone_calling_code', 'phone', 4, 'calling_code'),
        ('iban_country', 'iban', 1, 'country'),
        ('iban_bban', 'iban', 2, 'bban'),
        ('iban_bank_identifier', 'iban', 3, 'bank_identifier'),
        ('iban_branch_identifier', 'iban', 4, 'branch_identifier')
) AS mapping(companion_type, parent_type, ordinal_offset, role),
    table_definition_columns AS parent
WHERE lower(companion.field_type) = mapping.companion_type
  AND parent.table_definition_id = companion.table_definition_id
  AND lower(parent.field_type) = mapping.parent_type
  AND companion.ordinal = parent.ordinal + mapping.ordinal_offset;

-- The new write path deliberately has no name-based fallback. Refuse an
-- upgrade whose historical rows do not match the expansion invariant instead
-- of installing metadata that would make those tables fail later at row write.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM table_definition_columns
        WHERE lower(field_type) IN (
            'phone_extension', 'phone_type', 'phone_country', 'phone_calling_code',
            'iban_country', 'iban_bban', 'iban_bank_identifier', 'iban_branch_identifier'
        )
          AND generated_from_physical_column IS NULL
    ) THEN
        RAISE EXCEPTION
            'Could not recover generated-column provenance for every PHONE/IBAN companion';
    END IF;
END
$$;
