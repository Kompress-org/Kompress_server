BEGIN;

WITH new_schema AS (
    INSERT INTO schemas (name)
    VALUES ('search_test_2026')
    RETURNING id
),
new_table AS (
    INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
    SELECT
        id,
        'test_me',
        '[
            {"name":"firma","field_type":"text"},
            {"name":"kz","field_type":"text"},
            {"name":"drc","field_type":"text"},
            {"name":"vztah","field_type":"text"},
            {"name":"ulica","field_type":"text"},
            {"name":"psc","field_type":"text"},
            {"name":"mesto","field_type":"text"},
            {"name":"stat","field_type":"text"},
            {"name":"banka","field_type":"text"},
            {"name":"ucet","field_type":"text"},
            {"name":"skladmesto","field_type":"text"},
            {"name":"ico","field_type":"text"},
            {"name":"kontakt","field_type":"text"},
            {"name":"tel","field_type":"text"},
            {"name":"skladulica","field_type":"text"},
            {"name":"fax","field_type":"text"}
        ]'::jsonb,
        '[]'::jsonb
    FROM new_schema
    RETURNING id
),
columns(ordinal, physical_name, display_name, field_type) AS (
    VALUES
        (1, '1', 'firma', 'text'),
        (2, '2', 'kz', 'text'),
        (3, '3', 'drc', 'text'),
        (4, '4', 'vztah', 'text'),
        (5, '5', 'ulica', 'text'),
        (6, '6', 'psc', 'text'),
        (7, '7', 'mesto', 'text'),
        (8, '8', 'stat', 'text'),
        (9, '9', 'banka', 'text'),
        (10, '10', 'ucet', 'text'),
        (11, '11', 'skladmesto', 'text'),
        (12, '12', 'ico', 'text'),
        (13, '13', 'kontakt', 'text'),
        (14, '14', 'tel', 'text'),
        (15, '15', 'skladulica', 'text'),
        (16, '16', 'fax', 'text')
),
inserted_columns AS (
    INSERT INTO table_definition_columns (
        table_definition_id,
        ordinal,
        physical_name,
        display_name,
        field_type
    )
    SELECT
        new_table.id,
        columns.ordinal,
        columns.physical_name,
        columns.display_name,
        columns.field_type
    FROM new_table
    CROSS JOIN columns
    RETURNING table_definition_id, physical_name
),
validation_rows AS (
    INSERT INTO table_validation_rules (table_def_id, data_key, config)
    SELECT
        table_definition_id,
        physical_name,
        jsonb_build_object(
            'data_key', physical_name,
            'limits', NULL,
            'pattern', NULL,
            'allowed_values', NULL,
            'external_validation_enabled', false,
            'mask', NULL,
            'required', false,
            'locked', false
        )
    FROM inserted_columns
)
SELECT 1;

CREATE SCHEMA "search_test_2026";

CREATE TABLE "search_test_2026"."test_me" (
    id BIGSERIAL PRIMARY KEY,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    "1" TEXT,
    "2" TEXT,
    "3" TEXT,
    "4" TEXT,
    "5" TEXT,
    "6" TEXT,
    "7" TEXT,
    "8" TEXT,
    "9" TEXT,
    "10" TEXT,
    "11" TEXT,
    "12" TEXT,
    "13" TEXT,
    "14" TEXT,
    "15" TEXT,
    "16" TEXT,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

COMMIT;
