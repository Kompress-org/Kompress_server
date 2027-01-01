-- Every imported document is kept as it came, with how well it fitted its
-- mapping. The tables hold what the mapping understood; this keeps all of it.
-- The mapping is kept by name so its imports outlive it.
CREATE TABLE xml_imports (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    mapping_name TEXT NOT NULL,
    outcome TEXT NOT NULL,
    record_id BIGINT,
    unfilled_links JSONB NOT NULL DEFAULT '[]',
    problems JSONB NOT NULL DEFAULT '[]',
    problem_count INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    xml TEXT NOT NULL,
    imported_by UUID NOT NULL,
    imported_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    revised_by UUID,
    revised_at TIMESTAMPTZ
);

CREATE INDEX xml_imports_table_idx ON xml_imports (table_id, id DESC);
CREATE INDEX xml_imports_table_record_idx ON xml_imports (table_id, record_id);
