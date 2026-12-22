-- migrations/20260501212212_create_script_dependencies.sql

-- This table stores the dependency graph for table scripts
-- More efficient design with better indexing
--
-- Created after table_definition_columns, since a dependency names the link it
-- travels and a link is a column.
CREATE TABLE script_dependencies (
    id BIGSERIAL PRIMARY KEY,

    -- The script that creates this dependency
    script_id BIGINT NOT NULL REFERENCES table_scripts(id) ON DELETE CASCADE,

    -- The table that depends on another (source of dependency)
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,

    -- The table being depended upon (target of dependency)
    target_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,

    -- What type of dependency (for better debugging)
    dependency_type TEXT NOT NULL
        CHECK (dependency_type IN ('column_access', 'related_aggregate', 'quantity_effect')),

    -- Additional context for the referenced column
    context_info JSONB,

    -- The link the script travels to reach the target, by the column carrying
    -- it. A table may point at one target several times -- an invoice names
    -- both a supplier and a buyer in `adresar` -- so the target table alone
    -- cannot say which column holds the referenced row's id, and no string
    -- transformation can recover the missing choice. Storing the column id
    -- rather than the alias means renaming the alias moves nothing.
    --
    -- Null where no single link is travelled: a script reading its own row, and
    -- an aggregate, which follows a whole path recorded in context_info.
    link_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- Enforced here rather than in Rust because three independent paths write
    -- this table -- posting a script, copying a profile, and re-saving after an
    -- alias rename -- and the invariant has to hold for all of them.
    CONSTRAINT script_dependencies_link_column_present CHECK (
        link_column_id IS NOT NULL
        OR dependency_type = 'related_aggregate'
        OR source_table_id = target_table_id
    )
);

-- Indexes for dependency hydration and future graph analysis
CREATE INDEX idx_script_deps_source_target ON script_dependencies (source_table_id, target_table_id);
CREATE INDEX idx_script_deps_by_script ON script_dependencies (script_id);
CREATE INDEX idx_script_deps_by_target ON script_dependencies (target_table_id);
CREATE INDEX idx_script_deps_by_link_column ON script_dependencies (link_column_id);

-- View for easy dependency analysis
CREATE VIEW dependency_graph AS
SELECT
    sd.source_table_id,
    sd.target_table_id,
    st.table_name AS source_table,
    tt.table_name AS target_table,
    sd.dependency_type,
    sd.context_info,
    s.name AS schema_name
FROM script_dependencies sd
JOIN table_definitions st ON sd.source_table_id = st.id
JOIN table_definitions tt ON sd.target_table_id = tt.id
JOIN schemas s ON st.schema_id = s.id;

-- Derived by the dependency compiler. Designers cannot choose whether a
-- formula is live. Projections may also carry a live formula through LOOKUP.
CREATE TABLE table_live_columns (
    column_id BIGINT PRIMARY KEY REFERENCES table_definition_columns(id) ON DELETE CASCADE
);

-- Derived together with table_live_columns. A column whose posting reads
-- balances posts after them. No row when it reads none.
CREATE TABLE table_posting_stages (
    column_id BIGINT PRIMARY KEY REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    stage INTEGER NOT NULL CHECK (stage > 0)
);

-- No row for Ready or Empty. Invalid is a diagnostic, never a saved value.
CREATE TABLE table_row_waiting (
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    target_column TEXT NOT NULL,
    reason TEXT NOT NULL,
    source_table TEXT NOT NULL,
    source_id BIGINT NOT NULL,
    source_column TEXT NOT NULL,
    basis_date DATE,
    PRIMARY KEY (table_definition_id, row_id, target_column)
);
