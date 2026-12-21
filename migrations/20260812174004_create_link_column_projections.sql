-- Add migration script here
CREATE TABLE table_definition_link_projections (
    output_column_id BIGINT PRIMARY KEY
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    link_column_id BIGINT NOT NULL
        REFERENCES table_definition_links(column_id) ON DELETE CASCADE,
    source_column_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE RESTRICT,
    -- LinkMode: 0 (LOOKUP) reads the row as it is now; 1 (COPIED) reads the version the link saved.
    -- A COPIED link carries only COPIED values; link_paths::validate_definition checks it.
    mode SMALLINT NOT NULL,
    -- The nullable output column holds the manual value, including an explicit
    -- clear. Presence in table_row_value_overrides selects it over the copy.
    overridable BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (NOT overridable OR mode = 1)
);

CREATE INDEX idx_link_projections_link
    ON table_definition_link_projections (link_column_id);

CREATE INDEX idx_link_projections_source
    ON table_definition_link_projections (source_column_id);

-- A stored lookup is usable except when it follows a live formula or an
-- incomplete value. Follow both the link and its source. Stop at a copy.
CREATE FUNCTION public.unavailable_stored_columns(requested_table BIGINT)
RETURNS TABLE (physical_name TEXT, display_name TEXT, live_formula BOOLEAN)
LANGUAGE sql STABLE
AS $$
    WITH RECURSIVE sources(output, input) AS (
        SELECT id, id FROM public.table_definition_columns WHERE table_definition_id = requested_table
        UNION
        SELECT s.output, dependency.id
        FROM sources s
        JOIN public.table_definition_link_projections p ON p.output_column_id = s.input AND p.mode = 0
        JOIN public.table_definition_columns dependency ON dependency.id IN (p.source_column_id, p.link_column_id)
    )
    SELECT output.physical_name, output.display_name, bool_or(script.id IS NOT NULL)
    FROM sources s
    JOIN public.table_definition_columns output ON output.id = s.output
    JOIN public.table_definition_columns input ON input.id = s.input
    LEFT JOIN public.table_live_columns live ON live.column_id = s.input
    LEFT JOIN public.table_scripts script ON live.column_id IS NOT NULL
        AND script.table_definitions_id = input.table_definition_id AND script.target_column = input.physical_name
    WHERE script.id IS NOT NULL OR EXISTS (
        SELECT 1 FROM public.table_row_waiting w
        WHERE w.table_definition_id = input.table_definition_id AND w.target_column = input.physical_name
    )
    GROUP BY output.id ORDER BY output.id
$$;

-- A report scan runs on a different connection from its preparation.
-- Recheck the requested fields in the snapshot of the actual SELECT.
CREATE FUNCTION public.require_report_values(requested_table BIGINT, requested_fields TEXT)
RETURNS BOOLEAN
LANGUAGE plpgsql STABLE
AS $$
DECLARE
    unavailable TEXT;
BEGIN
    SELECT c.display_name INTO unavailable
    FROM public.unavailable_stored_columns(requested_table) c
    WHERE c.physical_name IN (SELECT jsonb_array_elements_text(requested_fields::jsonb))
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'Cannot report on live or incomplete field %', unavailable;
    END IF;
    RETURN TRUE;
END;
$$;
