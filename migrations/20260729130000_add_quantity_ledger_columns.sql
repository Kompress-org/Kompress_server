UPDATE table_definitions
SET columns = (
    SELECT jsonb_agg(
        column_definition
        || jsonb_build_object('quantity_ledger', FALSE)
    )
    FROM jsonb_array_elements(columns) AS column_definition
);
