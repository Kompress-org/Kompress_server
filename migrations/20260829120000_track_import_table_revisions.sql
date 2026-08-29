CREATE TABLE table_data_import_staged_tables (
    import_id UUID NOT NULL REFERENCES table_data_imports(id) ON DELETE CASCADE,
    table_name TEXT NOT NULL,
    table_definition_id BIGINT NOT NULL,
    import_revision BIGINT NOT NULL CHECK (import_revision > 0),
    PRIMARY KEY (import_id, table_name)
);

ALTER TABLE table_definitions
ADD COLUMN import_revision BIGINT NOT NULL DEFAULT 1
    CHECK (import_revision > 0);

CREATE OR REPLACE FUNCTION public.bump_table_definition_revisions()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.import_revision IS DISTINCT FROM OLD.import_revision
       AND ROW(
           NEW.deleted,
           NEW.table_name,
           NEW.columns,
           NEW.indexes,
           NEW.table_kind,
           NEW.is_global,
           NEW.row_display_columns,
           NEW.created_at,
           NEW.schema_id,
           NEW.root_table_definition_id
       ) IS NOT DISTINCT FROM ROW(
           OLD.deleted,
           OLD.table_name,
           OLD.columns,
           OLD.indexes,
           OLD.table_kind,
           OLD.is_global,
           OLD.row_display_columns,
           OLD.created_at,
           OLD.schema_id,
           OLD.root_table_definition_id
       ) THEN
        NEW.row_revision := OLD.row_revision;
        NEW.import_revision := OLD.import_revision + 1;
    ELSE
        NEW.row_revision := OLD.row_revision + 1;
        NEW.import_revision := OLD.import_revision + 1;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER bump_table_definition_row_revision ON table_definitions;

CREATE TRIGGER bump_table_definition_row_revision
BEFORE UPDATE ON table_definitions
FOR EACH ROW
EXECUTE FUNCTION public.bump_table_definition_revisions();

CREATE OR REPLACE FUNCTION public.bump_import_table_revision_from_script()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = OLD.table_definitions_id;
    ELSE
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = NEW.table_definitions_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER bump_import_revision_from_script
AFTER INSERT OR UPDATE OR DELETE ON table_scripts
FOR EACH ROW
EXECUTE FUNCTION public.bump_import_table_revision_from_script();

CREATE OR REPLACE FUNCTION public.bump_import_table_revision_from_validation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = OLD.table_def_id;
    ELSE
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = NEW.table_def_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER bump_import_revision_from_validation
AFTER INSERT OR UPDATE OR DELETE ON table_validation_rules
FOR EACH ROW
EXECUTE FUNCTION public.bump_import_table_revision_from_validation();

CREATE OR REPLACE FUNCTION public.bump_import_table_revision_from_column()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = OLD.table_definition_id;
    ELSE
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = NEW.table_definition_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER bump_import_revision_from_column
AFTER INSERT OR UPDATE OR DELETE ON table_definition_columns
FOR EACH ROW
EXECUTE FUNCTION public.bump_import_table_revision_from_column();

CREATE OR REPLACE FUNCTION public.bump_import_table_revision_from_link()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = OLD.source_table_id;
    ELSE
        UPDATE table_definitions SET import_revision = import_revision + 1
        WHERE id = NEW.source_table_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER bump_import_revision_from_link
AFTER INSERT OR UPDATE OR DELETE ON table_definition_links
FOR EACH ROW
EXECUTE FUNCTION public.bump_import_table_revision_from_link();

CREATE OR REPLACE FUNCTION public.bump_link_sources_after_target_presentation_change()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE table_definitions source
    SET import_revision = source.import_revision + 1
    WHERE source.id IN (
        SELECT link.source_table_id
        FROM table_definition_links link
        WHERE link.linked_table_id = NEW.id
    );
    RETURN NULL;
END;
$$;

CREATE TRIGGER bump_link_sources_after_target_presentation_change
AFTER UPDATE OF table_name, row_display_columns ON table_definitions
FOR EACH ROW
WHEN (
    OLD.table_name IS DISTINCT FROM NEW.table_name
    OR OLD.row_display_columns IS DISTINCT FROM NEW.row_display_columns
)
EXECUTE FUNCTION public.bump_link_sources_after_target_presentation_change();
