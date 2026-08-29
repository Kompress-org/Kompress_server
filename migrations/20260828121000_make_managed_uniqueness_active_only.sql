DO $$
DECLARE
    uniqueness RECORD;
BEGIN
    FOR uniqueness IN
        SELECT physical_schema.nspname AS profile_name,
               physical_table.relname AS table_name,
               unique_constraint.conname AS constraint_name,
               unique_constraint.condeferrable AS deferrable,
               constraint_index.indnullsnotdistinct AS nulls_not_distinct,
               string_agg(format('%I', column_definition.attname), ', ' ORDER BY key.ordinality)
                   AS key_columns
        FROM table_definitions definition
        JOIN schemas profile ON profile.id = definition.schema_id
        JOIN pg_namespace physical_schema ON physical_schema.nspname = profile.name
        JOIN pg_class physical_table
          ON physical_table.relnamespace = physical_schema.oid
         AND physical_table.relname = definition.table_name
        JOIN pg_constraint unique_constraint
          ON unique_constraint.conrelid = physical_table.oid
         AND unique_constraint.contype = 'u'
        JOIN pg_index constraint_index
          ON constraint_index.indexrelid = unique_constraint.conindid
        CROSS JOIN LATERAL unnest(unique_constraint.conkey)
            WITH ORDINALITY AS key(attnum, ordinality)
        JOIN pg_attribute column_definition
          ON column_definition.attrelid = physical_table.oid
         AND column_definition.attnum = key.attnum
        WHERE NOT EXISTS (
              SELECT 1
              FROM pg_constraint deleted_guard
              WHERE deleted_guard.conrelid = physical_table.oid
                AND deleted_guard.contype = 'c'
                AND regexp_replace(
                    lower(pg_get_constraintdef(deleted_guard.oid)),
                    '\s', '', 'g'
                ) LIKE '%deleted=false%'
          )
        GROUP BY physical_schema.nspname,
                 physical_table.relname,
                 unique_constraint.conname,
                 unique_constraint.condeferrable,
                 constraint_index.indnullsnotdistinct
    LOOP
        IF uniqueness.deferrable THEN
            RAISE EXCEPTION
                'Cannot make deferrable uniqueness %.%:% active-only',
                uniqueness.profile_name,
                uniqueness.table_name,
                uniqueness.constraint_name;
        END IF;
        EXECUTE format(
            'ALTER TABLE %I.%I DROP CONSTRAINT %I',
            uniqueness.profile_name,
            uniqueness.table_name,
            uniqueness.constraint_name
        );
        EXECUTE format(
            'CREATE UNIQUE INDEX %I ON %I.%I (%s)%s WHERE deleted = FALSE',
            uniqueness.constraint_name,
            uniqueness.profile_name,
            uniqueness.table_name,
            uniqueness.key_columns,
            CASE WHEN uniqueness.nulls_not_distinct THEN ' NULLS NOT DISTINCT' ELSE '' END
        );
    END LOOP;

    FOR uniqueness IN
        SELECT physical_schema.nspname AS profile_name,
               physical_table.relname AS table_name,
               unique_index.relname AS index_name,
               pg_get_indexdef(unique_index.oid) AS create_sql,
               index_definition.indisreplident AS replica_identity
        FROM table_definitions definition
        JOIN schemas profile ON profile.id = definition.schema_id
        JOIN pg_namespace physical_schema ON physical_schema.nspname = profile.name
        JOIN pg_class physical_table
          ON physical_table.relnamespace = physical_schema.oid
         AND physical_table.relname = definition.table_name
        JOIN pg_index index_definition
          ON index_definition.indrelid = physical_table.oid
         AND index_definition.indisunique
         AND NOT index_definition.indisprimary
         AND index_definition.indpred IS NULL
        JOIN pg_class unique_index ON unique_index.oid = index_definition.indexrelid
        WHERE NOT EXISTS (
              SELECT 1 FROM pg_constraint backing_constraint
              WHERE backing_constraint.conindid = unique_index.oid
          )
          AND NOT EXISTS (
              SELECT 1
              FROM pg_constraint deleted_guard
              WHERE deleted_guard.conrelid = physical_table.oid
                AND deleted_guard.contype = 'c'
                AND regexp_replace(
                    lower(pg_get_constraintdef(deleted_guard.oid)),
                    '\s', '', 'g'
                ) LIKE '%deleted=false%'
          )
    LOOP
        IF uniqueness.replica_identity THEN
            RAISE EXCEPTION
                'Cannot make replica identity %.%:% active-only',
                uniqueness.profile_name,
                uniqueness.table_name,
                uniqueness.index_name;
        END IF;
        EXECUTE format(
            'DROP INDEX %I.%I',
            uniqueness.profile_name,
            uniqueness.index_name
        );
        EXECUTE uniqueness.create_sql || ' WHERE deleted = FALSE';
    END LOOP;
END
$$;
