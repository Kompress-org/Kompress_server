use common::field_type::FieldType;
use crate::tables_data::write_transaction;
use crate::table_definition::models::ColumnDeclaration;
use crate::db::DatabaseContext;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use std::collections::{HashMap, HashSet};

use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, EmptyTableDefinition, PutTableDefinitionRequest,
    PutTableDefinitionResponse,
};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::table_data_state::{reject_if_table_has_rows, table_has_rows_in_tx};
use crate::table_definition::operations::add_table_columns::{
    ChildReferenceCreation, execute_add_columns, prepare_add_columns,
};
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};

struct StoredTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    row_display_columns: Vec<String>,
    table_kind: ManagedTableKind,
}

struct StoredColumn {
    id: i64,
    physical_name: String,
    display_name: String,
    field_type: FieldType,
    generated_from_physical_column: Option<String>,
}

struct Projection {
    output_column_id: i64,
    link_column_id: i64,
    source_column_id: i64,
}

enum PreparedPutAdditions {
    Ordinary(super::add_table_columns::PreparedAddColumns),
    WithProjections(AddTableColumnsRequest),
}

/// Atomically edits an empty dynamic table, optionally replacing its full column order.
///
/// Removal is identity-based. In particular, aliases are presentation and are
/// never interpreted as column identity. The physical table is locked before
/// the emptiness check so a concurrent insert cannot race the structural edit.
pub async fn put_table_definition(
    db_pool: &DatabaseContext,
    request: PutTableDefinitionRequest,
) -> Result<PutTableDefinitionResponse, Status> {
    write_transaction::retry(|| put_table_definition_attempt(db_pool, request.clone())).await
}

async fn put_table_definition_attempt(
    db_pool: &DatabaseContext,
    mut request: PutTableDefinitionRequest,
) -> Result<PutTableDefinitionResponse, Status> {
    if let Some(replacement) = &request.replacement {
        if !request.remove_column_ids.is_empty() || !request.add_columns.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-0c43bc736a79",
            ));
        }
        request.add_columns = super::replace_empty_definition::new_columns(replacement)?;
    }
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name =
        validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    let new_table_name =
        validate_table_identifier(&request.new_table_name, TableIdentifierKind::UserTable)?;
    let rename_requested = new_table_name != table_name;
    crate::capabilities::registry().validate_table_rename(&new_table_name)?;
    if request.expected_table_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }
    if request.remove_column_ids.is_empty()
        && request.add_columns.is_empty()
        && !rename_requested
        && request.replacement.is_none()
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f3e583e15ea6",
        ));
    }
    if request.add_columns.is_empty()
        && (!request.add_indexes.is_empty() || !request.generated_aliases.is_empty()
            || !request.nonnegative_ledger_columns.is_empty())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-7d8da7791069",
        ));
    }

    let prepared_additions = if request.add_columns.is_empty() {
        None
    } else {
        let additions = AddTableColumnsRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            columns: request.add_columns,
            indexes: request.add_indexes,
            generated_aliases: request.generated_aliases,
            nonnegative_ledger_columns: request.nonnegative_ledger_columns,
        };
        if additions
            .columns
            .iter()
            .any(super::link_column_projection::has_linked_value)
        {
            Some(PreparedPutAdditions::WithProjections(additions))
        } else {
            Some(PreparedPutAdditions::Ordinary(prepare_add_columns(
                additions,
            )?))
        }
    };

    let mut seen_remove_ids = HashSet::new();
    for id in &request.remove_column_ids {
        if *id <= 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-5f04a247f33c",
            ));
        }
        if !seen_remove_ids.insert(*id) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-5e5ea5567014",
                &[("v0", format!("{}", id))],
            ));
        }
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = write_transaction::begin(db_pool).await?;
    let response = execute_put(
        &mut tx,
        &profile_name,
        &table_name,
        &new_table_name,
        rename_requested,
        request.expected_table_revision,
        request.remove_column_ids,
        request.cascade_delete_interactions,
        prepared_additions,
        request.replacement,
    )
    .await?;
    write_transaction::commit_schema(tx, None, schema_change).await?;
    Ok(response)
}

#[allow(clippy::too_many_arguments)]
async fn execute_put(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    new_table_name: &str,
    rename_requested: bool,
    expected_table_revision: i64,
    mut remove_column_ids: Vec<i64>,
    cascade_delete_interactions: bool,
    prepared_additions: Option<PreparedPutAdditions>,
    replacement: Option<EmptyTableDefinition>,
) -> Result<PutTableDefinitionResponse, Status> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        profile_name,
        table_name,
    )
    .await?;
    let stored_table_name = resolved.table_name.clone();
    let table = sqlx::query_as!(
        StoredTable,
        r#"SELECT id, row_revision, columns, indexes, row_display_columns,
                  table_kind AS "table_kind: ManagedTableKind"
           FROM table_definitions
           WHERE id = $1 AND deleted = FALSE
           FOR UPDATE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    let source = crate::catalog::shared::table_source::load(&mut **tx, table.id).await?;
    crate::catalog::shared::features::CatalogFeatures::new(
        table.table_kind,
        &source.relation,
        source.storage.as_ref(),
    )
    .require(common::proto::kompress::table_definition::CatalogFeature::ReplaceDefinition)?;
    if table.row_revision != expected_table_revision {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", format!("{}", expected_table_revision)),
                ("v1", format!("{}", table.row_revision)),
            ],
        ));
    }

    let lock_sql = format!(
        r#"LOCK TABLE "{}"."{}" IN ACCESS EXCLUSIVE MODE"#,
        resolved.schema_name, stored_table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(lock_sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock table: {error}")))?;
    let lookup_removals = sqlx::query_scalar!(
        r#"SELECT COUNT(*) AS "count!" FROM table_definition_link_projections p
         JOIN table_definition_columns c ON c.id = p.output_column_id
         WHERE c.table_definition_id = $1 AND c.id = ANY($2) AND NOT p.overridable"#,
        table.id, &remove_column_ids,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let only_lookup_removals = !remove_column_ids.is_empty()
        && lookup_removals == remove_column_ids.len() as i64
        && prepared_additions.is_none() && replacement.is_none() && !rename_requested;
    reject_if_table_has_rows(
        !only_lookup_removals && table_has_rows_in_tx(tx, &resolved.schema_name, &stored_table_name).await?,
        "Updating table definitions",
        &resolved.schema_name,
        &stored_table_name,
    )?;

    let replacement_plan = match replacement {
        Some(definition) => {
            let plan = super::replace_empty_definition::prepare(tx, table.id, definition).await?;
            remove_column_ids = plan.removed_column_ids.clone();
            Some(plan)
        }
        None => None,
    };
    let mut sql_statements = Vec::new();
    let mut unique_groups = Vec::new();
    if !remove_column_ids.is_empty() {
        unique_groups = super::unique_groups::load(tx, table.id).await?;
        sql_statements.push(
            remove_columns(
                tx,
                &table,
                &resolved.schema_name,
                &stored_table_name,
                &remove_column_ids,
                cascade_delete_interactions,
            )
            .await?,
        );
    }

    if let Some(prepared) = prepared_additions {
        let response = match prepared {
            PreparedPutAdditions::Ordinary(prepared) => execute_add_columns(tx, prepared).await?,
            PreparedPutAdditions::WithProjections(request) => {
                super::link_column_projection::execute_add_table_columns_with_projections(
                    tx, request, ChildReferenceCreation::Immediate,
                )
                .await?
            }
        };
        sql_statements.push(response.sql);
    }

    if let Some(plan) = replacement_plan {
        super::replace_empty_definition::apply_order(tx, table.id, plan).await?;
    }
    if !unique_groups.is_empty() {
        super::unique_groups::restore(
            tx, table.id, &resolved.schema_name, &stored_table_name, unique_groups,
        ).await?;
    }

    if rename_requested && new_table_name != stored_table_name {
        sql_statements
            .push(rename_table(tx, &resolved, &table, &stored_table_name, new_table_name).await?);
    }

    crate::catalog::shared::link_paths::validate_definition(tx, table.id).await?;
    crate::search::enqueue_table_search_reindex(tx, &resolved.schema_name, new_table_name).await
        .map_err(crate::error::internal)?;
    let table_revision =
        crate::catalog::repo::tables::row_revision_by_id(&mut **tx, table.id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(|error| {
                crate::error::internal(format!("Failed to read new table revision: {error}"))
            })?;

    Ok(PutTableDefinitionResponse {
        success: true,
        sql: sql_statements.join("\n"),
        table_revision,
        removed_column_ids: remove_column_ids,
    })
}

async fn rename_script_tables(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    old: &str,
    new: &str,
) -> Result<(), Status> {
    use crate::error::internal;
    use crate::script_support::naming::ScriptNaming;
    use crate::table_script::dependencies::{DependencyKind, ScriptDependencyContext};

    // A table can be an intermediate hop without being either endpoint.
    // Aggregate paths are resolved entirely within the script's schema.
    let rows = sqlx::query!(
        "SELECT d.id, d.script_id, d.target_table_id, d.context_info, s.script
         FROM script_dependencies d JOIN table_scripts s ON s.id = d.script_id
         WHERE s.schema_id = $1 AND d.dependency_type = $2
         ORDER BY s.id, d.id FOR UPDATE OF s, d",
        schema, DependencyKind::RelatedAggregate.as_str(),
    ).fetch_all(&mut **tx).await.map_err(internal)?;
    let mut rewritten = HashSet::new();
    for row in rows {
        let mut context = crate::table_script::derived::decode_dependency(
            DependencyKind::RelatedAggregate,
            row.context_info.ok_or_else(|| internal("Missing aggregate dependency"))?,
        )?;
        let ScriptDependencyContext::RelatedAggregate { via_table, path, .. } = &mut context else {
            return Err(internal("Expected an aggregate dependency"));
        };
        let named = row.target_table_id == table || via_table == old;
        let mut changed = false;
        for name in std::iter::once(via_table).chain(path.iter_mut().flat_map(|hop| {
            [&mut hop.from_table, &mut hop.to_table, &mut hop.fk_source_table]
        })) {
            if name == old {
                new.clone_into(name);
                changed = true;
            }
        }
        if changed {
            sqlx::query("UPDATE script_dependencies SET context_info = $1 WHERE id = $2")
                .bind(sqlx::types::Json(&context)).bind(row.id)
                .execute(&mut **tx).await.map_err(internal)?;
        }
        if named && rewritten.insert(row.script_id) {
            let script = ScriptNaming::rename_aggregate_table(&row.script, old, new)?;
            sqlx::query("UPDATE table_scripts SET script = $1 WHERE id = $2")
                .bind(script).bind(row.script_id).execute(&mut **tx).await.map_err(internal)?;
        }
    }
    sqlx::query("UPDATE table_scripts SET target_table = $1 WHERE table_definitions_id = $2")
        .bind(new).bind(table).execute(&mut **tx).await.map_err(internal)?;
    Ok(())
}

/// Renames both the physical relation and every catalog spelling that is
/// intentionally name-based. Link identities themselves are IDs, but their
/// human-readable field types are retained in both normalized and JSON
/// metadata for copying and inspection.
async fn rename_table(
    tx: &mut Transaction<'_, Postgres>,
    resolved: &crate::catalog::shared::table_resolution::ResolvedTable,
    table: &StoredTable,
    old_name: &str,
    new_name: &str,
) -> Result<String, Status> {
    // Serialize against creation and another rename of this visible name. The
    // namespace is shared with PostTableDefinition's table-scope lock.
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(20_260_812_i32)
        .bind(common::alias::canonical_table_name(new_name))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock table scope: {error}")))?;

    let conflict = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definitions candidate
               WHERE candidate.id <> $1
                 AND candidate.canonical_table_name = $2
                 AND ($3 OR candidate.is_global OR candidate.schema_id = $4)
                 AND candidate.deleted = FALSE
           ) AS "exists!""#,
        table.id,
        common::alias::canonical_table_name(new_name),
        resolved.is_global,
        resolved.schema_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Rename conflict lookup failed: {error}")))?;
    if conflict {
        return Err(crate::i18n::status_args(
            tonic::Code::AlreadyExists,
            "server-template-81201ac1a73c",
            &[("v0", format!("{}", new_name))],
        ));
    }
    crate::table_interaction::repo::guard_table_rename(&mut **tx, table.id, old_name).await?;
    crate::capabilities::registry()
        .definition(
            tx,
            crate::capabilities::DefinitionPhase::BeforeRename,
            crate::capabilities::DefinitionContext {
                schema_id: resolved.schema_id,
                profile_name: &resolved.schema_name,
                table_definition_id: Some(table.id),
                table_name: old_name,
                global: resolved.is_global,
                profile_is_new: false,
            },
            &[],
            None,
        )
        .await?;
    rename_script_tables(tx, resolved.schema_id, table.id, old_name, new_name).await?;

    // Indexes are schema-scoped, so leaving their old table prefix behind
    // would prevent creating another table with the released name. Reading
    // PostgreSQL's catalog also covers generated partial indexes which are
    // deliberately absent from the user-facing `indexes` JSON.
    let index_names = sqlx::query_scalar::<_, String>(
        r#"SELECT indexname FROM pg_indexes
           WHERE schemaname = $1 AND tablename = $2
           ORDER BY indexname"#,
    )
    .bind(&resolved.schema_name)
    .bind(old_name)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Physical index lookup failed: {error}")))?;

    let mut rename_index_sql = Vec::new();
    let old_index_prefix = format!("idx_{old_name}_");
    for old_index in index_names {
        let new_index = if old_index == format!("{old_name}_pkey") {
            format!("{new_name}_pkey")
        } else if let Some(suffix) = old_index.strip_prefix(&old_index_prefix) {
            format!("idx_{new_name}_{suffix}")
        } else {
            continue;
        };
        rename_index_sql.push(format!(
            r#"ALTER INDEX "{}"."{}" RENAME TO "{}""#,
            resolved.schema_name, old_index, new_index
        ));
    }
    for statement in &rename_index_sql {
        sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Index rename failed: {error}")))?;
    }

    let old_link_type = FieldType::Link(old_name.to_string()).to_string();
    let new_link_type = FieldType::Link(new_name.to_string()).to_string();
    sqlx::query!(
        r#"UPDATE table_definition_columns column_meta
           SET field_type = $1
           FROM table_definition_links link
           WHERE link.column_id = column_meta.id
             AND link.linked_table_id = $2"#,
        new_link_type,
        table.id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Link metadata rename failed: {error}")))?;
    sqlx::query!(
        r#"UPDATE table_definitions source
           SET columns = rewritten.columns
           FROM (
               SELECT definition.id,
                      jsonb_agg(
                          CASE WHEN lower(btrim(item.value ->> 'field_type')) = $1
                               THEN jsonb_set(item.value, '{field_type}', to_jsonb($2::text))
                               ELSE item.value END
                          ORDER BY item.ordinality
                      ) AS columns
               FROM table_definitions definition
               CROSS JOIN LATERAL jsonb_array_elements(definition.columns)
                   WITH ORDINALITY AS item(value, ordinality)
               WHERE definition.id IN (
                   SELECT DISTINCT link.source_table_id
                   FROM table_definition_links link
                   WHERE link.linked_table_id = $3
               )
               GROUP BY definition.id
           ) rewritten
           WHERE source.id = rewritten.id"#,
        old_link_type.to_ascii_lowercase(),
        new_link_type,
        table.id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Stored link rename failed: {error}")))?;

    let alter_table = format!(
        r#"ALTER TABLE "{}"."{}" RENAME TO "{}""#,
        resolved.schema_name, old_name, new_name
    );
    sqlx::query(sqlx::AssertSqlSafe(alter_table.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Physical table rename failed: {error}"))
        })?;
    sqlx::query!("UPDATE table_definitions SET table_name = $1 WHERE id = $2", new_name, table.id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Table metadata rename failed: {error}"))
        })?;
    crate::table_definition::recipe::record_table_renamed(tx, table.id, old_name, new_name).await?;

    Ok(std::iter::once(alter_table)
        .chain(rename_index_sql)
        .collect::<Vec<_>>()
        .join("\n"))
}

async fn remove_columns(
    tx: &mut Transaction<'_, Postgres>,
    table: &StoredTable,
    schema_name: &str,
    table_name: &str,
    remove_column_ids: &[i64],
    cascade_delete_interactions: bool,
) -> Result<String, Status> {
    let columns = sqlx::query!(
        r#"SELECT id, physical_name, display_name, field_type, generated_from_physical_column
           FROM table_definition_columns
           WHERE table_definition_id = $1 AND child_link_column_id IS NULL
           ORDER BY ordinal"#,
        table.id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?
    .into_iter()
    .map(|row| {
        Ok(StoredColumn {
            id: row.id,
            physical_name: row.physical_name,
            display_name: row.display_name,
            field_type: FieldType::parse(&row.field_type).map_err(crate::error::internal)?,
            generated_from_physical_column: row.generated_from_physical_column,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;
    let by_id = columns
        .iter()
        .map(|column| (column.id, column))
        .collect::<HashMap<_, _>>();
    let remove_ids = remove_column_ids.iter().copied().collect::<HashSet<_>>();
    for id in &remove_ids {
        if !by_id.contains_key(id) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d6a164bfcda3",
                &[("v0", format!("{}", id)), ("v1", format!("{}", table_name))],
            ));
        }
    }

    let id_by_physical = columns
        .iter()
        .map(|column| (column.physical_name.as_str(), column.id))
        .collect::<HashMap<_, _>>();
    for column in &columns {
        let Some(parent_physical) = column.generated_from_physical_column.as_deref() else {
            continue;
        };
        let parent_id = id_by_physical.get(parent_physical).ok_or_else(|| {
            crate::error::internal(format!(
                "Generated column '{}' has no generating column",
                column.display_name
            ))
        })?;
        if remove_ids.contains(parent_id) != remove_ids.contains(&column.id) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-bd9e8dec00e8",
                &[("v0", format!("{}", column.display_name))],
            ));
        }
    }

    super::link_conditions::remove(tx, remove_column_ids).await?;
    let projections = sqlx::query_as!(
        Projection,
        r#"SELECT output_column_id, link_column_id, source_column_id
           FROM table_definition_link_projections"#,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Projection lookup failed: {error}")))?;
    for projection in &projections {
        if remove_ids.contains(&projection.link_column_id)
            && !remove_ids.contains(&projection.output_column_id)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-903cffd4e97d",
            ));
        }
        if remove_ids.contains(&projection.source_column_id)
            && !remove_ids.contains(&projection.output_column_id)
        {
            let column = by_id[&projection.source_column_id];
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7f7908a6c70e",
                &[
                    ("v0", format!("{}", column.display_name)),
                    ("v1", format!("{}", column.field_type)),
                ],
            ));
        }
    }

    reject_managed_or_scripted_columns(tx, table.id, &remove_ids).await?;
    crate::column_types::row_currency::guard_column_removal(tx, remove_column_ids).await?;
    crate::ledgers::posting::guard_column_removal(tx, remove_column_ids).await?;
    let removed = remove_ids.iter().map(|id| by_id[id]).collect::<Vec<_>>();
    let removed_names = removed
        .iter()
        .map(|column| column.display_name.as_str())
        .collect::<HashSet<_>>();
    let mut groups = super::unique_groups::load(tx, table.id).await?;
    let count = groups.len();
    groups.retain(|group| !group.columns.iter().any(|name| removed_names.contains(name.as_str())));
    if groups.len() != count {
        super::unique_groups::replace(tx, table.id, schema_name, table_name, groups).await?;
    }
    crate::table_interaction::repo::guard_or_cascade_column_removal(
        tx,
        table.id,
        table_name,
        &removed_names,
        cascade_delete_interactions,
    )
    .await?;
    let physical_names = removed
        .iter()
        .map(|column| column.physical_name.clone())
        .collect::<Vec<_>>();
    crate::table_definition::lifecycle_policy::guard_column_removal(
        tx,
        table.id,
        &physical_names,
    )
    .await?;
    crate::table_definition::qr_input_config::prune_removed_columns(
        tx,
        table.id,
        &physical_names,
    )
    .await?;
    crate::table_definition::ui_helper::prune_removed_columns(
        tx,
        table.id,
        &physical_names,
    )
    .await?;
    let incoming = sqlx::query_as::<_, (String, String)>(
        r#"SELECT constraint_meta.conname::text, attribute.attname::text
           FROM pg_constraint constraint_meta
           JOIN pg_attribute attribute ON attribute.attrelid = constraint_meta.confrelid
             AND attribute.attnum = ANY(constraint_meta.confkey)
           JOIN pg_class relation ON relation.oid = attribute.attrelid
           JOIN pg_namespace schema ON schema.oid = relation.relnamespace
           WHERE constraint_meta.contype = 'f' AND schema.nspname = $1 AND relation.relname = $2
             AND attribute.attname::text = ANY($3::text[])
           ORDER BY constraint_meta.conname LIMIT 1"#,
    )
    .bind(schema_name)
    .bind(table_name)
    .bind(&physical_names)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if let Some((constraint, physical)) = incoming {
        let column = removed
            .iter()
            .find(|column| column.physical_name == physical)
            .ok_or_else(|| crate::error::internal("Referenced removal column is missing"))?;
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-2b0ca6e64a7b",
            &[
                ("v0", format!("{}", column.display_name)),
                ("v1", format!("{}", constraint)),
                ("v2", format!("{}", column.field_type)),
            ],
        ));
    }
    crate::capabilities::registry()
        .remove_columns(
            tx,
            table.id,
            &removed
                .iter()
                .map(|column| column.physical_name.as_str())
                .collect::<Vec<_>>(),
        )
        .await?;
    let removed_physicals = removed
        .iter()
        .map(|column| column.physical_name.as_str())
        .collect::<HashSet<_>>();

    let link_version_columns = sqlx::query_scalar!(
        "SELECT version_column_name FROM table_definition_links WHERE column_id = ANY($1)",
        remove_column_ids,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Link metadata lookup failed: {error}")))?;

    let definitions = serde_json::from_value::<Vec<ColumnDeclaration>>(table.columns.clone())
        .map_err(|error| crate::error::internal(format!("Failed to parse table columns: {error}")))?
        .into_iter()
        .filter(|column| !removed_names.contains(column.name.as_str()))
        .collect::<Vec<_>>();
    let indexes = serde_json::from_value::<Vec<String>>(table.indexes.clone())
        .map_err(|error| crate::error::internal(format!("Failed to parse table indexes: {error}")))?
        .into_iter()
        .filter(|index| !removed_names.contains(index.as_str()))
        .collect::<Vec<_>>();
    let row_display_columns = table
        .row_display_columns
        .iter()
        .filter(|column| !removed_names.contains(column.as_str()))
        .cloned()
        .collect::<Vec<_>>();

    let mut physical_columns = removed_physicals
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    physical_columns.extend(link_version_columns);
    physical_columns.sort();
    physical_columns.dedup();
    let catalog_columns = physical_columns.clone();
    let lookup_columns = sqlx::query!(
        r#"SELECT output.physical_name, link.version_column_name AS "version_column_name?"
         FROM table_definition_link_projections p
         JOIN table_definition_columns output ON output.id = p.output_column_id
         LEFT JOIN table_definition_links link ON link.column_id = output.id
         WHERE output.id = ANY($1) AND NOT p.overridable"#,
        remove_column_ids,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    physical_columns.retain(|column| !lookup_columns.iter().any(|lookup| &lookup.physical_name == column || lookup.version_column_name.as_ref() == Some(column)));
    let clauses = physical_columns
        .iter()
        .map(|physical| format!(r#"DROP COLUMN "{physical}""#))
        .collect::<Vec<_>>();
    let alter_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(
            r#"ALTER TABLE "{schema_name}"."{table_name}" {}"#,
            clauses.join(", ")
        )
    };
    if !alter_sql.is_empty() {
        sqlx::query(sqlx::AssertSqlSafe(alter_sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                if error
                    .as_database_error()
                    .and_then(|error| error.code())
                    .as_deref()
                    == Some("2BP01")
                {
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-43c62ca59d24")
                } else {
                    crate::error::internal(format!("Column removal failed: {error}"))
                }
            })?;
    }

    let last_removed = physical_names.iter().filter_map(|name| name.parse::<i64>().ok()).max().unwrap_or(0);
    crate::catalog::shared::entries::remove_catalog_columns(tx, table.id, &catalog_columns)
        .await?;
    sqlx::query!(
        r#"UPDATE table_definitions
           SET columns = $1, indexes = $2, row_display_columns = $3,
               last_removed_column = GREATEST(last_removed_column, $5)
           WHERE id = $4"#,
        serde_json::to_value(definitions).map_err(|error| {
            crate::error::internal(format!("Failed to serialize table columns: {error}"))
        })?,
        serde_json::to_value(indexes).map_err(|error| {
            crate::error::internal(format!("Failed to serialize table indexes: {error}"))
        })?,
        &row_display_columns,
        table.id,
        last_removed,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Definition update failed: {error}")))?;

    crate::table_definition::recipe::record_removed(
        tx,
        table.id,
        &removed.iter().map(|column| column.display_name.clone()).collect::<Vec<_>>(),
    )
    .await?;
    Ok(alter_sql)
}

async fn reject_managed_or_scripted_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    remove_ids: &HashSet<i64>,
) -> Result<(), Status> {
    let restrictions = crate::capabilities::registry()
        .column_restrictions(&mut **tx, table_definition_id)
        .await?;
    for id in remove_ids {
        if let Some(message) = restrictions.get(id).and_then(|policy| policy.remove_error) {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, message));
        }
    }

    let table_name = crate::catalog::repo::tables::name_by_id(&mut **tx, table_definition_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(|error| crate::error::internal(format!("Script table lookup failed: {error}")))?;
    let remove_ids_list = remove_ids.iter().copied().collect::<Vec<_>>();
    let columns = sqlx::query!(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE id = ANY($1)",
        &remove_ids_list,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Removed column lookup failed: {error}")))?;
    let usage = crate::table_script::usage::TableUsage::load(tx, table_definition_id).await?;
    let candidates = &usage.scripts;
    for row in columns {
        let (id, physical_name, display_name) = (row.id, row.physical_name, row.display_name);
        for candidate in candidates {
            if let Some(reason) = script_column_removal_reason(
                table_definition_id, &table_name, id, &physical_name, candidate,
            ) {
                let key = match reason {
                    ScriptColumnRemovalReason::Calculated => "server-column-script-calculated",
                    ScriptColumnRemovalReason::Used => "server-column-script-used",
                };
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    key,
                    &[
                        ("column", display_name),
                        ("table", candidate.script_table.clone()),
                        ("script", candidate.script_column.clone()),
                    ],
                ));
            }
        }
    }
    Ok(())
}

use crate::table_script::usage::{
    ScriptColumnRemovalReason, script_column_removal_reason,
};

#[cfg(test)]
mod script_column_removal_tests {
    use super::*;
    use crate::table_script::usage::ScriptColumnUse;
    use crate::table_script::dependencies::{
        AggregateOperation, RelationshipHop, ScriptDependencyContext,
    };

    fn candidate(context: Option<ScriptDependencyContext>) -> ScriptColumnUse {
        ScriptColumnUse {
            script_table_id: 1,
            script_table: "Orders".into(),
            target_column: "total".into(),
            script_column: "Total".into(),
            target_table_id: Some(1),
            link_column_id: None,
            context: context.map(sqlx::types::Json),
        }
    }

    fn reason(candidate: &ScriptColumnUse, column: &str) -> Option<ScriptColumnRemovalReason> {
        script_column_removal_reason(1, "orders", 10, column, candidate)
    }

    fn read() -> ScriptDependencyContext {
        ScriptDependencyContext::ColumnAccess {
            presence_only: false,
            column: "amount".into(),
            name_in_script: "orders".into(),
        }
    }

    #[test]
    fn unrelated_column_allowed() {
        assert_eq!(reason(&candidate(Some(read())), "movement"), None);
    }

    #[test]
    fn calculated_column_refused() {
        assert_eq!(reason(&candidate(None), "total"), Some(ScriptColumnRemovalReason::Calculated));
    }

    #[test]
    fn own_table_read_refused() {
        assert_eq!(reason(&candidate(Some(read())), "amount"), Some(ScriptColumnRemovalReason::Used));
    }

    #[test]
    fn other_table_read_refused() {
        let mut candidate = candidate(Some(read()));
        candidate.script_table_id = 2;
        assert_eq!(reason(&candidate, "amount"), Some(ScriptColumnRemovalReason::Used));
        candidate.target_table_id = Some(2);
        assert_eq!(reason(&candidate, "amount"), None);
    }

    #[test]
    fn link_to_another_table_refused() {
        let mut candidate = candidate(Some(read()));
        candidate.target_table_id = Some(2);
        candidate.link_column_id = Some(10);
        assert_eq!(reason(&candidate, "buyer"), Some(ScriptColumnRemovalReason::Used));
    }

    #[test]
    fn aggregate_column_refused() {
        let candidate = candidate(Some(ScriptDependencyContext::RelatedAggregate {
            operation: AggregateOperation::Sum,
            column: Some("amount".into()),
            via_table: "orders".into(),
            path: vec![],
        }));
        assert_eq!(reason(&candidate, "amount"), Some(ScriptColumnRemovalReason::Used));
        assert_eq!(reason(&candidate, "buyer"), None);
    }

    #[test]
    fn aggregate_path_column_refused_in_both_directions() {
        for (from, to) in [("orders", "items"), ("items", "orders")] {
            let mut candidate = candidate(Some(ScriptDependencyContext::RelatedAggregate {
                operation: AggregateOperation::CountRows,
                column: None,
                via_table: "items".into(),
                path: vec![RelationshipHop {
                    from_table: from.into(),
                    to_table: to.into(),
                    fk_source_table: "orders".into(),
                    fk_column: "item".into(),
                }],
            }));
            candidate.script_table_id = 2;
            candidate.target_table_id = Some(3);
            assert_eq!(reason(&candidate, "item"), Some(ScriptColumnRemovalReason::Used));
            assert_eq!(reason(&candidate, "amount"), None);
            assert_eq!(script_column_removal_reason(4, "items", 11, "item", &candidate), None);
        }
    }
}
