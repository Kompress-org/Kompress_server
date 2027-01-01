use crate::db::DatabaseContext;
use crate::table_definition::models::ColumnDeclaration;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_column_alias, validate_profile_scope, validate_table_identifier,
};
use common::alias::canonical_alias;
use common::proto::kompress::table_definition::{
    ColumnPresentation, SetColumnPresentationRequest,
    SetColumnPresentationResponse,
};
use sqlx::{Postgres, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;
use uuid::Uuid;

struct PresentationTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    row_display_columns: Vec<String>,
}

struct StoredColumn {
    id: i64,
    display_name: String,
    child_reference: bool,
    scoped: bool,
}

pub async fn set_column_presentation(
    db_pool: &DatabaseContext,
    request: SetColumnPresentationRequest,
) -> Result<SetColumnPresentationResponse, Status> {
    set_column_presentation_for_actor(db_pool, request, None).await
}

pub(crate) async fn set_column_presentation_for_actor(
    db_pool: &DatabaseContext,
    request: SetColumnPresentationRequest,
    actor_id: Option<Uuid>,
) -> Result<SetColumnPresentationResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name = validate_table_identifier(
        &request.table_name,
        TableIdentifierKind::Reference {
            label: "Table name",
        },
    )?;
    if request.expected_table_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let response = execute_set_column_presentation(
        &mut tx,
        &profile_name,
        &table_name,
        request.expected_table_revision,
        request.columns,
        actor_id,
    )
    .await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;
    Ok(response)
}

pub(crate) async fn execute_set_column_presentation(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    expected_table_revision: i64,
    requested: Vec<ColumnPresentation>,
    actor_id: Option<Uuid>,
) -> Result<SetColumnPresentationResponse, Status> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        profile_name,
        table_name,
    )
    .await?;
    let table_name = resolved.table_name.as_str();
    crate::catalog::shared::features::require(
        &mut **tx,
        resolved.table_definition_id,
        common::proto::kompress::table_definition::CatalogFeature::ColumnPresentation,
    )
    .await?;

    let table = sqlx::query_as!(
        PresentationTable,
        r#"SELECT id, row_revision, columns, indexes, row_display_columns
           FROM table_definitions
           WHERE id = $1 AND deleted = FALSE
           FOR UPDATE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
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

    let restrictions = crate::capabilities::registry()
        .column_restrictions(&mut **tx, table.id)
        .await?;

    // The caller arranges the columns of its own view: every unscoped column
    // and the child reference columns scoped to its profile.
    let caller_schema_id =
        crate::table_definition::child_references::profile_schema_id(&mut **tx, profile_name)
            .await?;
    let rows = sqlx::query_as!(
        StoredColumn,
        r#"SELECT column_definition.id, column_definition.display_name,
                  column_definition.child_link_column_id IS NOT NULL AS "child_reference!",
                  column_definition.scope_schema_id IS NOT NULL AS "scoped!"
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1
             AND (column_definition.scope_schema_id IS NULL OR column_definition.scope_schema_id = $2)
           ORDER BY column_definition.ordinal"#,
        table.id,
        caller_schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?;

    if requested.len() != rows.len() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-fc573b193dca",
        ));
    }

    let stored_by_id = rows
        .iter()
        .map(|column| (column.id, column))
        .collect::<HashMap<_, _>>();
    let mut seen_ids = HashSet::new();
    let mut seen_aliases = HashSet::new();
    let mut normalized = Vec::with_capacity(requested.len());
    for column in requested {
        let stored = stored_by_id.get(&column.column_id).ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d6a164bfcda3",
                &[
                    ("v0", format!("{}", column.column_id)),
                    ("v1", format!("{}", table_name)),
                ],
            )
        })?;
        if !seen_ids.insert(column.column_id) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-421fa3df26fe",
                &[("v0", format!("{}", column.column_id))],
            ));
        }
        let alias = validate_column_alias(&column.alias)?;
        if !seen_aliases.insert(canonical_alias(&alias)) {
            return Err(crate::i18n::status_args(
                tonic::Code::AlreadyExists,
                "server-template-289dd398a1ab",
                &[("v0", format!("{}", alias))],
            ));
        }
        if stored.display_name != alias {
            if let Some(message) = restrictions
                .get(&stored.id)
                .and_then(|policy| policy.rename_error)
            {
                return Err(crate::i18n::status(tonic::Code::FailedPrecondition, message));
            }
        }
        normalized.push(ColumnPresentation {
            column_id: column.column_id,
            alias,
        });
    }

    // An unscoped name is seen from every profile, so it must not take the name
    // of a child reference column another profile sees.
    let other_scope_names = sqlx::query_scalar!(
        r#"SELECT canonical_display_name FROM table_definition_columns
           WHERE table_definition_id = $1 AND scope_schema_id IS NOT NULL AND scope_schema_id <> $2"#,
        table.id,
        caller_schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?
    .into_iter()
    .collect::<HashSet<_>>();
    if let Some(column) = normalized.iter().find(|column| {
        !stored_by_id[&column.column_id].scoped
            && other_scope_names.contains(&canonical_alias(&column.alias))
    }) {
        return Err(crate::i18n::status_args(
            tonic::Code::AlreadyExists,
            "server-template-289dd398a1ab",
            &[("v0", format!("{}", column.alias))],
        ));
    }

    let aliases_by_old_name = normalized
        .iter()
        .filter(|column| !stored_by_id[&column.column_id].child_reference)
        .map(|column| {
            let old_name = &stored_by_id[&column.column_id].display_name;
            (old_name.clone(), column.alias.clone())
        })
        .collect::<HashMap<_, _>>();
    let mut definitions = serde_json::from_value::<Vec<ColumnDeclaration>>(table.columns)
        .map_err(|error| crate::error::internal(format!("Failed to parse table columns: {error}")))?
        .into_iter()
        .map(|column| (column.name.clone(), column))
        .collect::<HashMap<_, _>>();
    let mut ordered_definitions = Vec::with_capacity(normalized.len());
    for column in &normalized {
        if stored_by_id[&column.column_id].child_reference {
            continue;
        }
        let old_name = &stored_by_id[&column.column_id].display_name;
        let mut definition = definitions.remove(old_name).ok_or_else(|| {
            crate::error::internal(format!("Column metadata for '{old_name}' is missing"))
        })?;
        definition.name = column.alias.clone();
        ordered_definitions.push(definition);
    }
    if !definitions.is_empty() {
        return Err(crate::error::internal(
            "Table definition and column mappings contain different columns",
        ));
    }

    crate::catalog::shared::aliasing::stage_column_presentation(tx, table.id).await?;
    sqlx::query!(
        r#"UPDATE table_definition_columns
           SET display_name = CHR(1) || 'KOMPRESS_PRESENTATION_' || id::text,
               canonical_display_name = CHR(1) || 'KOMPRESS_PRESENTATION_' || id::text
           WHERE table_definition_id = $1 AND child_link_column_id IS NOT NULL
             AND (scope_schema_id IS NULL OR scope_schema_id = $2)"#,
        table.id,
        caller_schema_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to stage column presentation: {error}"))
    })?;

    // Unscoped and scoped columns count their positions separately.
    let mut unscoped_position = 0usize;
    let mut scoped_position = 0usize;
    for column in &normalized {
        let position = if stored_by_id[&column.column_id].scoped {
            &mut scoped_position
        } else {
            &mut unscoped_position
        };
        *position += 1;
        let ordinal = i32::try_from(*position).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-202d1fa010be")
        })?;
        sqlx::query!(
            "UPDATE table_definition_columns SET display_name = $1, canonical_display_name = $2, ordinal = $3 WHERE id = $4",
            &column.alias,
            canonical_alias(&column.alias),
            ordinal,
            column.column_id,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to update column presentation: {error}"))
        })?;
    }
    crate::table_definition::child_references::place_staged_after_columns(tx, table.id).await?;

    let recipe = crate::table_definition::recipe::load(tx, table.id).await?;
    let mut renames = normalized
        .iter()
        .filter(|column| !stored_by_id[&column.column_id].child_reference)
        .filter_map(|column| {
            let old = &stored_by_id[&column.column_id].display_name;
            (old != &column.alias).then(|| (column.column_id, old.clone(), column.alias.clone()))
        })
        .collect::<Vec<_>>();
    crate::tables_data::operations::record_versions::hook::rename_columns(tx, table.id, &renames).await?;
    renames.sort_by_key(|(_, old, _)| {
        !recipe.as_ref().is_some_and(|recipe| {
            recipe.columns.iter().any(|column| canonical_alias(&column.name) == canonical_alias(old))
        })
    });
    // Stage recipe names too, so swaps cannot rename a declaration or reference twice.
    let namespace = Uuid::new_v4();
    let modules = crate::capabilities::for_profile_on(&mut **tx, &resolved.schema_name).await?;
    for (id, old, _) in &renames {
        let temporary = format!("Recipe {namespace} {id}");
        crate::table_definition::recipe::record_renamed(
            tx, table.id, *id, old, &temporary, &modules,
        )
        .await?;
    }
    for (id, _, new) in &renames {
        let temporary = format!("Recipe {namespace} {id}");
        crate::table_definition::recipe::record_renamed(
            tx, table.id, *id, &temporary, new, &modules,
        )
        .await?;
    }
    crate::table_definition::recipe::record_reordered(tx, table.id).await?;

    crate::column_types::row_currency::validate_source_field_aliases(&mut **tx, table.id).await?;

    let rename_list = |names: Vec<String>| {
        names
            .into_iter()
            .map(|name| aliases_by_old_name.get(&name).cloned().unwrap_or(name))
            .collect::<Vec<_>>()
    };
    let indexes = serde_json::from_value::<Vec<String>>(table.indexes)
        .map(rename_list)
        .and_then(serde_json::to_value)
        .map_err(|error| crate::error::internal(format!("Failed to update indexes: {error}")))?;
    let columns = serde_json::to_value(&ordered_definitions).map_err(|error| {
        crate::error::internal(format!("Failed to serialize table columns: {error}"))
    })?;
    let mut groups = super::unique_groups::load(tx, table.id).await?;
    for group in &mut groups {
        group.columns = rename_list(std::mem::take(&mut group.columns));
    }
    let row_display_columns = rename_list(table.row_display_columns);
    let table_revision = sqlx::query_scalar!(
        r#"UPDATE table_definitions
           SET columns = $1, indexes = $2, row_display_columns = $3, unique_groups = $5
           WHERE id = $4
           RETURNING row_revision"#,
        sqlx::types::Json(columns) as _,
        sqlx::types::Json(indexes) as _,
        row_display_columns.as_slice(),
        table.id,
        sqlx::types::Json(groups) as _,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to update table presentation: {error}"))
    })?;

    let changes = normalized.iter().map(|column| {
        let old_name = &stored_by_id[&column.column_id].display_name;
        crate::catalog::shared::alias_history::AliasChange {
            kind: crate::catalog::shared::alias_history::AliasKind::Column,
            column_id: column.column_id,
            column_name: column.alias.clone(),
            option_value: None,
            old_alias: Some(old_name.clone()),
            new_alias: Some(column.alias.clone()),
        }
    });
    crate::catalog::shared::alias_history::record_alias_changes(
        tx,
        crate::catalog::shared::alias_history::AliasChangeContext {
            profile_name: &resolved.schema_name,
            table_definition_id: table.id,
            table_name,
            actor_id,
        },
        changes,
    )
    .await?;

    Ok(SetColumnPresentationResponse {
        success: true,
        message: crate::i18n::text_args(
            "server-final-2de5e1ddcdac",
            &[
                ("v0", format!("{}", profile_name)),
                ("v1", format!("{}", table_name)),
            ],
        ),
        columns: normalized,
        table_revision,
    })
}
