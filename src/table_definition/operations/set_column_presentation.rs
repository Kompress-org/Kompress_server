use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_column_alias, validate_profile_scope,
    validate_table_identifier,
};
use common::alias::canonical_alias;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, ColumnPresentation, SetColumnPresentationRequest,
    SetColumnPresentationResponse,
};
use sqlx::{FromRow, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;
use uuid::Uuid;

#[derive(FromRow)]
struct PresentationTable {
    id: i64,
    row_revision: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    row_display_columns: Vec<String>,
}

#[derive(FromRow)]
struct StoredColumn {
    id: i64,
    display_name: String,
    transfer_generated: bool,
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
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.expected_row_version < 1 {
        return Err(Status::invalid_argument(
            "Expected table-definition row version must be positive",
        ));
    }

    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let response = execute_set_column_presentation(
        &mut tx,
        &profile_name,
        &table_name,
        request.expected_row_version,
        request.columns,
        actor_id,
    )
    .await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;
    Ok(response)
}

async fn execute_set_column_presentation(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    expected_row_version: i64,
    requested: Vec<ColumnPresentation>,
    actor_id: Option<Uuid>,
) -> Result<SetColumnPresentationResponse, Status> {
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        &mut **tx,
        profile_name,
        table_name,
    )
    .await?;
    let table_name = resolved.table_name.as_str();

    let table = sqlx::query_as::<_, PresentationTable>(
        r#"SELECT id, row_revision, columns, indexes, row_display_columns
           FROM table_definitions
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;
    if table.row_revision != expected_row_version {
        return Err(Status::failed_precondition(format!(
            "Table definition changed after it was loaded (loaded version {}, current version {}). Your changes were not applied.",
            expected_row_version, table.row_revision
        )));
    }

    let rows = sqlx::query(
        r#"SELECT column_definition.id, column_definition.display_name,
                  EXISTS (
                    SELECT 1
                    FROM table_accounting_transfer_definitions transfer
                    WHERE transfer.table_definition_id = column_definition.table_definition_id
                      AND column_definition.physical_name IN (
                        transfer.source_period_physical_column,
                        transfer.source_account_physical_column,
                        transfer.source_book_balance_physical_column,
                        transfer.source_book_currency_physical_column,
                        transfer.source_denomination_quantity_physical_column,
                        transfer.source_denomination_currency_physical_column,
                        transfer.target_period_physical_column,
                        transfer.target_account_physical_column,
                        transfer.target_book_balance_physical_column,
                        transfer.target_book_currency_physical_column,
                        transfer.target_denomination_quantity_physical_column,
                        transfer.target_denomination_currency_physical_column
                      )
                  ) AS transfer_generated
           FROM table_definition_columns column_definition
           WHERE column_definition.table_definition_id = $1
           ORDER BY column_definition.ordinal"#,
    )
    .bind(table.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?
    .into_iter()
    .map(|row| {
        Ok(StoredColumn {
            id: row.try_get("id")?,
            display_name: row.try_get("display_name")?,
            transfer_generated: row.try_get("transfer_generated")?,
        })
    })
    .collect::<Result<Vec<_>, sqlx::Error>>()
    .map_err(|error| crate::error::internal(format!("Invalid column metadata: {error}")))?;

    if requested.len() != rows.len() {
        return Err(Status::invalid_argument(
            "Column presentation must contain every table column exactly once",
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
            Status::invalid_argument(format!(
                "Column id {} does not belong to table '{}'",
                column.column_id, table_name
            ))
        })?;
        if !seen_ids.insert(column.column_id) {
            return Err(Status::invalid_argument(format!(
                "Column id {} appears more than once",
                column.column_id
            )));
        }
        let alias = validate_column_alias(&column.alias)?;
        if !seen_aliases.insert(canonical_alias(&alias)) {
            return Err(Status::already_exists(format!(
                "Column alias '{}' appears more than once",
                alias
            )));
        }
        if stored.transfer_generated && stored.display_name != alias {
            return Err(Status::failed_precondition(
                "Generated accounting transfer columns cannot be renamed",
            ));
        }
        if table_name == crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME
            && matches!(
                stored.display_name.as_str(),
                "rate_date"
                    | "accounting_currency"
                    | "accounting_units"
                    | "foreign_currency"
                    | "foreign_units"
                    | "note"
            )
            && stored.display_name != alias
        {
            return Err(Status::failed_precondition(
                "Core custom_exchange_rates columns cannot be renamed",
            ));
        }
        normalized.push(ColumnPresentation {
            column_id: column.column_id,
            alias,
        });
    }

    let aliases_by_old_name = normalized
        .iter()
        .map(|column| {
            let old_name = &stored_by_id[&column.column_id].display_name;
            (old_name.clone(), column.alias.clone())
        })
        .collect::<HashMap<_, _>>();
    let mut definitions = serde_json::from_value::<Vec<ColumnDefinition>>(table.columns)
        .map_err(|error| crate::error::internal(format!("Failed to parse table columns: {error}")))?
        .into_iter()
        .map(|column| (column.name.clone(), column))
        .collect::<HashMap<_, _>>();
    let mut ordered_definitions = Vec::with_capacity(normalized.len());
    for column in &normalized {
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

    // Move both unique values out of the public namespaces before assigning
    // the requested aliases and positions, so swaps are safe.
    sqlx::query(
        r#"UPDATE table_definition_columns
           SET display_name = CHR(1) || 'KOMP_AC_PRESENTATION_' || id::text,
               canonical_display_name = CHR(1) || 'KOMP_AC_PRESENTATION_' || id::text,
               ordinal = -ordinal
           WHERE table_definition_id = $1"#,
    )
    .bind(table.id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to stage column presentation: {error}"))
    })?;

    for (index, column) in normalized.iter().enumerate() {
        let ordinal = i32::try_from(index + 1)
            .map_err(|_| Status::invalid_argument("Too many columns to order"))?;
        sqlx::query(
            "UPDATE table_definition_columns SET display_name = $1, canonical_display_name = $2, ordinal = $3 WHERE id = $4",
        )
        .bind(&column.alias)
        .bind(canonical_alias(&column.alias))
        .bind(ordinal)
        .bind(column.column_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to update column presentation: {error}"))
        })?;
    }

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
    let row_display_columns = rename_list(table.row_display_columns);
    let row_version = sqlx::query_scalar::<_, i64>(
        r#"UPDATE table_definitions
           SET columns = $1, indexes = $2, row_display_columns = $3
           WHERE id = $4
           RETURNING row_revision"#,
    )
    .bind(columns)
    .bind(indexes)
    .bind(row_display_columns)
    .bind(table.id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to update table presentation: {error}"))
    })?;

    let changes = normalized.iter().map(|column| {
        let old_name = &stored_by_id[&column.column_id].display_name;
        crate::catalog::alias_history::AliasChange {
            kind: crate::catalog::alias_history::AliasKind::Column,
            column_id: column.column_id,
            column_name: column.alias.clone(),
            option_value: None,
            old_alias: Some(old_name.clone()),
            new_alias: Some(column.alias.clone()),
        }
    });
    crate::catalog::alias_history::record_alias_changes(
        tx,
        crate::catalog::alias_history::AliasChangeContext {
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
        message: format!("Updated column presentation for {profile_name}.{table_name}"),
        columns: normalized,
        row_version,
    })
}
