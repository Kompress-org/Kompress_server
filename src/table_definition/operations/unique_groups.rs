use crate::catalog::shared::{
    column_mapping::load_table_column_mappings, object_naming::group_unique_index_name,
    row_data::ColumnNames, schema_qualifier::quote_identifier,
};
use crate::column_types::storage::Storage;
use crate::db::DatabaseContext;
use crate::error::internal;
use crate::table_definition::{
    managed_table::{ManagedTableKind, active_unique_index_sql},
    models::{ColumnDeclaration, validate_unique_member},
};
use common::alias::canonical_alias;
use common::proto::kompress::table_definition::{
    CatalogFeature, ColumnDefinition, SetTableUniqueGroupsRequest, SetTableUniqueGroupsResponse,
    UniqueGroup,
};
use sqlx::{Postgres, Transaction, types::Json};
use std::collections::{BTreeSet, HashSet};
use tonic::{Code, Status};

pub async fn set_table_unique_groups(
    db: &DatabaseContext,
    request: SetTableUniqueGroupsRequest,
) -> Result<SetTableUniqueGroupsResponse, Status> {
    let change = crate::catalog::shared::read_plan_cache::begin_schema_change(db).await;
    let mut tx = db.begin().await.map_err(internal)?;
    let table = super::set_table_indexes::lock_table(
        &mut tx,
        &request.profile_name,
        &request.table_name,
        request.expected_table_revision,
    )
    .await?;
    let id = table.table_definition_id;
    let source = crate::catalog::shared::table_source::load(&mut *tx, id).await?;
    let kind = sqlx::query_scalar::<_, ManagedTableKind>(
        "SELECT table_kind FROM table_definitions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await
    .map_err(internal)?;
    crate::catalog::shared::features::CatalogFeatures::new(
        kind,
        &source.relation,
        source.storage.as_ref(),
    )
    .require(CatalogFeature::Indexes)?;
    let (unique_groups, table_revision) = replace(
        &mut tx,
        id,
        &table.schema_name,
        &table.table_name,
        request.unique_groups,
    )
    .await?;
    change.commit(tx).await.map_err(internal)?;
    Ok(SetTableUniqueGroupsResponse {
        success: true,
        unique_groups,
        table_revision,
    })
}

pub(super) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
) -> Result<Vec<UniqueGroup>, Status> {
    sqlx::query_scalar::<_, Json<Vec<UniqueGroup>>>(
        "SELECT unique_groups FROM table_definitions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map(|groups| groups.0)
    .map_err(internal)
}

fn not_allowed(column: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-unique-not-allowed",
        &[("v0", column.to_owned())],
    )
}

/// A group has two columns or more, and no two groups have the same set.
pub(super) fn validate(
    groups: &[UniqueGroup],
    columns: &[ColumnDeclaration],
) -> Result<(), Status> {
    let mut seen = HashSet::new();
    for group in groups {
        let mut set = BTreeSet::new();
        for name in &group.columns {
            let key = canonical_alias(name);
            let column = columns
                .iter()
                .find(|column| canonical_alias(&column.name) == key)
                .ok_or_else(|| not_allowed(name))?;
            validate_unique_member(column)?;
            set.insert(key);
        }
        if set.len() < 2 || set.len() != group.columns.len() || !seen.insert(set) {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-group-invalid",
            ));
        }
    }
    Ok(())
}

/// Changing a column's type removes the column and adds it again under the
/// same name. A group goes only when one of its columns is really gone.
pub(super) async fn restore(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    schema: &str,
    table: &str,
    mut groups: Vec<UniqueGroup>,
) -> Result<(), Status> {
    let names = sqlx::query_scalar::<_, String>(
        "SELECT display_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
    )
    .bind(id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?
    .iter()
    .map(|name| canonical_alias(name))
    .collect::<HashSet<_>>();
    groups.retain(|group| group.columns.iter().all(|name| names.contains(&canonical_alias(name))));
    replace(tx, id, schema, table, groups).await?;
    Ok(())
}

pub(super) async fn replace(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    schema: &str,
    table: &str,
    mut groups: Vec<UniqueGroup>,
) -> Result<(Vec<UniqueGroup>, i64), Status> {
    type Definition = (Json<Vec<UniqueGroup>>, Json<Vec<ColumnDefinition>>, i64);
    let (Json(old), Json(columns), version) = sqlx::query_as::<_, Definition>(
        "SELECT unique_groups, columns, row_revision FROM table_definitions WHERE id = $1 FOR UPDATE")
        .bind(id).fetch_one(&mut **tx).await.map_err(internal)?;
    let mappings = load_table_column_mappings(&mut **tx, id, &columns)
        .await
        .map_err(internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    // Stored declarations omit linked_value. Exclude editable copies as well as virtual outputs.
    let projections = sqlx::query_scalar::<_, String>(
        "SELECT output.physical_name FROM table_definition_link_projections projection
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         WHERE output.table_definition_id = $1",
    )
    .bind(id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let members = groups
        .iter()
        .flat_map(|group| &group.columns)
        .map(|name| canonical_alias(name))
        .collect::<HashSet<_>>();
    let declarations = columns
        .iter()
        .filter(|column| members.contains(&canonical_alias(&column.name)))
        .map(|column| ColumnDeclaration::from_request(column.clone()))
        .collect::<Result<Vec<_>, _>>()?;
    validate(&groups, &declarations)?;
    let mut indexes = Vec::new();
    for (position, group) in groups.iter_mut().enumerate() {
        let mut physical = Vec::new();
        let mut filled = Vec::new();
        for alias in &mut group.columns {
            let key = names.physical(alias)?;
            *alias = names.alias(key)?.to_owned();
            let column = declarations
                .iter()
                .find(|column| column.name == *alias)
                .filter(|_| !projections.iter().any(|output| output == key))
                // A column the server creates cannot be named by a blueprint.
                .filter(|_| !mappings.iter().any(|mapping| mapping.physical_name == key
                    && mapping.generated_role.is_some()))
                .ok_or_else(|| not_allowed(alias))?;
            // A text column can store an empty text, which is not compared either.
            if Storage::of(&column.field_type) == Some(Storage::Text) {
                filled.push(format!("{} <> ''", quote_identifier(key)));
            }
            physical.push(key);
        }
        let filled = (!filled.is_empty()).then(|| filled.join(" AND "));
        indexes.push(active_unique_index_sql(
            &group_unique_index_name(table, position as u32),
            schema,
            table,
            &physical,
            filled.as_deref(),
        ));
    }
    if old == groups {
        return Ok((groups, version));
    }
    for (i, group) in old.iter().enumerate() {
        if groups.get(i) == Some(group) {
            continue;
        }
        let sql = format!(
            "DROP INDEX {}.{}",
            quote_identifier(schema),
            quote_identifier(&group_unique_index_name(table, i as u32))
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await
            .map_err(internal)?;
    }
    for (i, sql) in indexes.into_iter().enumerate() {
        if old.get(i) == Some(&groups[i]) {
            continue;
        }
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                if error
                    .as_database_error()
                    .is_some_and(|db| db.is_unique_violation())
                {
                    crate::i18n::status_args(
                        Code::FailedPrecondition,
                        "server-group-existing",
                        &[("v0", groups[i].columns.join(", "))],
                    )
                } else {
                    internal(error)
                }
            })?;
    }
    let version = sqlx::query_scalar(
        "UPDATE table_definitions SET unique_groups = $1 WHERE id = $2 RETURNING row_revision",
    )
    .bind(Json(&groups))
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    Ok((groups, version))
}
