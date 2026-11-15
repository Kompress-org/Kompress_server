use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::column_types::storage::Storage;
use crate::db::DatabaseContext;
use common::alias::{canonical_alias, canonical_table_name};
use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, LinkedValueDefinition, LinkedValueKind, MoneyRounding,
    PostTableDefinitionRequest, TableDefinitionResponse,
};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use common::field_type::FieldType;
use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest, field_type_sql};

use super::add_table_columns::{execute_add_columns, prepare_typed_add_columns};
use super::post_table_definition::{execute_table_definition, prepare_table_definition};

#[derive(Clone)]
struct ResolvedProjection {
    definition: ProjectionDefinition,
    source_table_id: i64,
    source_column_id: i64,
    source_physical_name: String,
    column: ColumnDeclaration,
}

#[derive(Clone, Debug)]
struct ProjectionDefinition {
    name: String,
    link_column: String,
    source_column: String,
    required: bool,
    kind: LinkedValueKind,
}

pub(crate) fn has_linked_value(column: &ColumnDefinition) -> bool {
    column.linked_value.is_some()
}

fn order_projections(mut pending: Vec<ColumnDefinition>) -> Result<Vec<ColumnDefinition>, Status> {
    let mut ordered = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let ready = pending
            .iter()
            .position(|column| {
                let Some(linked) = &column.linked_value else {
                    return true;
                };
                !pending.iter().any(|candidate| {
                    canonical_alias(&candidate.name) == canonical_alias(&linked.link_column)
                })
            })
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-8225b81597b2")
            })?;
        ordered.push(pending.remove(ready));
    }
    Ok(ordered)
}

fn projection_from_column(mut column: ColumnDefinition) -> Result<ProjectionDefinition, Status> {
    let LinkedValueDefinition {
        link_column,
        source_column,
        kind,
    } = column.linked_value.take().ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-28bebcabf429",
            &[("v0", format!("{}", column.name))],
        )
    })?;
    let kind = LinkedValueKind::try_from(kind)
        .map_err(|_| Status::invalid_argument("Invalid linked value kind"))?;
    if !column.field_type.trim().is_empty()
        || column.rounding != MoneyRounding::None as i32
        || column.quantity_ledger
        || !column.currency.trim().is_empty()
        || column.boolean_ledger != 0
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-368b98705f38",
            &[("v0", format!("{}", column.name))],
        ));
    }
    if column.unique {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-unique-not-allowed",
            &[("v0", column.name.clone())],
        ));
    }
    if link_column.is_empty() || source_column.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-28bebcabf429",
            &[("v0", format!("{}", column.name))],
        ));
    }
    Ok(ProjectionDefinition {
        name: column.name,
        link_column,
        source_column,
        required: column.required,
        kind,
    })
}

pub(crate) async fn post_table_definition(
    db_pool: &DatabaseContext,
    mut definition: PostTableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    let projection_columns = definition
        .columns
        .extract_if(.., |column| has_linked_value(column))
        .collect::<Vec<_>>();
    let mut definition = TableDefinitionRequest::try_from(definition)?;
    crate::capabilities::registry().validate_public_definition(&definition)?;
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;

    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    let mut resolved = Vec::with_capacity(projection_columns.len());
    for column in order_projections(projection_columns)? {
        let projection = projection_from_column(column)?;
        if projection.kind == LinkedValueKind::Lookup && definition.indexes.iter().any(|name| canonical_alias(name) == canonical_alias(&projection.name)) {
            return Err(Status::invalid_argument("A linked value lookup cannot have a physical index"));
        }
        if definition
            .columns
            .iter()
            .any(|column| column.name == projection.name)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::AlreadyExists,
                "server-template-2c11f872b97f",
                &[("v0", format!("{}", projection.name))],
            ));
        }
        let item = resolve_for_new_table(&mut tx, &definition, projection).await?;
        definition.columns.push(item.column.clone());
        resolved.push(item);
    }

    let profile_name = if definition.global {
        crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME.to_string()
    } else {
        definition.profile_name.clone()
    };
    let table_name = definition.table_name.clone();
    let modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
        &mut tx,
        &profile_name,
    )
    .await?;
    let prepared = prepare_table_definition(definition, &modules)?;
    let response = execute_table_definition(&mut tx, prepared).await?;
    let source_table = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *tx,
        &profile_name,
        &table_name,
    )
    .await?;
    for projection in &resolved {
        register_projection(&mut tx, source_table.table_definition_id, projection).await?;
    }
    super::link_lookup::finish(&mut tx, source_table.table_definition_id).await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;
    Ok(response)
}

pub(crate) async fn add_table_columns(
    db_pool: &DatabaseContext,
    request: AddTableColumnsRequest,
) -> Result<TableDefinitionResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let response = execute_add_table_columns_with_projections(&mut tx, request).await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;
    Ok(response)
}

pub(crate) async fn execute_add_table_columns_with_projections(
    tx: &mut Transaction<'_, Postgres>,
    mut request: AddTableColumnsRequest,
) -> Result<TableDefinitionResponse, Status> {
    let projection_columns = request
        .columns
        .extract_if(.., |column| has_linked_value(column))
        .collect::<Vec<_>>();
    let mut request = TableDefinitionRequest {
        columns: request.columns.into_iter().map(ColumnDeclaration::from_request)
            .collect::<Result<_, _>>()?,
        profile_name: request.profile_name,
        table_name: request.table_name,
        indexes: request.indexes,
        generated_aliases: request.generated_aliases,
        ..Default::default()
    };
    let source = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    let mut resolved = Vec::with_capacity(projection_columns.len());
    for column in order_projections(projection_columns)? {
        let projection = projection_from_column(column)?;
        if projection.kind == LinkedValueKind::Lookup && request.indexes.iter().any(|name| canonical_alias(name) == canonical_alias(&projection.name)) {
            return Err(Status::invalid_argument("A linked value lookup cannot have a physical index"));
        }
        let item =
            if request.columns.iter().any(|column| {
                canonical_alias(&column.name) == canonical_alias(&projection.link_column)
            }) {
                let definition = TableDefinitionRequest {
                    profile_name: request.profile_name.clone(),
                    columns: request.columns.clone(),
                    global: source.is_global,
                    ..Default::default()
                };
                resolve_for_new_table(tx, &definition, projection).await?
            } else {
                resolve_for_existing_table(tx, source.table_definition_id, projection).await?
            };
        request.columns.push(item.column.clone());
        resolved.push(item);
    }
    let prepared = prepare_typed_add_columns(request)?;
    let response = execute_add_columns(tx, prepared).await?;
    let mut members = Vec::new();
    for projection in &resolved {
        members.extend(register_projection(tx, source.table_definition_id, projection).await?);
    }
    super::link_lookup::finish(tx, source.table_definition_id).await?;
    for member in &members {
        if member.definition.kind == LinkedValueKind::Copied {
            backfill_projection(
                tx, &source.schema_name, &source.table_name, source.table_definition_id, member,
            ).await?;
        }
    }
    Ok(response)
}

async fn resolve_for_new_table(
    tx: &mut Transaction<'_, Postgres>,
    request: &TableDefinitionRequest,
    projection: ProjectionDefinition,
) -> Result<ResolvedProjection, Status> {
    let mut projection = projection;
    validate_projection_names(&projection)?;
    let link = request
        .columns
        .iter()
        .find(|column| canonical_alias(&column.name) == canonical_alias(&projection.link_column))
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d1d827ef261e",
                &[
                    ("v0", format!("{}", projection.name)),
                    ("v1", format!("{}", projection.link_column)),
                ],
            )
        })?;
    projection.link_column = link.name.clone();
    let target = link.field_type.link_target().ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-182d7b9f95ef",
            &[
                ("v0", format!("{}", projection.name)),
                ("v1", format!("{}", projection.link_column)),
            ],
        )
    })?;
    let profile_name = if request.global {
        crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME
    } else {
        request.profile_name.as_str()
    };
    resolve_target_column(tx, profile_name, request.global, projection, &target).await
}

async fn resolve_for_existing_table(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    projection: ProjectionDefinition,
) -> Result<ResolvedProjection, Status> {
    let mut projection = projection;
    validate_projection_names(&projection)?;
    projection.link_column =
        resolve_stored_display_name(tx, source_table_id, &projection.link_column)
            .await?
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-d1d827ef261e",
                    &[
                        ("v0", format!("{}", projection.name)),
                        ("v1", format!("{}", projection.link_column)),
                    ],
                )
            })?;
    let row = sqlx::query(
        r#"SELECT target.id AS target_id, target.table_name, target_schema.name AS schema_name
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1 AND link_column.display_name = $2"#,
    )
    .bind(source_table_id)
    .bind(&projection.link_column)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve projection link: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d1d827ef261e",
            &[
                ("v0", format!("{}", projection.name)),
                ("v1", format!("{}", projection.link_column)),
            ],
        )
    })?;
    resolve_source_column(
        tx,
        projection,
        row.try_get("target_id").map_err(row_error)?,
        row.try_get("table_name").map_err(row_error)?,
        row.try_get("schema_name").map_err(row_error)?,
    )
    .await
}

async fn resolve_target_column(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_is_global: bool,
    projection: ProjectionDefinition,
    target_table: &str,
) -> Result<ResolvedProjection, Status> {
    let profile_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?;
    let row = sqlx::query(
        r#"SELECT target.id, target.table_name, target_schema.name AS schema_name
           FROM table_definitions target
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE target.canonical_table_name = $2 AND target.deleted = FALSE
             AND (target.schema_id = $1 OR (target.is_global = TRUE AND $3 = FALSE))
           ORDER BY target.is_global ASC LIMIT 1"#,
    )
    .bind(profile_id)
    .bind(canonical_table_name(target_table))
    .bind(source_is_global)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Projection target lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-fae56fa54aed",
            &[("v0", format!("{}", target_table))],
        )
    })?;
    resolve_source_column(
        tx,
        projection,
        row.try_get("id").map_err(row_error)?,
        row.try_get("table_name").map_err(row_error)?,
        row.try_get("schema_name").map_err(row_error)?,
    )
    .await
}

async fn resolve_source_column(
    tx: &mut Transaction<'_, Postgres>,
    mut projection: ProjectionDefinition,
    target_table_id: i64,
    source_table: String,
    _source_schema: String,
) -> Result<ResolvedProjection, Status> {
    projection.source_column =
        resolve_stored_display_name(tx, target_table_id, &projection.source_column)
            .await?
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::NotFound,
                    "server-template-0c1e8dabf68c",
                    &[
                        ("v0", format!("{}", source_table)),
                        ("v1", format!("{}", projection.source_column)),
                    ],
                )
            })?;
    let row = sqlx::query(
        r#"SELECT source.id, source.physical_name, source.field_type,
                  source.rounding, source.currency, source.currency_column, source.currency_fill,
                  source.currency_source_link, source.currency_source_column,
                  EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = source.id AND p.kind = 1) AS lookup
           FROM table_definition_columns source
           WHERE source.table_definition_id = $1 AND source.display_name = $2"#,
    )
    .bind(target_table_id)
    .bind(&projection.source_column)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Projection source lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-0c1e8dabf68c",
            &[
                ("v0", format!("{}", source_table)),
                ("v1", format!("{}", projection.source_column)),
            ],
        )
    })?;
    if row.try_get::<bool, _>("lookup").map_err(row_error)? {
        return Err(Status::invalid_argument("A linked value source must be a stored field"));
    }
    let field_type = crate::table_definition::models::read_field_type(&row, "field_type")
        .map_err(row_error)?;
    if !is_projection_source_type(&field_type) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-2d01517a1caa",
            &[
                ("v0", format!("{}", source_table)),
                ("v1", format!("{}", projection.source_column)),
            ],
        ));
    }
    field_type_sql(&field_type)
        .ok_or_else(|| crate::error::internal("Projection source has no storage type"))?;
    let rounding =
        crate::column_types::money::read_rounding(&row, "rounding").map_err(row_error)?;
    let currency: Option<String> = row.try_get("currency").map_err(row_error)?;
    // A snapshot of the amount alone would lose which currency it is in.
    if crate::column_types::row_currency::RowCurrency::read(&row)
        .map_err(row_error)?
        .is_row_money()
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-row-currency-projection",
            &[("v0", projection.source_column.clone())],
        ));
    }
    Ok(ResolvedProjection {
        definition: projection.clone(),
        source_table_id: target_table_id,
        source_column_id: row.try_get("id").map_err(row_error)?,
        source_physical_name: row.try_get("physical_name").map_err(row_error)?,
        column: ColumnDeclaration {
            name: projection.name.clone(),
            field_type,
            // FROM is a value snapshot, not a currency conversion. MONEY
            // keeps the source column's denomination even when the owner
            // profile keeps its accounting books in another currency.
            rounding: rounding.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: currency.unwrap_or_default(),
            required: projection.required,
            unique: false,
            linked_value: Some(LinkedValueDefinition {
                link_column: projection.link_column,
                source_column: projection.source_column,
                kind: projection.kind.into(),
            }),
            row_currency: None,
            conversion: None,
            ledger_postings: Vec::new(),
        },
    })
}

fn validate_projection_names(projection: &ProjectionDefinition) -> Result<(), Status> {
    super::post_table_definition::validate_column_alias(&projection.name)?;
    super::post_table_definition::validate_column_alias(&projection.link_column)?;
    super::post_table_definition::validate_column_alias(&projection.source_column)?;
    Ok(())
}

async fn resolve_stored_display_name(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    supplied: &str,
) -> Result<Option<String>, Status> {
    let names = sqlx::query_scalar::<_, String>(
        "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1",
    )
    .bind(table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column alias lookup failed: {error}")))?;
    let canonical = canonical_alias(supplied);
    Ok(names
        .into_iter()
        .find(|display_name| canonical_alias(display_name) == canonical))
}

fn is_projection_source_type(field_type: &FieldType) -> bool {
    crate::column_types::registry::column_type_catalog()
        .iter()
        .find(|spec| spec.describes(field_type))
        .is_some_and(|spec| {
            spec.projection_atomic
                || spec.takes_table()
                || matches!(spec.kind, FieldType::Phone | FieldType::Iban)
                || spec.kind.is_generated_phone()
                || spec.kind.is_generated_iban()
        })
}

async fn register_projection(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    projection: &ResolvedProjection,
) -> Result<Vec<ResolvedProjection>, Status> {
    let mut members = vec![projection.clone()];
    let companions = sqlx::query(
        r#"SELECT output.display_name, source.id, source.display_name AS source_display,
                  source.physical_name, source.field_type
           FROM table_definition_columns parent
           JOIN table_definition_columns output
             ON output.table_definition_id = parent.table_definition_id
            AND output.generated_from_physical_column = parent.physical_name
           JOIN table_definition_columns source
             ON source.table_definition_id = $3
            AND source.generated_from_physical_column = $4
            AND source.generated_role = output.generated_role
           WHERE parent.table_definition_id = $1 AND parent.display_name = $2"#,
    )
    .bind(source_table_id)
    .bind(&projection.definition.name)
    .bind(projection.source_table_id)
    .bind(&projection.source_physical_name)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve projection companions: {error}"))
    })?;
    for companion in companions {
        let mut member = projection.clone();
        member.definition.name = companion.try_get("display_name").map_err(row_error)?;
        member.definition.source_column = companion.try_get("source_display").map_err(row_error)?;
        member.definition.required = false;
        member.source_column_id = companion.try_get("id").map_err(row_error)?;
        member.source_physical_name = companion.try_get("physical_name").map_err(row_error)?;
        member.column.name = member.definition.name.clone();
        member.column.field_type = crate::table_definition::models::read_field_type(&companion, "field_type").map_err(row_error)?;
        member.column.required = false;
        members.push(member);
    }
    for member in &members {
        register_single_projection(tx, source_table_id, member).await?;
    }
    Ok(members)
}

async fn register_single_projection(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    projection: &ResolvedProjection,
) -> Result<(), Status> {
    let result = sqlx::query(
        r#"INSERT INTO table_definition_link_projections
               (output_column_id, link_column_id, source_column_id, kind)
           SELECT output.id, link.column_id, $4, $6
           FROM table_definition_columns output
           JOIN table_definition_columns link_column
             ON link_column.table_definition_id = output.table_definition_id
           JOIN table_definition_links link ON link.column_id = link_column.id
           WHERE output.table_definition_id = $1 AND output.display_name = $2
             AND link_column.display_name = $3 AND link.linked_table_id = $5"#,
    )
    .bind(source_table_id)
    .bind(&projection.definition.name)
    .bind(&projection.definition.link_column)
    .bind(projection.source_column_id)
    .bind(projection.source_table_id)
    .bind(i32::from(projection.definition.kind))
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to register link projection: {error}"))
    })?;
    if result.rows_affected() != 1 {
        return Err(crate::error::internal(
            "Projection metadata did not match its output and link columns",
        ));
    }
    Ok(())
}

async fn backfill_projection(
    tx: &mut Transaction<'_, Postgres>,
    source_schema: &str,
    source_table: &str,
    source_table_id: i64,
    projection: &ResolvedProjection,
) -> Result<(), Status> {
    let metadata = sqlx::query(
        r#"SELECT output.physical_name AS output_physical,
                  link_column.physical_name AS link_physical,
                  link.version_column_name,
                  output_link.version_column_name AS output_link_version,
                  source_link.version_column_name AS source_link_version
           FROM table_definition_link_projections p
           JOIN table_definition_columns output ON output.id = p.output_column_id
           JOIN table_definition_links link ON link.column_id = p.link_column_id
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           LEFT JOIN table_definition_links output_link ON output_link.column_id = p.output_column_id
           LEFT JOIN table_definition_links source_link ON source_link.column_id = p.source_column_id
           WHERE output.table_definition_id = $1 AND output.display_name = $2"#,
    )
    .bind(source_table_id)
    .bind(&projection.definition.name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load projection metadata: {error}")))?;
    let output: String = metadata.try_get("output_physical").map_err(row_error)?;
    let link: String = metadata.try_get("link_physical").map_err(row_error)?;
    let version: String = metadata.try_get("version_column_name").map_err(row_error)?;
    let source_physical = qualified(source_schema, source_table);
    let source_qualified = crate::catalog::shared::table_source::load(&mut **tx, source_table_id).await?.read_sql();
    let target_source =
        crate::catalog::shared::table_source::load(&mut **tx, projection.source_table_id).await?;
    let target_qualified = target_source.read_sql();
    let target_physical = target_source.physical_relation();
    let unresolved_sql = format!(
        "SELECT COUNT(*) FROM {source_qualified} owner \
         WHERE owner.{link} IS NOT NULL AND NOT EXISTS (\
           SELECT 1 FROM {target_qualified} current_row \
           LEFT JOIN table_row_archives archive_row \
             ON archive_row.table_definition_id = {target_table_id} \
            AND archive_row.source_row_id = current_row.id \
            AND archive_row.version_number = owner.{version} \
           WHERE current_row.id = owner.{link} \
             AND (owner.{version} = current_row.version OR archive_row.id IS NOT NULL)\
         )",
        link = quote(&link),
        version = quote(&version),
        target_table_id = projection.source_table_id,
    );
    let unresolved = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(unresolved_sql))
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to validate projection backfill: {error}"))
        })?;
    if unresolved != 0 {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6d2eb50fead3",
            &[
                ("v0", format!("{}", projection.definition.name)),
                ("v1", format!("{}", unresolved)),
            ],
        ));
    }
    let output_link_version: Option<String> =
        metadata.try_get("output_link_version").map_err(row_error)?;
    let source_link_version: Option<String> =
        metadata.try_get("source_link_version").map_err(row_error)?;
    let source_column = quote(&projection.source_physical_name);
    let archived_column = if target_source.storage.as_ref().is_some_and(|storage| {
        storage.columns.iter().any(|column| {
            column.physical_name == projection.source_physical_name
                && column.column_type.text_representation()
        })
    }) {
        format!("archived_row.{source_column}::TEXT")
    } else {
        format!("archived_row.{source_column}")
    };
    let selected_value = format!(
        "CASE WHEN owner.{version} = current_row.version THEN current_row.{source_column} ELSE {archived_column} END",
        version = quote(&version),
    );
    let (outputs, source_selection) = match (output_link_version, source_link_version) {
        (Some(output_version), Some(source_version)) => (
            format!("({}, {})", quote(&output), quote(&output_version)),
            format!(
                "{selected_value}, CASE WHEN owner.{version} = current_row.version THEN current_row.{source_version} ELSE archived_row.{source_version} END",
                version = quote(&version),
                source_version = quote(&source_version)
            ),
        ),
        (None, None) => (quote(&output), selected_value),
        _ => {
            return Err(crate::error::internal(
                "Linked projection has inconsistent FK metadata",
            ));
        }
    };
    let sql = format!(
        "UPDATE {source_physical} stored SET {outputs} = (\
           SELECT {source_selection} \
           FROM {source_qualified} owner \
           JOIN {target_qualified} current_row ON current_row.id = owner.{link} \
           LEFT JOIN table_row_archives archive_row \
             ON archive_row.table_definition_id = {target_table_id} \
            AND archive_row.source_row_id = current_row.id \
            AND archive_row.version_number = owner.{version} \
           LEFT JOIN LATERAL jsonb_populate_record(NULL::{target_physical}, archive_row.snapshot) archived_row \
             ON archive_row.id IS NOT NULL \
           WHERE owner.id = stored.id\
         ) WHERE EXISTS (SELECT 1 FROM {source_qualified} owner WHERE owner.id = stored.id AND owner.{link} IS NOT NULL)",
        version = quote(&version),
        target_table_id = projection.source_table_id,
        link = quote(&link),
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to backfill link projection: {error}"))
        })?;
    if projection.column.required {
        let empty_text = if Storage::of(&projection.column.field_type) == Some(Storage::Text) {
            format!(" OR {} = ''", quote(&output))
        } else {
            String::new()
        };
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {source_qualified} WHERE deleted = FALSE AND ({} IS NULL{empty_text}))",
            quote(&output),
        );
        if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to validate linked values: {error}"))
            })?
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-0a99174da663",
                &[("v0", format!("{}", projection.definition.name))],
            ));
        }
    }
    Ok(())
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote(schema), quote(table))
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid link projection metadata: {error}"))
}

#[cfg(test)]
mod tests {
    use super::{is_projection_source_type, order_projections, projection_from_column};
    use common::proto::komp_ac::table_definition::{ColumnDefinition, LinkedValueDefinition};
    use common::field_type::FieldType;

    #[test]
    fn linked_value_kind_is_checked_at_the_request_boundary() {
        let column = |kind| ColumnDefinition {
            name: "Address".into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "Customer".into(), source_column: "Address".into(), kind,
            }),
            ..Default::default()
        };
        assert_eq!(projection_from_column(column(1)).unwrap().kind,
            common::proto::komp_ac::table_definition::LinkedValueKind::Lookup);
        assert_eq!(projection_from_column(column(0)).unwrap().kind,
            common::proto::komp_ac::table_definition::LinkedValueKind::Copied);
        assert_eq!(projection_from_column(column(2)).err().unwrap().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn linked_value_keeps_dotted_column_names_separate() {
        let projection = projection_from_column(ColumnDefinition {
            name: "Sklad".to_string(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "C.Skladu".to_string(),
                source_column: "Nazov skladu.v2".to_string(),
                kind: 0,
            }),
            row_currency: None,
            conversion: None,
            ledger_postings: Vec::new(),
            ..Default::default()
        })
        .unwrap();

        assert_eq!(projection.link_column, "C.Skladu");
        assert_eq!(projection.source_column, "Nazov skladu.v2");
    }

    #[test]
    fn copied_fk_definitions_are_ordered_and_cycles_are_rejected() {
        let projection = |name: &str, link: &str| ColumnDefinition {
            name: name.into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: link.into(),
                source_column: "value".into(),
                kind: 0,
            }),
            row_currency: None,
            conversion: None,
            ledger_postings: Vec::new(),
            ..Default::default()
        };
        let ordered = order_projections(vec![
            projection("value", "copied.fk"),
            projection("copied.fk", "root"),
        ])
        .unwrap();
        assert_eq!(ordered[0].name, "copied.fk");
        assert_eq!(ordered[1].name, "value");
        assert_eq!(
            order_projections(vec![projection("a", "b"), projection("b", "a")])
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn linked_values_reject_missing_sources_and_independent_type_options() {
        let valid = ColumnDefinition {
            name: "address".into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "customer".into(),
                source_column: "address".into(),
                kind: 0,
            }),
            row_currency: None,
            conversion: None,
            ledger_postings: Vec::new(),
            ..Default::default()
        };
        let mut invalid = vec![ColumnDefinition {
            linked_value: None,
            row_currency: None,
            conversion: None,
            ledger_postings: Vec::new(),
            ..valid.clone()
        }];
        invalid.push(ColumnDefinition {
            field_type: "text".into(),
            ..valid.clone()
        });
        invalid.push(ColumnDefinition {
            rounding: 1,
            ..valid.clone()
        });
        invalid.push(ColumnDefinition {
            currency: "EUR".into(),
            ..valid.clone()
        });
        assert!(
            projection_from_column(ColumnDefinition {
                required: true,
                ..valid.clone()
            })
            .unwrap()
            .required
        );
        invalid.push(ColumnDefinition {
            quantity_ledger: true,
            ..valid.clone()
        });
        invalid.push(ColumnDefinition {
            boolean_ledger: 1,
            ..valid.clone()
        });
        for (link, source) in [("", "address"), ("customer", "")] {
            invalid.push(ColumnDefinition {
                linked_value: Some(LinkedValueDefinition {
                    link_column: link.into(),
                    source_column: source.into(),
                    kind: 0,
                }),
                row_currency: None,
                conversion: None,
                ledger_postings: Vec::new(),
                ..valid.clone()
            });
        }
        for column in invalid {
            assert_eq!(
                projection_from_column(column).err().unwrap().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn stored_types_can_source_a_projection() {
        for field_type in [
            "text",
            "boolean",
            "int",
            "bigint",
            "numeric",
            "money",
            "date",
            "time",
            "instant",
            "raw_datetime",
            "duration",
            "period",
            "credit_card",
            "email_address",
            "gtin_13",
            "phone",
            "iban",
            "link(customers)",
            "phone_extension",
            "iban_country",
        ] {
            assert!(
                is_projection_source_type(&FieldType::parse(field_type).unwrap()),
                "{field_type} should be projectable"
            );
        }
        for field_type in ["accounting", "accounting_transfer", "unknown_future_type"] {
            assert!(
                !FieldType::parse(field_type).is_ok_and(|kind| is_projection_source_type(&kind)),
                "{field_type} should not be projectable"
            );
        }
    }
}
