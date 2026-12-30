use crate::tables_data::write_transaction;
use crate::db::DatabaseContext;
use common::alias::{canonical_alias, canonical_table_name};
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, LinkedValueDefinition, MoneyRounding,
    PostTableDefinitionRequest, TableDefinitionResponse,
};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use common::field_type::FieldType;
use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest, field_type_sql};

use super::add_table_columns::{
    ChildReferenceCreation, execute_add_columns, prepare_typed_add_columns,
};
use super::post_table_definition::{execute_table_definition, prepare_table_definition};

#[derive(Clone)]
struct ResolvedProjection {
    definition: ProjectionDefinition,
    source_table_id: i64,
    source_column_id: i64,
    source_physical_name: String,
    source_row_currency: common::row_currency::RowCurrency,
    column: ColumnDeclaration,
}

#[derive(Clone, Debug)]
struct ProjectionDefinition {
    name: String,
    link_column: String,
    source_column: String,
    required: bool,
    link_mode: common::proto::kompress::table_definition::LinkMode,
    /// COPIED reads the value at the version its link saved.
    mode: common::proto::kompress::table_definition::LinkMode,
    /// A COPIED value stored in a nullable column the row may override.
    overridable: bool,
    locked_currency: Option<common::proto::kompress::table_definition::RowCurrencyDefinition>,
    ledger_postings: Vec<common::proto::kompress::table_definition::LedgerPostingDefinition>,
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
    let link_mode = common::proto::kompress::table_definition::LinkMode::try_from(column.link_mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-6444157fb23a"))?;
    let LinkedValueDefinition {
        link_column,
        source_column,
        mode,
        overridable,
    } = column.linked_value.take().ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-28bebcabf429",
            &[("v0", format!("{}", column.name))],
        )
    })?;
    let mode = common::proto::kompress::table_definition::LinkMode::try_from(mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-09ca21825eab"))?;
    if overridable && mode != common::proto::kompress::table_definition::LinkMode::Copied {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-overridable-linked-value-requires-copied",
            &[("v0", column.name.clone())],
        ));
    }
    if !column.field_type.trim().is_empty()
        || column.rounding != MoneyRounding::None as i32
        || column.quantity_ledger
        || !column.currency.trim().is_empty()
        || column.boolean_ledger != 0
        || column.accounting.is_some()
        || column.exchange_rate.is_some()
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
        link_mode,
        mode,
        overridable,
        locked_currency: column.row_currency.filter(|currency| {
            currency.fill == common::proto::kompress::common::CurrencyFill::LockedToSource as i32
        }),
        ledger_postings: column.ledger_postings,
    })
}

pub(crate) async fn post_table_definition(
    db_pool: &DatabaseContext,
    definition: PostTableDefinitionRequest,
    policy: Option<common::lifecycle_policy::TableLifecyclePolicy>,
) -> Result<TableDefinitionResponse, Status> {
    write_transaction::retry(|| post_table_definition_attempt(db_pool, definition.clone(), policy.clone())).await
}

async fn post_table_definition_attempt(
    db_pool: &DatabaseContext,
    definition: PostTableDefinitionRequest,
    policy: Option<common::lifecycle_policy::TableLifecyclePolicy>,
) -> Result<TableDefinitionResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = write_transaction::begin(db_pool).await?;
    let response = execute_post_table_definition_with_projections(
        &mut tx, definition, policy,
    ).await?;
    write_transaction::commit_schema(tx, None, schema_change).await?;
    Ok(response)
}

/// Creates a table, linked values included, inside the caller's transaction.
pub(crate) async fn execute_post_table_definition_with_projections(
    tx: &mut Transaction<'_, Postgres>,
    mut definition: PostTableDefinitionRequest,
    policy: Option<common::lifecycle_policy::TableLifecyclePolicy>,
) -> Result<TableDefinitionResponse, Status> {
    let recipe_columns = definition.columns.clone();
    let projection_columns = definition
        .columns
        .extract_if(.., |column| has_linked_value(column))
        .collect::<Vec<_>>();
    let mut definition = TableDefinitionRequest::try_from(definition)?;
    crate::capabilities::registry().validate_public_definition(&definition)?;
    crate::capabilities::runtime::configuration::lock_configuration(tx).await?;
    let mut resolved = Vec::with_capacity(projection_columns.len());
    for column in order_projections(projection_columns)? {
        let projection = projection_from_column(column)?;
        if definition.indexes.iter().chain(definition.unique_groups.iter().flat_map(|group| &group.columns))
            .any(|name| canonical_alias(name) == canonical_alias(&projection.name)) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-e1e3319036f6"));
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
        let item = resolve_for_new_table(tx, &definition, projection).await?;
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
        &mut **tx,
        &profile_name,
    )
    .await?;
    let mut prepared = prepare_table_definition(definition, &modules)?;
    prepared.recipe_columns = recipe_columns;
    let response = execute_table_definition(tx, prepared).await?;
    let source_table = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &profile_name,
        &table_name,
    )
    .await?;
    for projection in &resolved {
        register_projection(tx, source_table.table_definition_id, projection).await?;
    }
    crate::table_definition::recipe::record_reordered(tx, source_table.table_definition_id).await?;
    crate::catalog::shared::link_paths::validate_definition(tx, source_table.table_definition_id).await?;
    if !resolved.is_empty() {
        crate::table_script::ledger_sources::validate(tx, source_table.schema_id).await?;
    }
    if let Some(policy) = policy {
        crate::table_definition::lifecycle_policy::restore_lifecycle_policy_in_tx(
            tx,
            source_table.table_definition_id,
            &policy,
        ).await?;
    }
    Ok(response)
}

pub(crate) async fn add_table_columns(
    db_pool: &DatabaseContext,
    request: AddTableColumnsRequest,
) -> Result<TableDefinitionResponse, Status> {
    write_transaction::retry(|| add_table_columns_attempt(db_pool, request.clone())).await
}

async fn add_table_columns_attempt(
    db_pool: &DatabaseContext,
    request: AddTableColumnsRequest,
) -> Result<TableDefinitionResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = write_transaction::begin(db_pool).await?;
    let response = execute_add_table_columns_with_projections(
        &mut tx, request, ChildReferenceCreation::Immediate,
    )
    .await?;
    write_transaction::commit_schema(tx, None, schema_change).await?;
    Ok(response)
}

pub(crate) async fn execute_add_table_columns_with_projections(
    tx: &mut Transaction<'_, Postgres>,
    mut request: AddTableColumnsRequest,
    child_reference_creation: ChildReferenceCreation,
) -> Result<TableDefinitionResponse, Status> {
    let nonnegative_ledger_columns = request.nonnegative_ledger_columns;
    let recipe_columns = request.columns.clone();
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
        if request.indexes.iter().any(|name| canonical_alias(name) == canonical_alias(&projection.name)) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-e1e3319036f6"));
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
    let mut prepared = prepare_typed_add_columns(request)?;
    prepared.recipe_columns = recipe_columns;
    let immediate = matches!(child_reference_creation, ChildReferenceCreation::Immediate);
    prepared.child_reference_creation = child_reference_creation;
    prepared.nonnegative_ledger_columns = nonnegative_ledger_columns;
    let response = execute_add_columns(tx, prepared).await?;
    for projection in &resolved {
        register_projection(tx, source.table_definition_id, projection).await?;
        if matches!(&projection.column.field_type, FieldType::Link(_)) {
            crate::tables_data::operations::link_positions::backfill_projected_link(
                tx, source.table_definition_id, &projection.definition.name,
            ).await?;
        }
    }
    crate::table_definition::recipe::record_reordered(tx, source.table_definition_id).await?;
    crate::catalog::shared::link_paths::validate_definition(tx, source.table_definition_id).await?;
    if immediate && !resolved.is_empty() {
        crate::table_script::ledger_sources::validate(tx, source.schema_id).await?;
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
    let row = sqlx::query!(
        r#"SELECT target.id AS target_id, target.table_name
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id AND target.deleted = FALSE
           WHERE link.source_table_id = $1 AND link_column.display_name = $2"#,
        source_table_id,
        &projection.link_column,
    )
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
        row.target_id,
        row.table_name,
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
    let profile_id = crate::catalog::repo::profiles::id_by_name(&mut **tx, profile_name)
        .await
        .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?;
    let row = sqlx::query!(
        r#"SELECT target.id, target.table_name
           FROM table_definitions target
           WHERE target.deleted = FALSE AND target.canonical_table_name = $2
             AND (target.schema_id = $1 OR (target.is_global = TRUE AND $3 = FALSE))
           ORDER BY target.is_global ASC LIMIT 1"#,
        profile_id,
        canonical_table_name(target_table),
        source_is_global,
    )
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
        row.id,
        row.table_name,
    )
    .await
}

async fn resolve_source_column(
    tx: &mut Transaction<'_, Postgres>,
    mut projection: ProjectionDefinition,
    target_table_id: i64,
    source_table: String,
) -> Result<ResolvedProjection, Status> {
    if common::alias::canonical_table_name(&source_table) == common::company_registry::DIRECTORY_TABLE {
        projection.mode = common::proto::kompress::table_definition::LinkMode::Copied;
    }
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
    let row = sqlx::query!(
        r#"SELECT source.id, source.physical_name, source.field_type,
                  source.rounding, source.currency, source.currency_column, source.currency_fill,
                  source.currency_source_link, source.currency_source_column
           FROM table_definition_columns source
           WHERE source.table_definition_id = $1 AND source.display_name = $2"#,
        target_table_id,
        &projection.source_column,
    )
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
    let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
        .map_err(row_error)?;
    if projection.mode == common::proto::kompress::table_definition::LinkMode::Lookup
        && crate::capabilities::registry().column_types().any(|spec| spec.describes(&field_type))
    {
        let source_schema: String = sqlx::query_scalar(
            "WITH RECURSIVE sources(id) AS (
                 SELECT $1::bigint
                 UNION
                 SELECT p.source_column_id FROM sources s
                 JOIN table_definition_link_projections p ON p.output_column_id = s.id AND p.mode = $2
             )
             SELECT profile.name FROM sources s
             JOIN table_definition_columns c ON c.id = s.id
             JOIN table_definitions t ON t.id = c.table_definition_id
             JOIN schemas profile ON profile.id = t.schema_id
             WHERE NOT EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = s.id AND p.mode = $2)",
        ).bind(row.id).bind(common::proto::kompress::table_definition::LinkMode::Lookup as i16)
            .fetch_one(&mut **tx).await.map_err(crate::error::database)?;
        crate::capabilities::for_profile_on(&mut **tx, &source_schema).await?
            .validate_field_types([&field_type])?;
    }
    if field_type == FieldType::EinvoiceStatus && (projection.overridable || projection.required
        || projection.mode != common::proto::kompress::table_definition::LinkMode::Lookup)
    {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-lookup"));
    }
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
    let rounding = row.rounding.parse::<common::money::MoneyRounding>().map_err(|error| {
        crate::error::internal(format!("Invalid column rounding: {error}"))
    })?;
    let currency = row.currency;
    let row_currency = crate::column_types::row_currency::decode(
        row.currency_column,
        row.currency_fill,
        row.currency_source_link,
        row.currency_source_column,
    )
    .map_err(row_error)?;
    if !matches!(field_type, FieldType::Link(_))
        && projection.link_mode != common::proto::kompress::table_definition::LinkMode::Lookup
    {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-c876df4bbf38"));
    }
    // An override is one stored nullable scalar: a link would need its own version
    // and projections, companions their own overrides, and
    // a ledger column is never NULL.
    if (projection.locked_currency.is_some() && (!projection.overridable || !row_currency.is_row_money()))
        || projection.overridable
        && (matches!(field_type, FieldType::Link(_) | FieldType::Phone | FieldType::Iban)
            || (row_currency.is_row_money() && projection.locked_currency.is_none())
            || !crate::table_definition::models::ledger_default_clause(&field_type, false, 0).is_empty())
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-overridable-linked-value-source",
            &[
                ("v0", projection.name.clone()),
                ("v1", projection.source_column.clone()),
            ],
        ));
    }
    Ok(ResolvedProjection {
        definition: projection.clone(),
        source_table_id: target_table_id,
        source_column_id: row.id,
        source_physical_name: row.physical_name,
        source_row_currency: row_currency.clone(),
        column: ColumnDeclaration {
            name: projection.name.clone(),
            link_mode: projection.link_mode,
            link_conditions: Vec::new(),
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
                mode: projection.mode as i32,
                overridable: projection.overridable,
            }),
            row_currency: projection.locked_currency.clone().or_else(|| row_currency.is_row_money().then(|| {
                common::proto::kompress::table_definition::RowCurrencyDefinition {
                    column: format!("{}_currency", projection.name),
                    // The companion is read through the link like the amount; it is never filled.
                    fill: common::proto::kompress::common::CurrencyFill::Manual as i32,
                    ..Default::default()
                }
            })),
            ledger_postings: projection.ledger_postings,
            accounting: None,
            exchange_rate: None,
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
    let names = sqlx::query_scalar!(
        "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1",
        table_definition_id,
    )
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
) -> Result<(), Status> {
    let mut members = vec![projection.clone()];
    let companions = sqlx::query!(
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
           WHERE parent.table_definition_id = $1 AND parent.display_name = $2
             AND output.generated_role NOT IN ('currency', 'exchange_rate', 'exchange_rate_date')"#,
        source_table_id,
        &projection.definition.name,
        projection.source_table_id,
        &projection.source_physical_name,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve projection companions: {error}"))
    })?;
    for companion in companions {
        let mut member = projection.clone();
        member.definition.name = companion.display_name;
        member.definition.source_column = companion.source_display;
        member.definition.required = false;
        member.definition.overridable = false;
        member.source_column_id = companion.id;
        member.source_physical_name = companion.physical_name;
        member.column.name = member.definition.name.clone();
        member.column.field_type = crate::table_definition::models::decode_field_type(&companion.field_type, "field_type").map_err(row_error)?;
        member.column.required = false;
        members.push(member);
    }
    if let Some(currency) = &projection.column.row_currency
        && projection.definition.locked_currency.is_none()
    {
        let mut member = projection.clone();
        // The resolver reads the source amount's currency as a scalar companion.
        member.definition.name = sqlx::query_scalar!(
            "SELECT currency.display_name FROM table_definition_columns amount
             JOIN table_definition_columns currency ON currency.table_definition_id = amount.table_definition_id
               AND currency.physical_name = amount.currency_column
             WHERE amount.table_definition_id = $1 AND amount.display_name = $2",
            source_table_id,
            &projection.definition.name,
        )
            .fetch_one(&mut **tx).await.map_err(row_error)?;
        if let common::row_currency::RowCurrency::Amount { currency_column } = &projection.source_row_currency {
            member.source_column_id = sqlx::query_scalar!(
                "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
                projection.source_table_id,
                currency_column,
            )
                .fetch_one(&mut **tx).await.map_err(row_error)?;
        }
        member.definition.overridable = false;
        member.column.name = currency.column.clone();
        member.column.field_type = FieldType::Currency;
        member.column.row_currency = None;
        members.push(member);
    }
    for member in &members {
        register_single_projection(tx, source_table_id, member).await?;
    }
    Ok(())
}

async fn register_single_projection(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    projection: &ResolvedProjection,
) -> Result<(), Status> {
    let result = sqlx::query!(
        r#"INSERT INTO table_definition_link_projections
               (output_column_id, link_column_id, source_column_id, mode, overridable)
           SELECT output.id, link.column_id, $4, $6, $7
           FROM table_definition_columns output
           JOIN table_definition_columns link_column
             ON link_column.table_definition_id = output.table_definition_id
           JOIN table_definition_links link ON link.column_id = link_column.id
           WHERE output.table_definition_id = $1 AND output.display_name = $2
             AND link_column.display_name = $3 AND link.linked_table_id = $5"#,
        source_table_id,
        &projection.definition.name,
        &projection.definition.link_column,
        projection.source_column_id,
        projection.source_table_id,
        projection.definition.mode as i16,
        projection.definition.overridable,
    )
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

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid link projection metadata: {error}"))
}

pub(crate) async fn reject_direct_ledger_input(
    connection: &mut sqlx::PgConnection,
    link_column_id: i64,
    column: &str,
) -> Result<(), Status> {
    // A COPIED link needs a named linked value to pin a ledger balance.
    let dependencies: Vec<(String, serde_json::Value)> = sqlx::query_as(
        "WITH RECURSIVE dependencies(id) AS (
             SELECT target.id FROM table_definition_links link
             JOIN table_definition_columns target ON target.table_definition_id = link.linked_table_id
             WHERE link.column_id = $1 AND target.physical_name = $2 AND link.mode = $3
             UNION
             SELECT dependency.id FROM dependencies parent
             JOIN table_definition_link_projections projection ON projection.output_column_id = parent.id
             CROSS JOIN LATERAL (VALUES (projection.source_column_id), (projection.link_column_id)) dependency(id)
         )
         SELECT col.display_name, owner.columns FROM dependencies
         JOIN table_definition_columns col ON col.id = dependencies.id
         JOIN table_definitions owner ON owner.id = col.table_definition_id",
    )
    .bind(link_column_id)
    .bind(column)
    .bind(common::proto::kompress::table_definition::LinkMode::Copied as i16)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?;
    for (name, columns) in dependencies {
        let declarations = crate::table_script::validation::read_columns(columns)?;
        let column = declarations.iter().find(|column| column.name == name)
            .ok_or_else(|| crate::error::internal("Missing linked value declaration"))?;
        if crate::table_definition::models::is_ledger_backed(column) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-copied-ledger-column", &[("v0", name)],
            ));
        }
    }
    Ok(())
}

pub(crate) async fn require_copied_input(
    connection: &mut sqlx::PgConnection,
    column_id: i64,
    follow_link: bool,
    input: &str,
) -> Result<(), Status> {
    // A linked value reads with its own mode: a COPIED link carries only COPIED values.
    let links = sqlx::query!(
        r#"SELECT COALESCE(projection.mode, link.mode) AS "mode!", column_definition.display_name
         FROM table_definition_links link
         JOIN table_definition_columns column_definition ON column_definition.id = link.column_id
         LEFT JOIN table_definition_link_projections projection
           ON projection.output_column_id = $1 AND projection.link_column_id = link.column_id
         WHERE ($2 AND link.column_id = $1) OR projection.output_column_id IS NOT NULL"#,
        column_id,
        follow_link,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    for link in links {
        if crate::table_definition::models::parse_link_mode(link.mode)?
            != common::proto::kompress::table_definition::LinkMode::Copied
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-input-requires-copied",
                &[("input", input.to_string()), ("link", link.display_name)],
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{is_projection_source_type, order_projections, projection_from_column};
    use common::proto::kompress::table_definition::{ColumnDefinition, LinkedValueDefinition};
    use common::field_type::FieldType;

    #[test]
    fn linked_value_keeps_dotted_column_names_separate() {
        let projection = projection_from_column(ColumnDefinition {
            name: "Sklad".to_string(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "C.Skladu".to_string(),
                source_column: "Nazov skladu.v2".to_string(),
                ..Default::default()
            }),
            row_currency: None,
            ledger_postings: Vec::new(),
            ..Default::default()
        })
        .unwrap();

        assert_eq!(projection.link_column, "C.Skladu");
        assert_eq!(projection.source_column, "Nazov skladu.v2");
    }

    #[test]
    fn only_a_copied_linked_value_can_be_overridable() {
        use common::proto::kompress::table_definition::LinkMode;
        let column = |mode: LinkMode| ColumnDefinition {
            name: "Price".into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "Product".into(),
                source_column: "Price".into(),
                mode: mode as i32,
                overridable: true,
            }),
            ..Default::default()
        };
        assert!(projection_from_column(column(LinkMode::Copied)).unwrap().overridable);
        assert_eq!(
            projection_from_column(column(LinkMode::Lookup)).err().unwrap().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn copied_fk_definitions_are_ordered_and_cycles_are_rejected() {
        let projection = |name: &str, link: &str| ColumnDefinition {
            name: name.into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: link.into(),
                source_column: "value".into(),
                ..Default::default()
            }),
            row_currency: None,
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
                ..Default::default()
            }),
            row_currency: None,
            ledger_postings: Vec::new(),
            ..Default::default()
        };
        let mut invalid = vec![ColumnDefinition {
            linked_value: None,
            row_currency: None,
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
                    ..Default::default()
                }),
                row_currency: None,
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
            "currency",
            "enum_ledger(expected, received)",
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
