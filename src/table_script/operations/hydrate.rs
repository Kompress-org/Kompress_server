use common::field_type::FieldType;
use crate::catalog::shared::cell::{Cell, request_cells};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::steel::snapshot::{LinkedInputs, saved_link_version};
use crate::steel::{ScriptValue, aggregate_dependency_value};
use crate::table_script::dependencies::{
    AggregateOperation, DependencyKind, RelationshipHop, ScriptDependencyContext,
};
use common::proto::kompress::table_script::{
    HydrateScriptDependenciesRequest, HydrateScriptDependenciesResponse, HydratedAggregateValue,
    HydratedColumnValue,
};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

struct RequestedAggregate {
    operation: AggregateOperation,
    target_table: String,
    column: Option<String>,
    via_table: String,
    path: Vec<RelationshipHop>,
    field_type: Option<FieldType>,
    currency: Option<String>,
}

struct RequestedColumnDependency {
    target_table: String,
    /// The link travelled to reach the target row, resolved when the script was
    /// saved. This is the field of the current row holding that row's id.
    link_column: String,
    column: String,
    field_type: FieldType,
}

pub async fn hydrate_script_dependencies(
    db_pool: &PgPool,
    mut request: HydrateScriptDependenciesRequest,
) -> Result<HydrateScriptDependenciesResponse, Status> {
    let mut transaction = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start hydration: {}", error)))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to configure hydration snapshot: {}", error))
        })?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *transaction,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    let schema_id = resolved.schema_id;
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *transaction,
        resolved.table_definition_id,
        &[],
    )
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load column names: {error}")))?;
    let mut column_names = crate::catalog::shared::row_data::ColumnNames::from_mappings(&mappings)?;
    crate::capabilities::registry()
        .value_bindings(&mut *transaction, resolved.table_definition_id)
        .await?
        .add_input_names(&mut column_names)?;
    let mut row_data = PhysicalRow::from_public(
        request_cells(std::mem::take(&mut request.row_data))?,
        &column_names,
        &["id", "deleted", "row_revision", "created_at"],
    )?;
    let naming = crate::script_support::naming::ScriptNaming::load(
        &mut transaction,
        schema_id,
        resolved.table_definition_id,
    )
    .await?;
    request.profile_name = resolved.schema_name;
    request.table_name = resolved.table_name;

    #[derive(sqlx::FromRow)]
    struct Dependency {
        target_table: String,
        dependency_type: String,
        context_info: Option<serde_json::Value>,
        field_type: Option<String>,
        currency: Option<String>,
        physical_column: Option<String>,
        link_column: Option<String>,
    }
    let dependency_rows = sqlx::query_as::<_, Dependency>(
        r#"SELECT target.table_name AS target_table, dependency.dependency_type,
                  dependency.context_info, column_meta.field_type, column_meta.currency,
                  column_meta.physical_name AS physical_column,
                  link_column.physical_name AS link_column
           FROM table_scripts script
           JOIN script_dependencies dependency ON dependency.script_id = script.id
           JOIN table_definitions target ON target.id = dependency.target_table_id AND target.deleted = FALSE
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = dependency.context_info->>'column'
           LEFT JOIN table_definition_columns link_column
             ON link_column.id = dependency.link_column_id
           WHERE script.schema_id = $1
             AND script.target_table = $2
             AND ($3::BIGINT <= 0 OR script.applies_after_id < $3)
             AND dependency.dependency_type IN ('column_access', 'related_aggregate')
           ORDER BY dependency.id"#,
    )
    .bind(schema_id)
    .bind(&request.table_name)
    .bind(request.row_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load dependencies: {}", error)))?;
    let mut requested_columns = Vec::new();
    let mut requested_aggregates = Vec::new();
    let mut seen_columns = HashSet::new();
    let mut seen_aggregates = HashSet::new();
    for row in dependency_rows {
        let target_table: String = row.target_table;
        let context = row.context_info.ok_or_else(|| {
            crate::error::internal("Script dependency is missing its context")
        })?;
        let dependency_type: DependencyKind = row.dependency_type.parse().map_err(|error| {
            crate::error::internal(format!("Invalid dependency type: {}", error))
        })?;
        let field_type: Option<String> = row.field_type;
        let field_type = field_type.as_deref().map(crate::table_definition::models::parse_field_type).transpose()?;
        let currency: Option<String> = row.currency;
        let physical_column: Option<String> = row.physical_column;
        let link_column: Option<String> = row.link_column;
        let context: ScriptDependencyContext =
            serde_json::from_value(context).map_err(|error| {
                crate::error::internal(format!("Invalid dependency context: {}", error))
            })?;
        match (dependency_type, context) {
            (
                DependencyKind::ColumnAccess,
                ScriptDependencyContext::ColumnAccess { column: _, .. },
            ) if link_column.is_some() => {
                let column = physical_column.clone().ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-8b6f9d4177b9",
                        &[("v0", format!("{}", target_table))],
                    )
                })?;
                // Two links to one table read the same column through
                // different rows, so the link is part of the identity.
                let link_column = link_column.ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-b81de7f579aa",
                        &[
                            ("v0", format!("{}", target_table)),
                            ("v1", format!("{}", column)),
                        ],
                    )
                })?;
                if seen_columns.insert((link_column.clone(), column.clone())) {
                    let field_type = field_type.ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-template-68cae9cc5cd7",
                            &[
                                ("v0", format!("{}", target_table)),
                                ("v1", format!("{}", column)),
                            ],
                        )
                    })?;
                    requested_columns.push(RequestedColumnDependency {
                        target_table,
                        link_column,
                        column,
                        field_type,
                    });
                }
            }
            (
                DependencyKind::RelatedAggregate,
                ScriptDependencyContext::RelatedAggregate {
                    operation,
                    column,
                    via_table,
                    path,
                },
            ) => {
                let column = match column {
                    Some(_) => Some(physical_column.clone().ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-template-056f531ca69d",
                            &[("v0", format!("{}", target_table))],
                        )
                    })?),
                    None => None,
                };
                let key = (
                    operation.clone(),
                    target_table.clone(),
                    column.clone().unwrap_or_default(),
                    via_table.clone(),
                );
                if seen_aggregates.insert(key) {
                    requested_aggregates.push(RequestedAggregate {
                        operation,
                        target_table,
                        column,
                        via_table,
                        path,
                        field_type,
                        currency,
                    });
                }
            }
            _ => {}
        }
    }

    let mut columns =
        hydrate_column_values(&mut transaction, &request, resolved.table_definition_id, &row_data, requested_columns).await?;
    for column in &mut columns {
        column.column = naming.column_to_alias(&column.target_table, &column.column)?;
    }
    // A same-row aggregate can see a pending amount before the client has
    // requested a quote. Same-currency amounts already have an exact result.
    let mut draft = crate::table_script::waiting::States::new();
    if requested_aggregates.iter().any(|a| a.path.is_empty() && a.column.is_some()) {
        for conversion in crate::column_types::conversion::load(
            &mut *transaction, resolved.table_definition_id, &mappings,
        ).await? {
            let Some(member) = conversion.member else { continue };
            let Some(input) = row_data.get(&member.amount).cloned() else { continue };
            match input {
                Cell::Money(amount) if amount.currency() == conversion.target => {
                    row_data.insert(member.converted, Cell::Money(amount));
                }
                Cell::Empty => {
                    row_data.insert(member.converted, Cell::Empty);
                }
                Cell::Money(_) => {
                    draft.insert(member.converted, common::proto::kompress::tables_data::FieldState {
                        state: common::proto::kompress::tables_data::ValueState::Waiting.into(),
                        reason: crate::i18n::text("server-calculation-rate-waiting"),
                        source_table: request.table_name.clone(),
                        source_id: request.row_id,
                        source_column: conversion.accepted,
                        basis_date: None,
                    });
                }
                _ => return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument, "server-cell-expected-money",
                    &[("v0", column_names.alias(&member.amount)?.to_string())],
                )),
            }
        }
    }
    let mut aggregates = Vec::with_capacity(requested_aggregates.len());
    for aggregate in requested_aggregates {
        let mut field_state = if aggregate.path.is_empty() {
            aggregate.column.as_ref().and_then(|column| draft.get(column).cloned())
        } else {
            None
        };
        let value = aggregate_dependency_value(
            &mut transaction,
            &request.profile_name,
            &request.table_name,
            (request.row_id > 0).then_some(request.row_id),
            &row_data,
            &aggregate.target_table,
            aggregate.operation,
            aggregate.column.as_deref(),
            &aggregate.path,
            aggregate.field_type.as_ref(),
            aggregate.currency.as_deref(),
            &mut field_state,
        )
        .await?;
        let counts = matches!(
            aggregate.operation,
            AggregateOperation::CountRows | AggregateOperation::Count | AggregateOperation::CountDistinct
        );
        let value = match value {
            ScriptValue::Text(value) => Cell::Text(value),
            ScriptValue::Decimal(value) if counts => {
                Cell::Integer(i64::try_from(value).map_err(crate::error::internal)?)
            }
            ScriptValue::Decimal(value) => Cell::Decimal(value),
            ScriptValue::Empty => Cell::Empty,
            ScriptValue::Boolean(value) => Cell::Boolean(value),
            ScriptValue::Money(value) => Cell::Money(value),
        };
        let column = aggregate
            .column
            .as_deref()
            .map(|column| naming.column_to_alias(&aggregate.target_table, column))
            .transpose()?;
        aggregates.push(HydratedAggregateValue {
            operation: common::proto::kompress::table_script::AggregateOperation::from(
                aggregate.operation,
            )
            .into(),
            target_table: aggregate.target_table,
            column: column.unwrap_or_default(),
            via_table: aggregate.via_table,
            value: field_state.is_none().then(|| value.to_proto()),
            field_state,
            field_type: aggregate.field_type.map(|kind| kind.to_string()).unwrap_or_default(),
        });
    }
    for state in columns.iter_mut().filter_map(|column| column.field_state.as_mut())
        .chain(aggregates.iter_mut().filter_map(|aggregate| aggregate.field_state.as_mut()))
    {
        state.source_column = naming.column_to_alias(&state.source_table, &state.source_column)?;
    }
    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish hydration: {}", error))
    })?;
    Ok(HydrateScriptDependenciesResponse {
        columns,
        aggregates,
    })
}

async fn hydrate_column_values(
    transaction: &mut Transaction<'_, Postgres>,
    request: &HydrateScriptDependenciesRequest,
    source: i64,
    row_data: &PhysicalRow<Cell>,
    requested: Vec<RequestedColumnDependency>,
) -> Result<Vec<HydratedColumnValue>, Status> {
    let mut linked = LinkedInputs::default();
    let mut hydrated = Vec::new();
    for column in requested {
        let Some(value) = row_data.get(&column.link_column).filter(|value| !value.is_empty()) else {
            continue;
        };
        let row_id = value.link_id().ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-extra-9dadf83d7e18",
                &[("v0", column.link_column.clone())],
            )
        })?;
        let (link, table) = sqlx::query_as::<_, (i64, i64)>(
            "SELECT link.column_id, link.linked_table_id FROM table_definition_links link
             JOIN table_definition_columns c ON c.id = link.column_id
             WHERE link.source_table_id = $1 AND c.physical_name = $2",
        ).bind(source).bind(&column.link_column).fetch_one(&mut **transaction).await.map_err(crate::error::internal)?;
        let version = saved_link_version(transaction, link, row_data, (request.row_id > 0).then_some(request.row_id)).await?;
        let (value, field_state) = linked.via(transaction, link, (request.row_id > 0).then_some(request.row_id),
            table, &column.column, row_id, version).await?;
        hydrated.push(HydratedColumnValue {
            target_table: column.target_table,
            row_id,
            column: column.column,
            value: field_state.is_none().then(|| value.to_proto()),
            field_state,
            field_type: column.field_type.to_string(),
        });
    }
    Ok(hydrated)
}
