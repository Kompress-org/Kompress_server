use common::field_type::FieldType;
use crate::catalog::shared::cell::{Cell, request_cells};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::steel::{ScriptValue, aggregate_dependency_value};
use crate::steel::snapshot::LinkedInputs;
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
    result_column: String,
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
    target_table_id: i64,
    /// The link travelled to reach the target row, resolved when the script was
    /// saved. This is the field of the current row holding that row's id.
    link_column: String,
    link_column_id: i64,
    column: String,
    physical_name: String,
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
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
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
    let row_data = PhysicalRow::from_public(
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

    let dependency_rows = sqlx::query!(
        r#"SELECT target.table_name AS target_table, script.target_column, dependency.dependency_type,
                  dependency.context_info, column_meta.physical_name AS "physical_name?",
                  column_meta.field_type AS "field_type?", column_meta.currency,
                  column_meta.physical_name AS "physical_column?",
                  link_column.physical_name AS "link_column?", dependency.target_table_id,
                  link_column.id AS "link_column_id?"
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
             AND dependency.dependency_type IN ('column_access', 'related_aggregate')
           ORDER BY dependency.id"#,
        schema_id,
        &request.table_name,
    )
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
        let physical_name: Option<String> = row.physical_name;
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
                    let physical_name = physical_name.ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-template-cdcdd9a658d7",
                            &[
                                ("v0", format!("{}", target_table)),
                                ("v1", format!("{}", column)),
                            ],
                        )
                    })?;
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
                        target_table_id: row.target_table_id,
                        link_column,
                        link_column_id: row.link_column_id.ok_or_else(|| {
                            crate::error::internal("Linked script input has no link column")
                        })?,
                        column,
                        physical_name,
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
                        result_column: row.target_column,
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
        hydrate_column_values(&mut transaction, &request, &row_data, requested_columns).await?;
    for column in &mut columns {
        column.column = naming.column_to_alias(&column.target_table, &column.column)?;
    }
    columns.extend(
        hydrate_source_currencies(
            &mut transaction,
            resolved.table_definition_id,
            &mappings,
            &row_data,
            seen_columns,
        )
        .await?,
    );
    let mut aggregates = Vec::with_capacity(requested_aggregates.len());
    for aggregate in requested_aggregates {
        let result_currency = match mappings.iter().find(|m| m.physical_name == aggregate.result_column) {
            Some(mapping) if mapping.row_currency.is_row_money() => crate::column_types::row_currency::currency_for_write(
                &mut transaction, resolved.table_definition_id, &row_data, &mapping.row_currency,
            ).await?,
            Some(mapping) => mapping.currency.clone(),
            None => None,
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
            result_currency.as_deref(),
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
            value: Some(value.to_proto()),
            field_type: aggregate.field_type.map(|kind| kind.to_string()).unwrap_or_default(),
        });
    }
    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish hydration: {}", error))
    })?;
    Ok(HydrateScriptDependenciesResponse {
        columns,
        aggregates,
    })
}

/// Reads every linked value the way the save does, so a copied link shows what
/// it copied and the save calculates the same result.
async fn hydrate_column_values(
    transaction: &mut Transaction<'_, Postgres>,
    request: &HydrateScriptDependenciesRequest,
    row_data: &PhysicalRow<Cell>,
    requested: Vec<RequestedColumnDependency>,
) -> Result<Vec<HydratedColumnValue>, Status> {
    let mut linked = LinkedInputs::preview(row_data);
    let current_row_id = (request.row_id > 0).then_some(request.row_id);
    let mut hydrated = Vec::with_capacity(requested.len());
    for column in requested {
        let Some(value) = row_data.get(&column.link_column).filter(|value| !value.is_empty()) else {
            continue;
        };
        let row_id = value.link_id().ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-9dadf83d7e18",
                &[("v0", format!("{}", column.link_column))],
            )
        })?;
        let value = linked
            .get(
                transaction,
                column.target_table_id,
                &column.physical_name,
                row_id,
                column.link_column_id,
                row_data,
                current_row_id,
            )
            .await?;
        hydrated.push(HydratedColumnValue {
            target_table: column.target_table,
            row_id,
            column: column.column,
            value: Some(value.to_proto()),
            field_type: column.field_type.to_string(),
        });
    }
    Ok(hydrated)
}

/// The linked currencies the amounts these scripts calculate or read are in,
/// read the way the save does. No script names them, but a client cannot
/// calculate an amount without its currency. `seen` holds the link and column
/// of every linked value the scripts name themselves.
async fn hydrate_source_currencies(
    transaction: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    mappings: &[crate::catalog::shared::column_mapping::TableColumnMapping],
    row_data: &PhysicalRow<Cell>,
    mut seen: HashSet<(String, String)>,
) -> Result<Vec<HydratedColumnValue>, Status> {
    let scripted = sqlx::query_scalar!(
        r#"SELECT target_column AS "column!" FROM table_scripts WHERE table_definitions_id = $1
           UNION
           SELECT dependency.context_info->>'column'
           FROM table_scripts script
           JOIN script_dependencies dependency ON dependency.script_id = script.id
           WHERE script.table_definitions_id = $1
             AND dependency.dependency_type = 'column_access' AND dependency.link_column_id IS NULL"#,
        table_definition_id,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .collect::<HashSet<_>>();
    let mut hydrated = Vec::new();
    for amount in mappings.iter().filter(|mapping| scripted.contains(&mapping.physical_name)) {
        let source = match amount.row_currency.stored_currency_column() {
            Some(currency_column) => mappings
                .iter()
                .find(|mapping| mapping.physical_name == currency_column)
                .and_then(|currency| currency.row_currency.source()),
            None => amount.row_currency.amount_source(),
        };
        let Some(source) = source else { continue };
        // An account is sent as its number, whose currency ResolveRowCurrency gives.
        let Some(row_id) = row_data.get(&source.link_column).and_then(Cell::link_id) else {
            continue;
        };
        if !seen.insert((source.link_column.clone(), source.source_column.clone())) {
            continue;
        }
        // The linked table may be global, so its names are not the profile's.
        let target = sqlx::query!(
            "SELECT target.table_name, column_meta.display_name, column_meta.field_type
             FROM table_definition_links link
             JOIN table_definition_columns link_column ON link_column.id = link.column_id
             JOIN table_definitions target ON target.id = link.linked_table_id
             JOIN table_definition_columns column_meta ON column_meta.table_definition_id = target.id
             WHERE link_column.table_definition_id = $1 AND link_column.physical_name = $2
               AND column_meta.physical_name = $3",
            table_definition_id,
            &source.link_column,
            &source.source_column,
        )
        .fetch_one(&mut **transaction)
        .await
        .map_err(crate::error::internal)?;
        let currency = crate::column_types::row_currency::source_currency(
            &mut **transaction,
            table_definition_id,
            source,
            row_id,
        )
        .await?;
        let value = currency.map_or(Cell::Empty, |currency| Cell::Text(currency.iso_alpha_code.to_string()));
        hydrated.push(HydratedColumnValue {
            target_table: target.table_name,
            row_id,
            column: target.display_name,
            value: Some(value.to_proto()),
            field_type: crate::table_definition::models::parse_field_type(&target.field_type)?.to_string(),
        });
    }
    Ok(hydrated)
}
