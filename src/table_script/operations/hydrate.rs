use common::field_type::FieldType;
use crate::catalog::shared::cell::{Cell, read_cast, request_cells};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::steel::{ScriptValue, aggregate_dependency_value};
use crate::table_script::dependencies::{
    AggregateOperation, DependencyKind, RelationshipHop, ScriptDependencyContext,
};
use common::proto::kompress::table_script::{
    HydrateScriptDependenciesRequest, HydrateScriptDependenciesResponse, HydratedAggregateValue,
    HydratedColumnValue,
};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

struct RequestedAggregate {
    result_column: String,
    applies_after_id: Option<i64>,
    operation: AggregateOperation,
    target_table: String,
    column: Option<String>,
    via_table: String,
    path: Vec<RelationshipHop>,
    field_type: Option<FieldType>,
    currency: Option<String>,
}

struct RequestedColumnDependency {
    table_id: i64,
    link_id: i64,
    target_table: String,
    /// The link travelled to reach the target row, resolved when the script was
    /// saved. This is the field of the current row holding that row's id.
    link_column: String,
    column: String,
    physical_name: String,
    field_type: FieldType,
    currency: Option<String>,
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
        r#"SELECT target.table_name AS target_table, target.id, script.target_column, dependency.dependency_type,
                  dependency.link_column_id,
                  dependency.context_info, column_meta.physical_name AS "physical_name?",
                  column_meta.field_type AS "field_type?", column_meta.currency,
                  input_script.applies_after_id AS "applies_after_id?",
                  column_meta.physical_name AS "physical_column?",
                  link_column.physical_name AS "link_column?"
           FROM table_scripts script
           JOIN script_dependencies dependency ON dependency.script_id = script.id
           JOIN table_definitions target ON target.id = dependency.target_table_id AND target.deleted = FALSE
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = dependency.context_info->>'column'
           LEFT JOIN table_scripts input_script
             ON input_script.table_definitions_id = target.id AND input_script.target_column = column_meta.physical_name
           LEFT JOIN table_definition_columns link_column
             ON link_column.id = dependency.link_column_id
           WHERE script.schema_id = $1
             AND script.target_table = $2
             AND ($3::bigint <= 0 OR script.applies_after_id < $3)
             AND dependency.dependency_type IN ('column_access', 'related_aggregate')
           ORDER BY dependency.id"#,
        schema_id,
        &request.table_name,
        request.row_id,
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
                        table_id: row.id,
                        link_id: row.link_column_id.ok_or_else(|| crate::error::internal("Missing input link"))?,
                        target_table,
                        link_column,
                        column,
                        physical_name,
                        field_type,
                        currency,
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
                        applies_after_id: row.applies_after_id,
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
            aggregate.applies_after_id,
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

async fn hydrate_column_values(
    transaction: &mut Transaction<'_, Postgres>,
    request: &HydrateScriptDependenciesRequest,
    row_data: &PhysicalRow<Cell>,
    requested: Vec<RequestedColumnDependency>,
) -> Result<Vec<HydratedColumnValue>, Status> {
    let mut hydrated = Vec::new();
    let mut linked = crate::steel::snapshot::LinkedInputs::preview();
    let mut grouped = HashMap::<(String, i64), Vec<RequestedColumnDependency>>::new();
    for column in requested {
        let foreign_key = column.link_column.clone();
        let Some(value) = row_data.get(&foreign_key).filter(|value| !value.is_empty()) else {
            continue;
        };
        let row_id = value.link_id().ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-9dadf83d7e18",
                &[("v0", format!("{}", foreign_key))],
            )
        })?;
        if column.field_type.is_money() && column.currency.is_none() {
            let version = crate::steel::snapshot::saved_link_version(
                transaction, column.link_id, row_data, (request.row_id > 0).then_some(request.row_id),
            ).await?;
            let value = linked.get(transaction, column.table_id, &column.physical_name, row_id, version).await?;
            hydrated.push(HydratedColumnValue {
                target_table: column.target_table,
                row_id,
                column: column.column,
                value: Some(value.to_proto()),
                field_type: column.field_type.to_string(),
            });
            continue;
        }
        grouped
            .entry((column.target_table.clone(), row_id))
            .or_default()
            .push(column);
    }

    for ((target_table, row_id), columns) in grouped {
        let selections = columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                format!(
                    "{}{} AS {}",
                    quote_identifier(&column.physical_name),
                    read_cast(&column.field_type),
                    quote_identifier(&format!("value_{}", index))
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let source = crate::catalog::shared::schema_qualifier::qualify_table_name_for_data(
            &mut **transaction,
            &request.profile_name,
            &target_table,
        )
        .await?;
        let sql = format!(
            "SELECT {} FROM {} dependency WHERE id = $1 AND deleted = FALSE",
            selections, source,
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(row_id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to hydrate script dependencies from '{}': {}",
                    target_table, error
                ))
            })?
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::NotFound,
                    "server-template-38fd602aecef",
                    &[
                        ("v0", format!("{}", target_table)),
                        ("v1", format!("{}", row_id)),
                    ],
                )
            })?;

        for (index, column) in columns.into_iter().enumerate() {
            let value_name = format!("value_{}", index);
            let value = Cell::read(
                &row,
                value_name.as_str(),
                &column.field_type,
                column.currency.as_deref(),
            )?;
            hydrated.push(HydratedColumnValue {
                target_table: column.target_table,
                row_id,
                column: column.column,
                value: Some(value.to_proto()),
                field_type: column.field_type.to_string(),
            });
        }
    }
    Ok(hydrated)
}
