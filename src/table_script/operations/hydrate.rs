use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::steel::{ScriptValue, aggregate_dependency_value};
use crate::table_script::dependencies::{
    AggregateOperation, DependencyKind, RelationshipHop, ScriptDependencyContext,
};
use common::proto::komp_ac::table_script::{
    HydrateScriptDependenciesRequest, HydrateScriptDependenciesResponse, HydratedAggregateValue,
    HydratedColumnValue,
};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

use crate::column_types::money::{format_decimal, money_from_decimal};
use crate::column_types::temporal::{InstantText, TemporalType, read_temporal_text};

struct RequestedAggregate {
    operation: AggregateOperation,
    target_table: String,
    column: Option<String>,
    via_table: String,
    path: Vec<RelationshipHop>,
    field_type: Option<String>,
    currency: Option<String>,
}

struct RequestedColumnDependency {
    target_table: String,
    /// The link travelled to reach the target row, resolved when the script was
    /// saved. This is the field of the current row holding that row's id.
    link_column: String,
    column: String,
    physical_name: String,
    field_type: String,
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
        std::mem::take(&mut request.row_data),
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

    let dependency_rows = sqlx::query(
        r#"SELECT target.table_name AS target_table, dependency.dependency_type,
                  dependency.context_info, column_meta.physical_name,
                  column_meta.field_type, column_meta.currency,
                  column_meta.physical_name AS physical_column,
                  link_column.physical_name AS link_column
           FROM table_scripts script
           JOIN script_dependencies dependency ON dependency.script_id = script.id
           JOIN table_definitions target ON target.id = dependency.target_table_id
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = dependency.context_info->>'column'
           LEFT JOIN table_definition_columns link_column
             ON link_column.id = dependency.link_column_id
           WHERE script.schema_id = $1
             AND script.target_table = $2
             AND dependency.dependency_type IN ('column_access', 'related_aggregate')
           ORDER BY dependency.id"#,
    )
    .bind(schema_id)
    .bind(&request.table_name)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load dependencies: {}", error)))?;
    let mut requested_columns = Vec::new();
    let mut requested_aggregates = Vec::new();
    let mut seen_columns = HashSet::new();
    let mut seen_aggregates = HashSet::new();
    for row in dependency_rows {
        let target_table: String = row.try_get("target_table").map_err(|error| {
            crate::error::internal(format!("Invalid dependency row: {}", error))
        })?;
        let context: serde_json::Value = row.try_get("context_info").map_err(|error| {
            crate::error::internal(format!("Invalid dependency context: {}", error))
        })?;
        let dependency_type: DependencyKind = row.try_get("dependency_type").map_err(|error| {
            crate::error::internal(format!("Invalid dependency type: {}", error))
        })?;
        let physical_name: Option<String> = row.try_get("physical_name").map_err(|error| {
            crate::error::internal(format!("Invalid dependency column: {}", error))
        })?;
        let field_type: Option<String> = row.try_get("field_type").map_err(|error| {
            crate::error::internal(format!("Invalid aggregate field type: {}", error))
        })?;
        let currency: Option<String> = row.try_get("currency").map_err(|error| {
            crate::error::internal(format!("Invalid aggregate currency: {}", error))
        })?;
        let physical_column: Option<String> = row.try_get("physical_column").map_err(|error| {
            crate::error::internal(format!("Invalid dependency column: {}", error))
        })?;
        let link_column: Option<String> = row.try_get("link_column").map_err(|error| {
            crate::error::internal(format!("Invalid dependency link: {}", error))
        })?;
        let context: ScriptDependencyContext =
            serde_json::from_value(context).map_err(|error| {
                crate::error::internal(format!("Invalid dependency context: {}", error))
            })?;
        match (dependency_type, context) {
            (
                DependencyKind::ColumnAccess,
                ScriptDependencyContext::ColumnAccess { column: _, .. },
            ) if target_table != request.table_name => {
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
            aggregate.field_type.as_deref(),
            aggregate.currency.as_deref(),
        )
        .await?;
        let value = match value {
            ScriptValue::Plain(value) => value,
            ScriptValue::Boolean(value) => value.to_string(),
            ScriptValue::Money(value) => format_decimal(value.amount()),
        };
        let column = aggregate
            .column
            .as_deref()
            .map(|column| naming.column_to_alias(&aggregate.target_table, column))
            .transpose()?;
        aggregates.push(HydratedAggregateValue {
            operation: common::proto::komp_ac::table_script::AggregateOperation::from(
                aggregate.operation,
            )
            .into(),
            target_table: aggregate.target_table,
            column: column.unwrap_or_default(),
            via_table: aggregate.via_table,
            value,
            field_type: aggregate.field_type.unwrap_or_default(),
            currency: aggregate.currency.unwrap_or_default(),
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
    row_data: &PhysicalRow<String>,
    requested: Vec<RequestedColumnDependency>,
) -> Result<Vec<HydratedColumnValue>, Status> {
    let mut grouped = HashMap::<(String, i64), Vec<RequestedColumnDependency>>::new();
    for column in requested {
        let foreign_key = column.link_column.clone();
        let Some(raw_row_id) = row_data.get(&foreign_key).filter(|value| !value.is_empty()) else {
            continue;
        };
        let row_id = raw_row_id.parse::<i64>().map_err(|_| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-9dadf83d7e18",
                &[("v0", format!("{}", foreign_key))],
            )
        })?;
        grouped
            .entry((column.target_table.clone(), row_id))
            .or_default()
            .push(column);
    }

    let mut hydrated = Vec::new();
    for ((target_table, row_id), columns) in grouped {
        let selections = columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                if is_numeric(&column.field_type) || TemporalType::parse(&column.field_type).is_ok()
                {
                    format!(
                        "{} AS {}",
                        quote_identifier(&column.physical_name),
                        quote_identifier(&format!("value_{}", index))
                    )
                } else {
                    format!(
                        "COALESCE({}::TEXT, '') AS {}",
                        quote_identifier(&column.physical_name),
                        quote_identifier(&format!("value_{}", index))
                    )
                }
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
            let value = if column.field_type.eq_ignore_ascii_case("money") {
                let currency = column.currency.as_deref().ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-c2889b96fb8c",
                        &[
                            ("v0", format!("{}", column.target_table)),
                            ("v1", format!("{}", column.column)),
                        ],
                    )
                })?;
                crate::column_types::stored_decimal::read_optional(&row, value_name.as_str())
                    .map_err(|error| {
                        crate::error::internal(format!("Invalid hydrated money value: {}", error))
                    })?
                    .map(|amount| {
                        money_from_decimal(amount, currency)
                            .map(|money| format_decimal(money.amount()))
                            .map_err(Status::failed_precondition)
                    })
                    .transpose()?
                    .unwrap_or_default()
            } else if let Ok(temporal_type) = TemporalType::parse(&column.field_type) {
                read_temporal_text(
                    &row,
                    value_name.as_str(),
                    temporal_type,
                    InstantText::Canonical,
                )?
            } else if is_numeric(&column.field_type) {
                crate::column_types::stored_decimal::read_optional(&row, value_name.as_str())
                    .map_err(|error| {
                        crate::error::internal(format!("Invalid hydrated decimal value: {}", error))
                    })?
                    .map(|amount| format_decimal(&amount))
                    .unwrap_or_default()
            } else {
                row.try_get::<String, _>(value_name.as_str())
                    .map_err(|error| {
                        crate::error::internal(format!("Invalid hydrated value: {}", error))
                    })?
            };
            hydrated.push(HydratedColumnValue {
                target_table: column.target_table,
                row_id,
                column: column.column,
                value,
                field_type: column.field_type,
                currency: column.currency.unwrap_or_default(),
            });
        }
    }
    Ok(hydrated)
}

/// Money and numeric columns are both stored as NUMERIC and read without a text cast.
fn is_numeric(field_type: &str) -> bool {
    crate::table_definition::models::map_field_type(field_type)
        .is_ok_and(|kind| kind.starts_with("NUMERIC"))
}
