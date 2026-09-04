use prost_types::{Value as ProtoValue, value::Kind};
use sqlx::{Postgres, Row, Transaction};
use std::collections::HashMap;
use tonic::Status;

use crate::table_definition::models::map_field_type;

use super::computed_value::{ComparedValueSource, values_match};

#[derive(Debug)]
pub(crate) struct ProjectionWrite {
    pub(crate) output_physical_name: String,
    pub(crate) sql_type: String,
    pub(crate) value: Option<String>,
}

pub(crate) struct LinkWrites {
    pub(crate) versions: Vec<(String, Option<i64>)>,
    pub(crate) projections: Vec<ProjectionWrite>,
}

struct ProjectionMetadata {
    output_display_name: String,
    output_physical_name: String,
    source_physical_name: String,
    sql_type: String,
    field_type: String,
    rounding: String,
    currency: Option<String>,
    source_display_name: String,
}

struct LinkMetadata {
    display_name: String,
    version_column: String,
    target_schema: String,
    target_table: String,
    projections: Vec<ProjectionMetadata>,
}

pub(crate) async fn resolve_writes(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &HashMap<String, ProtoValue>,
    current_values: Option<&HashMap<String, String>>,
) -> Result<LinkWrites, Status> {
    let links = load_links(tx, table_definition_id).await?;
    if links.is_empty() {
        return Ok(LinkWrites {
            versions: Vec::new(),
            projections: Vec::new(),
        });
    }
    if let Some(output) = links
        .iter()
        .flat_map(|link| link.projections.iter())
        .find(|projection| data.contains_key(&projection.output_display_name))
    {
        return Err(Status::invalid_argument(format!(
            "Linked projection column '{}' is read-only",
            output.output_display_name
        )));
    }

    let mut versions = Vec::new();
    let mut projection_writes = Vec::new();
    for link in links {
        let Some(value) = data.get(&link.display_name) else { continue };
        let target_row_id = proto_i64(value, &link.display_name)?;
        let unchanged = target_row_id.is_some_and(|id| {
            current_values
                .and_then(|values| values.get(&link.display_name))
                .and_then(|value| value.parse::<i64>().ok())
                == Some(id)
        });
        if unchanged {
            continue;
        }

        let target_version = match target_row_id {
            Some(row_id) => {
                let selections = link
                    .projections
                    .iter()
                    .enumerate()
                    .map(|(index, projection)| {
                        format!(
                            "{}::TEXT AS {}",
                            quote(&projection.source_physical_name),
                            quote(&format!("projection_{index}")),
                        )
                    })
                    .collect::<Vec<_>>();
                let projection_clause = (!selections.is_empty())
                    .then(|| format!(", {}", selections.join(", ")))
                    .unwrap_or_default();
                let sql = format!(
                    "SELECT version{projection_clause} FROM {}.{} \
                     WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
                    quote(&link.target_schema),
                    quote(&link.target_table),
                );
                let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(row_id)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(|error| crate::error::internal(format!(
                        "Failed to load linked row values: {error}"
                    )))?
                    .ok_or_else(|| Status::invalid_argument(format!(
                        "Link '{}' points to a missing row",
                        link.display_name
                    )))?;
                for (index, projection) in link.projections.into_iter().enumerate() {
                    projection_writes.push(ProjectionWrite {
                        output_physical_name: projection.output_physical_name,
                        sql_type: projection.sql_type,
                        value: row
                            .try_get(format!("projection_{index}").as_str())
                            .map_err(row_error)?,
                    });
                }
                Some(row.try_get("version").map_err(row_error)?)
            }
            None => {
                projection_writes.extend(link.projections.into_iter().map(|projection| {
                    ProjectionWrite {
                        output_physical_name: projection.output_physical_name,
                        sql_type: projection.sql_type,
                        value: None,
                    }
                }));
                None
            }
        };
        versions.push((link.version_column, target_version));
    }

    Ok(LinkWrites {
        versions,
        projections: projection_writes,
    })
}

/// Removes linked-projection values supplied by an import after checking that
/// each is the value the selected target row would project. Ordinary writes
/// never call this function and continue to reject projection columns as
/// read-only.
pub(crate) async fn verify_import_assertions(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &mut HashMap<String, ProtoValue>,
) -> Result<(), Status> {
    let links = load_links(tx, table_definition_id).await?;
    for link in links {
        let assertions = link
            .projections
            .into_iter()
            .filter_map(|projection| {
                data.remove(&projection.output_display_name)
                    .map(|value| (projection, value))
            })
            .collect::<Vec<_>>();
        if assertions.is_empty() {
            continue;
        }

        let target_row_id = data
            .get(&link.display_name)
            .ok_or_else(|| Status::invalid_argument(format!(
                "Projection verification requires link '{}'",
                link.display_name
            )))
            .and_then(|value| proto_i64(value, &link.display_name))?;
        let expected = match target_row_id {
            Some(row_id) => {
                let selections = assertions
                    .iter()
                    .enumerate()
                    .map(|(index, (projection, _))| {
                        format!(
                            "{}::TEXT AS {}",
                            quote(&projection.source_physical_name),
                            quote(&format!("assertion_{index}")),
                        )
                    })
                    .collect::<Vec<_>>();
                let sql = format!(
                    // Keep the verified source values unchanged until the
                    // normal projection write below has copied them.
                    "SELECT {} FROM {}.{} WHERE id = $1 AND deleted = FALSE FOR NO KEY UPDATE",
                    selections.join(", "),
                    quote(&link.target_schema),
                    quote(&link.target_table),
                );
                let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(row_id)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(|error| crate::error::internal(format!(
                        "Failed to verify linked projection values: {error}"
                    )))?
                    .ok_or_else(|| Status::invalid_argument(format!(
                        "Link '{}' points to a missing row",
                        link.display_name
                    )))?;
                assertions
                    .iter()
                    .enumerate()
                    .map(|(index, _)| {
                        row.try_get(format!("assertion_{index}").as_str())
                            .map_err(row_error)
                    })
                    .collect::<Result<Vec<Option<String>>, _>>()?
            }
            None => vec![None; assertions.len()],
        };

        for ((projection, supplied), expected) in assertions.into_iter().zip(expected) {
            let supplied = proto_text(&supplied, &projection.output_display_name)?;
            let expected = expected.unwrap_or_default();
            let mapping = crate::catalog::column_mapping::TableColumnMapping {
                id: 0,
                ordinal: 0,
                physical_name: projection.output_physical_name,
                display_name: projection.output_display_name.clone(),
                field_type: projection.field_type,
                rounding: projection.rounding,
                currency: projection.currency,
                generated_from_physical_column: None,
                generated_role: None,
            };
            if !values_match(
                &supplied,
                &expected,
                &projection.sql_type,
                &mapping,
                ComparedValueSource::Request,
            )? {
                return Err(Status::invalid_argument(format!(
                    "Imported value for projection '{}' does not match '{}.{}' through link '{}': expected '{}', received '{}'",
                    projection.output_display_name,
                    link.target_table,
                    projection.source_display_name,
                    link.display_name,
                    expected,
                    supplied,
                )));
            }
        }
    }
    Ok(())
}

async fn load_links(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
) -> Result<Vec<LinkMetadata>, Status> {
    let rows = sqlx::query(
        r#"SELECT link.column_id, link.version_column_name,
                  link_column.display_name AS link_name,
                  target.table_name AS target_table,
                  target_schema.name AS target_schema,
                  output.display_name AS output_display,
                  output.physical_name AS output_physical,
                  output.field_type AS output_field_type,
                  output.rounding AS output_rounding,
                  output.currency AS output_currency,
                  source_column.physical_name AS source_physical,
                  source_column.display_name AS source_display
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           LEFT JOIN table_definition_link_projections projection
             ON projection.link_column_id = link.column_id
           LEFT JOIN table_definition_columns output
             ON output.id = projection.output_column_id
           LEFT JOIN table_definition_columns source_column
             ON source_column.id = projection.source_column_id
           WHERE link.source_table_id = $1
           ORDER BY link.column_id, output.ordinal"#,
    )
    .bind(table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!(
        "Failed to load link and projection definitions: {error}"
    )))?;

    let mut links = Vec::<LinkMetadata>::new();
    let mut current_link_id = None;
    for row in rows {
        let link_id: i64 = row.try_get("column_id").map_err(row_error)?;
        if current_link_id != Some(link_id) {
            links.push(LinkMetadata {
                display_name: row.try_get("link_name").map_err(row_error)?,
                version_column: row.try_get("version_column_name").map_err(row_error)?,
                target_schema: row.try_get("target_schema").map_err(row_error)?,
                target_table: row.try_get("target_table").map_err(row_error)?,
                projections: Vec::new(),
            });
            current_link_id = Some(link_id);
        }
        let output_display: Option<String> = row.try_get("output_display").map_err(row_error)?;
        if let Some(output_display_name) = output_display {
            let field_type: String = row.try_get("output_field_type").map_err(row_error)?;
            links.last_mut().expect("link was just inserted").projections.push(
                ProjectionMetadata {
                    output_display_name,
                    output_physical_name: row.try_get("output_physical").map_err(row_error)?,
                    source_physical_name: row.try_get("source_physical").map_err(row_error)?,
                    sql_type: map_field_type(&field_type)?,
                    field_type,
                    rounding: row.try_get("output_rounding").map_err(row_error)?,
                    currency: row.try_get("output_currency").map_err(row_error)?,
                    source_display_name: row.try_get("source_display").map_err(row_error)?,
                },
            );
        }
    }
    Ok(links)
}

fn proto_text(value: &ProtoValue, column: &str) -> Result<String, Status> {
    match &value.kind {
        Some(Kind::StringValue(value)) => Ok(value.clone()),
        Some(Kind::NumberValue(value)) if value.is_finite() => Ok(value.to_string()),
        Some(Kind::BoolValue(value)) => Ok(value.to_string()),
        Some(Kind::NullValue(_)) | None => Ok(String::new()),
        _ => Err(Status::invalid_argument(format!(
            "Unsupported import verification value for column '{column}'"
        ))),
    }
}

fn proto_i64(value: &ProtoValue, column: &str) -> Result<Option<i64>, Status> {
    match &value.kind {
        Some(Kind::NullValue(_)) | None => Ok(None),
        Some(Kind::NumberValue(value))
            if value.is_finite()
                && value.fract() == 0.0
                && value.abs() <= 9_007_199_254_740_991.0 =>
        {
            Ok(Some(*value as i64))
        }
        Some(Kind::StringValue(value)) if value.is_empty() => Ok(None),
        Some(Kind::StringValue(value)) => value.parse::<i64>().map(Some).map_err(|_| {
            Status::invalid_argument(format!("Link '{column}' must contain a row id"))
        }),
        _ => Err(Status::invalid_argument(format!(
            "Link '{column}' must contain a row id"
        ))),
    }
}

pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid link projection metadata: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(kind: Kind) -> ProtoValue {
        ProtoValue { kind: Some(kind) }
    }

    #[test]
    fn link_row_ids_reject_inexact_or_non_finite_numbers() {
        assert_eq!(
            proto_i64(&value(Kind::NumberValue(42.0)), "customer").unwrap(),
            Some(42)
        );
        for number in [9_007_199_254_740_992.0, f64::NAN, f64::INFINITY, 1.5] {
            assert!(
                proto_i64(&value(Kind::NumberValue(number)), "customer").is_err(),
                "unexpectedly accepted {number}"
            );
        }
    }

    #[test]
    fn link_row_ids_accept_the_full_i64_range_as_strings() {
        assert_eq!(
            proto_i64(
                &value(Kind::StringValue(i64::MAX.to_string())),
                "customer",
            )
            .unwrap(),
            Some(i64::MAX)
        );
        assert!(
            proto_i64(
                &value(Kind::StringValue("9223372036854775808".to_string())),
                "customer",
            )
            .is_err()
        );
    }

    #[test]
    fn only_an_empty_link_clears_it_and_whitespace_is_rejected() {
        assert_eq!(
            proto_i64(&value(Kind::StringValue(String::new())), "customer").unwrap(),
            None
        );
        for raw in [" ", "  ", "\t", " 42", "42 "] {
            assert!(
                proto_i64(&value(Kind::StringValue(raw.to_string())), "customer").is_err(),
                "unexpectedly accepted {raw:?}"
            );
        }
    }
}
