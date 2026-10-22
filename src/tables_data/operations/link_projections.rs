use common::field_type::FieldType;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::{money_from_strings, money_text};
pub(crate) use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::column_types::temporal::{
    InstantText, SqlxTemporalValue, TemporalType, add_null_for_sqlx, read_for_sqlx,
    read_temporal_text,
};
use prost_types::{Value as ProtoValue, value::Kind};
use sqlx::{Arguments, Postgres, Row, Transaction};
use std::collections::HashMap;
use tonic::Status;

use crate::table_definition::models::field_type_sql;

#[derive(Debug)]
pub(crate) struct ProjectionWrite {
    pub(crate) output_physical_name: String,
    pub(crate) sql_type: String,
    /// The source's stored spelling, which is what gets written.
    pub(crate) value: Option<String>,
    /// The value as the row's other values are spelled: money padded to its
    /// currency. Validation, scripts and import checks read this.
    pub(crate) text: Option<String>,
    temporal_type: Option<TemporalType>,
    temporal_value: Option<SqlxTemporalValue>,
}

impl ProjectionWrite {
    pub(crate) fn add_to(&self, arguments: &mut sqlx::postgres::PgArguments) -> Result<(), Status> {
        match (self.temporal_type, &self.temporal_value) {
            (Some(_), Some(value)) => value.clone().add_to(arguments),
            (Some(kind), None) => add_null_for_sqlx(arguments, kind),
            (None, _) => arguments.add(self.value.clone()),
        }
        .map_err(crate::error::internal)
    }
}

pub(crate) struct LinkWrites {
    pub(crate) versions: Vec<(String, Option<i64>)>,
    pub(crate) projections: Vec<ProjectionWrite>,
}

pub(crate) fn validation_values(projections: &[ProjectionWrite]) -> HashMap<String, ProtoValue> {
    projections
        .iter()
        .map(|projection| {
            (
                projection.output_physical_name.clone(),
                ProtoValue {
                    kind: Some(match &projection.text {
                        Some(value) => Kind::StringValue(value.clone()),
                        None => Kind::NullValue(0),
                    }),
                },
            )
        })
        .collect()
}

struct ProjectionMetadata {
    output_physical_name: String,
    source_physical_name: String,
    sql_type: String,
    field_type: FieldType,
    currency: Option<String>,
    source_display_name: String,
    temporal_type: Option<TemporalType>,
    source_version_column: Option<String>,
    output_version_column: Option<String>,
}

impl ProjectionMetadata {
    /// A projected value spelled like the row's other values: money is padded
    /// to its currency (`10.5` EUR is `10.50`), everything else is unchanged.
    fn row_text(&self, value: String) -> Result<String, Status> {
        if !self.field_type.is_money() {
            return Ok(value);
        }
        let currency = self.currency.as_deref().ok_or_else(|| {
            crate::error::internal(format!(
                "MONEY column '{}' is missing its currency",
                self.output_physical_name
            ))
        })?;
        money_from_strings(currency, &value)
            .map(|money| money_text(&money))
            .map_err(Status::invalid_argument)
    }
}

struct LinkMetadata {
    display_name: String,
    physical_name: String,
    version_column: String,
    target_table: String,
    target_table_id: i64,
    projections: Vec<ProjectionMetadata>,
}

pub(crate) async fn reject_user_writes(
    pool: &sqlx::PgPool,
    table_definition_id: i64,
    data: &PhysicalRow<ProtoValue>,
) -> Result<(), Status> {
    let supplied = data.keys().map(String::as_str).collect::<Vec<_>>();
    let output = sqlx::query_scalar::<_, String>(
        r#"SELECT output.display_name FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           WHERE output.table_definition_id = $1 AND output.physical_name = ANY($2) LIMIT 1"#,
    )
    .bind(table_definition_id)
    .bind(supplied)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to inspect linked value writes: {error}"))
    })?;
    if let Some(output) = output {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4cd5edf2259e",
            &[("v0", format!("{}", output))],
        ));
    }
    Ok(())
}

pub(crate) async fn resolve_writes(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &PhysicalRow<ProtoValue>,
    current_values: Option<&PhysicalRow<String>>,
) -> Result<LinkWrites, Status> {
    resolve_writes_with_versions(
        tx,
        table_definition_id,
        data,
        current_values,
        &HashMap::new(),
    )
    .await
}

pub(crate) fn extract_accepted_versions(
    data: &mut PhysicalRow<ProtoValue>,
    columns: &[crate::table_definition::models::ColumnDeclaration],
) -> Result<HashMap<String, i64>, Status> {
    let mut accepted = HashMap::new();
    for column in columns {
        if column.field_type.link_target().is_none() {
            continue;
        }
        let Some(value) = data.get_mut(&column.name) else {
            continue;
        };
        let Some(Kind::StructValue(selection)) = &value.kind else {
            continue;
        };
        if selection.fields.len() != 2
            || !selection.fields.contains_key("id")
            || !selection.fields.contains_key("version")
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-5c38f2d59ff4",
                &[("v0", format!("{}", column.name))],
            ));
        }
        let id = proto_i64(&selection.fields["id"], &column.name)?
            .filter(|id| *id > 0)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-7234fe50c5a9")
            })?;
        let version = proto_i64(&selection.fields["version"], &column.name)?
            .filter(|version| *version > 0)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-2ff1a09db7ad")
            })?;
        accepted.insert(column.name.clone(), version);
        value.kind = Some(Kind::StringValue(id.to_string()));
    }
    Ok(accepted)
}

pub(crate) async fn resolve_writes_with_versions(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &PhysicalRow<ProtoValue>,
    current_values: Option<&PhysicalRow<String>>,
    accepted_versions: &HashMap<String, i64>,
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
        .find(|projection| data.contains_key(&projection.output_physical_name))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4cd5edf2259e",
            &[("v0", format!("{}", output.output_physical_name))],
        ));
    }

    let mut versions = HashMap::new();
    let mut projection_writes = Vec::new();
    let mut effective_data = data.clone();
    let mut inherited_versions = HashMap::<String, Option<i64>>::new();
    let mut pending = links;
    while let Some(index) = pending
        .iter()
        .position(|link| effective_data.contains_key(&link.physical_name))
    {
        let link = pending.remove(index);
        let value = &effective_data[&link.physical_name];
        let target_row_id = proto_i64(value, &link.display_name)?;
        let unchanged = target_row_id.is_some_and(|id| {
            current_values
                .and_then(|values| values.get(&link.physical_name))
                .and_then(|value| value.parse::<i64>().ok())
                == Some(id)
        });
        if unchanged
            && !accepted_versions.contains_key(&link.physical_name)
            && !inherited_versions.contains_key(&link.physical_name)
        {
            continue;
        }

        let target_version = match target_row_id {
            Some(row_id) => {
                let source =
                    crate::catalog::shared::table_source::load(&mut **tx, link.target_table_id)
                        .await?;
                let history = source.history()
                    == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions;
                let inherited = inherited_versions
                    .get(&link.physical_name)
                    .copied()
                    .flatten();
                if !history && inherited.is_some_and(|version| version != 1) {
                    return Err(crate::i18n::status(
                        tonic::Code::NotFound,
                        "server-b50bea491765",
                    ));
                }
                if inherited_versions.contains_key(&link.physical_name) && inherited.is_none() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-4550169bbb78",
                        &[("v0", format!("{}", link.display_name))],
                    ));
                }
                let source_value = |column: &str| {
                    let cast = if source.storage.as_ref().is_some_and(|storage| {
                        storage.columns.iter().any(|spec| {
                            spec.physical_name == column && spec.column_type.text_representation()
                        })
                    }) {
                        "::TEXT"
                    } else {
                        ""
                    };
                    let column = quote(column);
                    if inherited.is_some() && history {
                        format!(
                            "CASE WHEN source_row.version = $2 THEN source_row.{column} ELSE archived_row.{column}{cast} END"
                        )
                    } else {
                        format!("source_row.{column}")
                    }
                };
                let selections = link
                    .projections
                    .iter()
                    .enumerate()
                    .flat_map(|(index, projection)| {
                        let source_expression = source_value(&projection.source_physical_name);
                        let expression = if projection.temporal_type.is_some() {
                            source_expression
                        } else {
                            format!("({source_expression})::TEXT")
                        };
                        let mut selections = vec![format!(
                            "{expression} AS {}",
                            quote(&format!("projection_{index}"))
                        )];
                        if let Some(version) = &projection.source_version_column {
                            selections.push(format!(
                                "{} AS {}",
                                source_value(version),
                                quote(&format!("projection_version_{index}"))
                            ));
                        }
                        selections
                    })
                    .collect::<Vec<_>>();
                let projection_clause = (!selections.is_empty())
                    .then(|| format!(", {}", selections.join(", ")))
                    .unwrap_or_default();
                let lock = if link.projections.is_empty()
                    && !accepted_versions.contains_key(&link.physical_name)
                {
                    "FOR KEY SHARE"
                } else {
                    "FOR SHARE"
                };
                let qualified = source.read_sql();
                let physical = source.physical_relation();
                let sql = if inherited.is_some() && history {
                    format!(
                        "SELECT $2::BIGINT AS version{projection_clause} FROM {qualified} source_row \
                        LEFT JOIN table_row_archives archive_row ON archive_row.table_definition_id = {} \
                        AND archive_row.source_row_id = source_row.id AND archive_row.version_number = $2 \
                        LEFT JOIN LATERAL jsonb_populate_record(NULL::{physical}, archive_row.snapshot) archived_row \
                        ON archive_row.id IS NOT NULL WHERE source_row.id = $1 \
                        AND (source_row.version = $2 OR archive_row.id IS NOT NULL) {lock} OF source_row",
                        link.target_table_id
                    )
                } else {
                    format!(
                        "SELECT source_row.version{projection_clause} FROM {qualified} source_row \
                        WHERE source_row.id = $1 AND source_row.deleted = FALSE {lock} OF source_row"
                    )
                };
                let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_id);
                if let Some(version) = inherited.filter(|_| history) {
                    query = query.bind(version);
                }
                let row = query
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!("Failed to load linked row values: {error}"))
                    })?
                    .ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-3d3732f04ebb",
                            &[("v0", format!("{}", link.display_name))],
                        )
                    })?;
                let version: i64 = row.try_get("version").map_err(row_error)?;
                if accepted_versions
                    .get(&link.physical_name)
                    .is_some_and(|expected| *expected != version)
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-3dca6f49fc22",
                        &[("v0", format!("{}", link.display_name))],
                    ));
                }
                for (index, mut projection) in link.projections.into_iter().enumerate() {
                    if let Some(output_version) = projection.output_version_column.take() {
                        let version = row
                            .try_get(format!("projection_version_{index}").as_str())
                            .map_err(row_error)?;
                        versions.insert(output_version, version);
                        inherited_versions.insert(projection.output_physical_name.clone(), version);
                    }
                    let alias = format!("projection_{index}");
                    let (value, temporal_value) = if let Some(kind) = projection.temporal_type {
                        let native = read_for_sqlx(&row, &alias, kind)?;
                        let text = native
                            .as_ref()
                            .map(|_| read_temporal_text(&row, &alias, kind, InstantText::Canonical))
                            .transpose()?;
                        (text, native)
                    } else {
                        (
                            row.try_get::<Option<String>, _>(alias.as_str())
                                .map_err(row_error)?,
                            None,
                        )
                    };
                    let text = value
                        .clone()
                        .map(|value| projection.row_text(value))
                        .transpose()?;
                    effective_data.insert(
                        projection.output_physical_name.clone(),
                        ProtoValue {
                            kind: Some(
                                text
                                    .clone()
                                    .map(Kind::StringValue)
                                    .unwrap_or(Kind::NullValue(0)),
                            ),
                        },
                    );
                    projection_writes.push(ProjectionWrite {
                        output_physical_name: projection.output_physical_name,
                        sql_type: projection.sql_type,
                        value,
                        text,
                        temporal_type: projection.temporal_type,
                        temporal_value,
                    });
                }
                Some(version)
            }
            None => {
                projection_writes.extend(link.projections.into_iter().map(|projection| {
                    if let Some(output_version) = projection.output_version_column {
                        versions.insert(output_version, None);
                        inherited_versions.insert(projection.output_physical_name.clone(), None);
                    }
                    effective_data.insert(
                        projection.output_physical_name.clone(),
                        ProtoValue {
                            kind: Some(Kind::NullValue(0)),
                        },
                    );
                    ProjectionWrite {
                        output_physical_name: projection.output_physical_name,
                        sql_type: projection.sql_type,
                        value: None,
                        text: None,
                        temporal_type: projection.temporal_type,
                        temporal_value: None,
                    }
                }));
                None
            }
        };
        versions.insert(link.version_column, target_version);
    }

    Ok(LinkWrites {
        versions: versions.into_iter().collect(),
        projections: projection_writes,
    })
}

/// Removes linked-projection values supplied by an import after checking that
/// each exactly matches the text of the value the selected target row would
/// project; money is compared padded, so `10.5` matches `10.50` EUR. Ordinary writes never call this function and continue to
/// reject projection columns as read-only.
pub(crate) struct ImportAssertions(Vec<(ProjectionMetadata, ProtoValue, String, String)>);

pub(crate) async fn take_import_assertions(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &mut PhysicalRow<ProtoValue>,
) -> Result<ImportAssertions, Status> {
    let links = load_links(tx, table_definition_id).await?;
    let mut asserted = Vec::new();
    for link in links {
        for projection in link.projections {
            if let Some(value) = data.remove(&projection.output_physical_name) {
                asserted.push((
                    projection,
                    value,
                    link.target_table.clone(),
                    link.physical_name.clone(),
                ));
            }
        }
    }
    Ok(ImportAssertions(asserted))
}

pub(crate) async fn verify_import_assertions(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &PhysicalRow<ProtoValue>,
    assertions: ImportAssertions,
) -> Result<(), Status> {
    let ImportAssertions(asserted) = assertions;
    if asserted.is_empty() {
        return Ok(());
    }
    let expected = resolve_writes(tx, table_definition_id, data, None)
        .await?
        .projections
        .into_iter()
        .map(|projection| (projection.output_physical_name, projection.text))
        .collect::<HashMap<_, _>>();
    for (projection, supplied, target_table, link_name) in asserted {
        let expected = expected
            .get(&projection.output_physical_name)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-93c20c8fcc07",
                    &[("v0", format!("{}", link_name))],
                )
            })?;
        let supplied = proto_text(&supplied, &projection.output_physical_name)?
            .map(|value| projection.row_text(value.clone()).unwrap_or(value));
        if &supplied != expected {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-8e201d28eb67",
                &[
                    ("v0", format!("{}", projection.output_physical_name)),
                    ("v1", format!("{}", target_table)),
                    ("v2", format!("{}", projection.source_display_name)),
                    ("v3", format!("{}", link_name)),
                    ("v4", format!("{}", expected.as_deref().unwrap_or("NULL"))),
                    ("v5", format!("{}", supplied.as_deref().unwrap_or("NULL"))),
                ],
            ));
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
                  link_column.physical_name AS link_name, link_column.display_name AS link_display_name,
                  target.table_name AS target_table, target.id AS target_table_id,
                  output.display_name AS output_display,
                  output.physical_name AS output_physical,
                  output.field_type AS output_field_type, output.currency AS output_currency,
                  source_column.physical_name AS source_physical,
                  source_column.display_name AS source_display,
                  source_link.version_column_name AS source_version_column,
                  output_link.version_column_name AS output_version_column
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           LEFT JOIN table_definition_link_projections projection
             ON projection.link_column_id = link.column_id
           LEFT JOIN table_definition_columns output
             ON output.id = projection.output_column_id
           LEFT JOIN table_definition_columns source_column
             ON source_column.id = projection.source_column_id
           LEFT JOIN table_definition_links source_link ON source_link.column_id = source_column.id
           LEFT JOIN table_definition_links output_link ON output_link.column_id = output.id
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
                physical_name: row.try_get("link_name").map_err(row_error)?,
                display_name: row.try_get("link_display_name").map_err(row_error)?,
                version_column: row.try_get("version_column_name").map_err(row_error)?,
                target_table: row.try_get("target_table").map_err(row_error)?,
                target_table_id: row.try_get("target_table_id").map_err(row_error)?,
                projections: Vec::new(),
            });
            current_link_id = Some(link_id);
        }
        let output_display: Option<String> = row.try_get("output_display").map_err(row_error)?;
        if output_display.is_some() {
            let field_type = crate::table_definition::models::read_field_type(&row, "output_field_type").map_err(row_error)?;
            links
                .last_mut()
                .expect("link was just inserted")
                .projections
                .push(ProjectionMetadata {
                    output_physical_name: row.try_get("output_physical").map_err(row_error)?,
                    source_physical_name: row.try_get("source_physical").map_err(row_error)?,
                    sql_type: crate::table_definition::models::field_type_sql(&field_type).ok_or_else(|| crate::error::internal("Projection has a compound field type"))?,
                    temporal_type: TemporalType::try_from(&field_type).ok(),
                    currency: row.try_get("output_currency").map_err(row_error)?,
                    field_type,
                    source_display_name: row.try_get("source_display").map_err(row_error)?,
                    source_version_column: row
                        .try_get("source_version_column")
                        .map_err(row_error)?,
                    output_version_column: row
                        .try_get("output_version_column")
                        .map_err(row_error)?,
                });
        }
    }
    Ok(links)
}

fn proto_text(value: &ProtoValue, column: &str) -> Result<Option<String>, Status> {
    match &value.kind {
        Some(Kind::StringValue(value)) => Ok(Some(value.clone())),
        Some(Kind::NullValue(_)) | None => Ok(None),
        _ => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-1d7ab948a04d",
            &[("v0", format!("{}", column))],
        )),
    }
}

pub(crate) fn proto_i64(value: &ProtoValue, column: &str) -> Result<Option<i64>, Status> {
    match &value.kind {
        Some(Kind::NullValue(_)) | None => Ok(None),
        Some(Kind::StringValue(value)) if value.is_empty() => Ok(None),
        Some(kind) => super::integer_value::exact_bigint(kind)
            .map(Some)
            .map_err(|_| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-a6d843413672",
                    &[("v0", format!("{}", column))],
                )
            }),
    }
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
    fn explicit_link_selection_preserves_identity_and_checks_its_shape() {
        let columns = vec![crate::table_definition::models::ColumnDeclaration::new(
            "1", FieldType::Link("customers".into()),
        )];
        let selection = |fields| value(Kind::StructValue(prost_types::Struct { fields }));
        let mut data = PhysicalRow::from_storage(HashMap::from([(
            "1".into(),
            selection(
                [
                    ("id".into(), value(Kind::StringValue(i64::MAX.to_string()))),
                    ("version".into(), value(Kind::NumberValue(2.0))),
                ]
                .into(),
            ),
        )]));
        let accepted = extract_accepted_versions(&mut data, &columns).unwrap();
        assert_eq!(accepted["1"], 2);
        assert_eq!(proto_i64(&data["1"], "1").unwrap(), Some(i64::MAX));
        assert!(
            extract_accepted_versions(&mut data, &columns)
                .unwrap()
                .is_empty()
        );

        for fields in [
            [("id".into(), value(Kind::NumberValue(42.0)))].into(),
            [
                ("id".into(), value(Kind::NullValue(0))),
                ("version".into(), value(Kind::NumberValue(2.0))),
            ]
            .into(),
            [
                ("id".into(), value(Kind::NumberValue(42.0))),
                ("version".into(), value(Kind::NumberValue(0.0))),
            ]
            .into(),
            [
                ("id".into(), value(Kind::NumberValue(42.0))),
                ("version".into(), value(Kind::NumberValue(1.5))),
            ]
            .into(),
            [
                ("id".into(), value(Kind::NumberValue(42.0))),
                ("version".into(), value(Kind::NumberValue(2.0))),
                ("extra".into(), value(Kind::NullValue(0))),
            ]
            .into(),
        ] {
            let mut data =
                PhysicalRow::from_storage(HashMap::from([("1".into(), selection(fields))]));
            assert_eq!(
                extract_accepted_versions(&mut data, &columns)
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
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
            proto_i64(&value(Kind::StringValue(i64::MAX.to_string())), "customer",).unwrap(),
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

    #[sqlx::test(migrations = false)]
    async fn temporal_projections_ignore_database_display_settings(pool: sqlx::PgPool) {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SET LOCAL DateStyle TO 'SQL, DMY'")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SET LOCAL TIME ZONE 'Pacific/Honolulu'")
            .execute(&mut *tx)
            .await
            .unwrap();
        let original: jiff::Timestamp = "2026-03-29T03:30:00.123456+02:00".parse().unwrap();
        let calendar_date: jiff::civil::Date = "2024-02-29".parse().unwrap();
        let row = sqlx::query(
            "SELECT $1::DATE AS day, $2::TIMESTAMPTZ AS moment, NULL::TIMESTAMPTZ AS missing",
        )
        .bind(jiff_sqlx::Date::from(calendar_date))
        .bind(jiff_sqlx::Timestamp::from(original))
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let mut arguments = sqlx::postgres::PgArguments::default();
        for (name, kind) in [
            ("day", FieldType::Date),
            ("moment", FieldType::Instant(common::field_type::FieldPrecision::new(6).unwrap())),
            ("missing", FieldType::Instant(common::field_type::FieldPrecision::new(6).unwrap())),
        ] {
            let temporal_type = TemporalType::try_from(&kind).unwrap();
            let temporal_value = read_for_sqlx(&row, name, temporal_type).unwrap();
            let value = temporal_value.as_ref().map(|_| {
                read_temporal_text(&row, name, temporal_type, InstantText::Canonical).unwrap()
            });
            ProjectionWrite {
                output_physical_name: name.into(),
                sql_type: field_type_sql(&kind).unwrap(),
                text: value.clone(),
                value,
                temporal_type: Some(temporal_type),
                temporal_value,
            }
            .add_to(&mut arguments)
            .unwrap();
        }
        let copied = sqlx::query_with(
            "SELECT $1::DATE AS day, $2::TIMESTAMPTZ AS moment, $3::TIMESTAMPTZ AS missing",
            arguments,
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(
            copied.get::<jiff_sqlx::Date, _>("day").to_jiff(),
            calendar_date
        );
        assert_eq!(
            copied.get::<jiff_sqlx::Timestamp, _>("moment").to_jiff(),
            original
        );
        assert!(
            copied
                .get::<Option<jiff_sqlx::Timestamp>, _>("missing")
                .is_none()
        );
    }
}
