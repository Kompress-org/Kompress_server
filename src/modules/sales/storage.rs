use common::field_type::FieldType;
pub(super) use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use common::proto::komp_ac::sales::DocumentKind;
use sqlx::{PgConnection, Row};
use tonic::Status;

/// A live Sales binding and its line links, identified by catalog IDs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Binding {
    pub id: i64,
    pub table_id: i64,
    pub kind: DocumentKind,
    pub state_column_id: i64,
    pub customer_column_id: i64,
    pub total_column_id: i64,
    pub line_link_column_ids: Vec<i64>,
}

pub(super) async fn bindings(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<Binding>, Status> {
    load(connection, schema, None).await
}

pub(super) async fn binding(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<Binding, Status> {
    load(connection, schema, Some(id))
        .await?
        .pop()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-f0bdc15e2b40"))
}

async fn load(
    connection: &mut PgConnection,
    schema: i64,
    id: Option<i64>,
) -> Result<Vec<Binding>, Status> {
    let rows = sqlx::query(
        "SELECT b.id, b.table_id, b.kind, b.state_column_id, b.customer_column_id, b.total_column_id,
                ARRAY(SELECT l.link_column_id FROM sales_line_bindings l WHERE l.binding_id = b.id AND NOT l.deleted ORDER BY l.link_column_id) AS links
         FROM sales_bindings b WHERE b.schema_id = $1 AND NOT b.deleted AND ($2::BIGINT IS NULL OR b.id = $2) ORDER BY b.table_id")
        .bind(schema).bind(id).fetch_all(connection).await.map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(Binding {
                id: row.try_get("id").map_err(crate::error::internal)?,
                table_id: row.try_get("table_id").map_err(crate::error::internal)?,
                kind: super::model::kind(
                    &row.try_get::<String, _>("kind")
                        .map_err(crate::error::internal)?,
                )?,
                state_column_id: row
                    .try_get("state_column_id")
                    .map_err(crate::error::internal)?,
                customer_column_id: row
                    .try_get("customer_column_id")
                    .map_err(crate::error::internal)?,
                total_column_id: row
                    .try_get("total_column_id")
                    .map_err(crate::error::internal)?,
                line_link_column_ids: row.try_get("links").map_err(crate::error::internal)?,
            })
        })
        .collect()
}

pub(super) async fn ordinary(
    connection: &mut PgConnection,
    schema: i64,
    table: i64,
) -> Result<crate::catalog::shared::table_source::TableSource, Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table).await?;
    let dynamic: bool =
        sqlx::query_scalar("SELECT table_kind = 'dynamic' FROM table_definitions WHERE id = $1")
            .bind(table)
            .fetch_one(connection)
            .await
            .map_err(crate::error::internal)?;
    if source.schema_id != schema || source.storage.is_some() || !dynamic {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3b40ab206a3a",
        ));
    }
    Ok(source)
}

pub(super) async fn column(
    connection: &mut PgConnection,
    id: i64,
) -> Result<(i64, String, FieldType), Status> {
    let (table, physical, kind): (i64, String, String) = sqlx::query_as("SELECT table_definition_id, physical_name, field_type FROM table_definition_columns WHERE id = $1")
        .bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-06e7531e3a1e"))?;
    Ok((table, physical, crate::table_definition::models::parse_field_type(&kind)?))
}

pub(super) async fn business_columns(
    connection: &mut PgConnection,
    table: i64,
    customer: i64,
    total: i64,
) -> Result<(String, String), Status> {
    let (owner, customer_name, _) = column(connection, customer).await?;
    let customer_link: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definition_links WHERE column_id = $1)",
    )
    .bind(customer)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if owner != table || !customer_link {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-72a7e6cdf91d",
        ));
    }
    let config: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2",
    )
    .bind(table)
    .bind(&customer_name)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let required = config
        .map(|config| {
            crate::table_validation::config::deserialize_field_validation(
                customer_name.clone(),
                config,
            )
        })
        .transpose()
        .map_err(crate::error::internal)?
        .is_some_and(|validation| validation.required);
    if !required {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-8ed43af3ce12",
        ));
    }
    let (owner, total_name, field_type) = column(connection, total).await?;
    if owner != table || !field_type.is_money() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c9bd246a941b",
        ));
    }
    let currency: Option<String> =
        sqlx::query_scalar("SELECT currency FROM table_definition_columns WHERE id = $1")
            .bind(total)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    crate::column_types::money::require_iso_currency_code(currency.as_deref().unwrap_or_default())
        .map_err(Status::invalid_argument)?;
    Ok((customer_name, total_name))
}

// Configuration changes take table locks before inspecting data. Record writes
// and configuration therefore cannot race, including through another server.
// Every configuration write validates the whole binding it leaves behind.
pub(super) async fn validate_binding(
    connection: &mut PgConnection,
    schema: i64,
    binding: &Binding,
    workflow_changed: bool,
) -> Result<(), Status> {
    let table = binding.table_id;
    let columns = [
        binding.state_column_id,
        binding.customer_column_id,
        binding.total_column_id,
    ];
    if std::collections::HashSet::from(columns).len() != 3 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0aed7a92b2d3",
        ));
    }
    let source = ordinary(connection, schema, table).await?;
    let (owner, state, field_type) = column(connection, binding.state_column_id).await?;
    if owner != table || field_type != FieldType::Text {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-37c16b701fde",
        ));
    }
    let is_line: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sales_line_bindings l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE l.schema_id = $1 AND NOT l.deleted AND c.table_definition_id = $2)")
        .bind(schema).bind(table).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if is_line {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ab1f7080a84a",
        ));
    }
    let mut lines = Vec::new();
    for &link in &binding.line_link_column_ids {
        let (line_table, physical, _) = column(connection, link).await?;
        let line_source = ordinary(connection, schema, line_table).await?;
        if line_table == table {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7453f1de2747",
            ));
        }
        let target: Option<i64> = sqlx::query_scalar(
            "SELECT linked_table_id FROM table_definition_links WHERE column_id = $1",
        )
        .bind(link)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if target != Some(table) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-87c2c02dd68f",
            ));
        }
        // A line table belongs to one binding through one parent link.
        let owners: Vec<i64> = sqlx::query_scalar(
            "SELECT l.binding_id FROM sales_line_bindings l JOIN table_definition_columns c ON c.id = l.link_column_id
             WHERE l.schema_id = $1 AND NOT l.deleted AND c.table_definition_id = $2 AND l.link_column_id <> $3")
            .bind(schema).bind(line_table).bind(link).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        if owners.contains(&binding.id) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7453f1de2747",
            ));
        }
        let document: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM sales_bindings WHERE schema_id = $1 AND table_id = $2 AND NOT deleted)",
        )
        .bind(schema)
        .bind(line_table)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if document || !owners.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f60085689e73",
            ));
        }
        lines.push((line_table, physical, line_source));
    }
    // Line writers lock their line table before their document row, so lines
    // are locked first and the document table last.
    let mut tables: Vec<i64> = lines.iter().map(|(id, _, _)| *id).collect();
    tables.sort_unstable();
    tables.push(table);
    for id in tables {
        sqlx::query("SELECT id FROM table_definitions WHERE id = $1 FOR UPDATE")
            .bind(id)
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let locked = ordinary(connection, schema, id).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
            locked.physical_relation()
        )))
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    }
    let (customer, total) = business_columns(
        connection,
        table,
        binding.customer_column_id,
        binding.total_column_id,
    )
    .await?;
    let incomplete: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE deleted = FALSE AND ({} IS NULL OR {} IS NULL))",
        source.physical_relation(),
        quote(&customer),
        quote(&total)
    )))
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if incomplete {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-8422a2a5a63a",
        ));
    }
    // Binding existing data is explicit, but cannot retroactively claim already
    // agreed documents. The user must first resolve those records themselves.
    if workflow_changed {
        let states: Vec<Option<String>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT {} FROM {}",
            quote(&state),
            source.physical_relation()
        )))
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if states.iter().any(|value| value.as_deref() != Some("draft")) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d2893c684b24",
            ));
        }
    }
    for (_, physical, lines) in &lines {
        let invalid: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} line LEFT JOIN {} document ON document.id = line.{} WHERE line.deleted = FALSE AND (document.id IS NULL OR document.deleted = TRUE))",
            lines.physical_relation(), source.physical_relation(), quote(physical))))
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if invalid {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-b6a1113cd757",
            ));
        }
    }
    Ok(())
}

/// Stores a binding without catalog processing; callers validate the result.
pub(super) async fn insert(
    connection: &mut PgConnection,
    schema: i64,
    name: &str,
    binding: &Binding,
) -> Result<i64, Status> {
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO sales_bindings (schema_id, name, table_id, kind, state_column_id, customer_column_id, total_column_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id")
        .bind(schema).bind(name).bind(binding.table_id).bind(super::model::stored_kind(binding.kind)?)
        .bind(binding.state_column_id).bind(binding.customer_column_id).bind(binding.total_column_id)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    for link in &binding.line_link_column_ids {
        sqlx::query("INSERT INTO sales_line_bindings (schema_id, binding_id, link_column_id) VALUES ($1, $2, $3)")
            .bind(schema).bind(id).bind(link).execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    Ok(id)
}
