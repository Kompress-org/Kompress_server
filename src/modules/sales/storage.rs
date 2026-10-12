use common::proto::komp_ac::sales as api;
use sqlx::{PgConnection, Row};
use tonic::Status;

pub(super) fn quote(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}
pub(super) fn sql(profile: &str, query: &str) -> sqlx::AssertSqlSafe<String> {
    sqlx::AssertSqlSafe(query.replace("{sales}", &format!("{}.", quote(profile))))
}
pub(super) async fn scope(connection: &mut PgConnection, profile: &str) -> Result<i64, Status> {
    let schema =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *connection, profile)
            .await?;
    crate::capabilities::runtime::selection::require_enabled_on(connection, profile, super::ID)
        .await?;
    Ok(schema)
}
pub(super) async fn bindings(
    connection: &mut PgConnection,
    profile: &str,
) -> Result<Vec<api::Binding>, Status> {
    let rows = sqlx::query(sql(profile,
        "SELECT b.table_id, b.state_column_id, b.customer_column_id, b.total_column_id, b.kind, b.revision,
                ARRAY(SELECT l.link_column_id FROM {sales}sales_line_bindings l WHERE l.document_table_id = b.table_id ORDER BY l.link_column_id) AS links
         FROM {sales}sales_bindings b ORDER BY b.table_id"))
        .fetch_all(connection).await.map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(api::Binding {
                table_id: row
                    .try_get::<i64, _>("table_id")
                    .map_err(crate::error::internal)?
                    .to_string(),
                state_column_id: row
                    .try_get::<i64, _>("state_column_id")
                    .map_err(crate::error::internal)?
                    .to_string(),
                customer_column_id: row
                    .try_get::<Option<i64>, _>("customer_column_id")
                    .map_err(crate::error::internal)?
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
                total_column_id: row
                    .try_get::<Option<i64>, _>("total_column_id")
                    .map_err(crate::error::internal)?
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
                kind: row.try_get("kind").map_err(crate::error::internal)?,
                revision: row
                    .try_get::<i64, _>("revision")
                    .map_err(crate::error::internal)?
                    .to_string(),
                line_link_column_ids: row
                    .try_get::<Vec<i64>, _>("links")
                    .map_err(crate::error::internal)?
                    .into_iter()
                    .map(|id| id.to_string())
                    .collect(),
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
) -> Result<(i64, String, String), Status> {
    sqlx::query_as("SELECT table_definition_id, physical_name, field_type FROM table_definition_columns WHERE id = $1")
        .bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-06e7531e3a1e"))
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
    if owner != table || !field_type.eq_ignore_ascii_case("money") {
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
pub(super) async fn validate_binding(
    connection: &mut PgConnection,
    profile: &str,
    schema: i64,
    binding: &api::Binding,
) -> Result<(), Status> {
    let table = super::model::id(&binding.table_id)?;
    let state_id = super::model::id(&binding.state_column_id)?;
    let customer_id = super::model::id(&binding.customer_column_id)?;
    let total_id = super::model::id(&binding.total_column_id)?;
    if std::collections::HashSet::from([state_id, customer_id, total_id]).len() != 3 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0aed7a92b2d3",
        ));
    }
    let current = bindings(connection, profile)
        .await?
        .into_iter()
        .find(|old| old.table_id == binding.table_id);
    if let Some(current) = &current {
        if current.revision != binding.revision {
            return Err(crate::i18n::status(
                tonic::Code::Aborted,
                "server-9b50eedc6bbc",
            ));
        }
        let mut old_links = current.line_link_column_ids.clone();
        old_links.sort();
        let mut new_links = binding.line_link_column_ids.clone();
        new_links.sort();
        if current.state_column_id != binding.state_column_id
            || current.kind != binding.kind
            || old_links != new_links
            || (!current.customer_column_id.is_empty()
                && current.customer_column_id != binding.customer_column_id)
            || (!current.total_column_id.is_empty()
                && current.total_column_id != binding.total_column_id)
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-c17c553c63b2",
            ));
        }
    } else if binding.revision != "0" {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-50a893daecde",
        ));
    }
    super::model::kind(binding.kind)?;
    let source = ordinary(connection, schema, table).await?;
    let (owner, state, field_type) = column(connection, state_id).await?;
    if owner != table || !field_type.eq_ignore_ascii_case("text") {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-37c16b701fde",
        ));
    }
    let mut tables = std::collections::BTreeSet::from([table]);
    let mut links = std::collections::BTreeSet::new();
    for link in &binding.line_link_column_ids {
        let link = super::model::id(link)?;
        if !links.insert(link) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ea87b0d5880a",
            ));
        }
        let (line_table, _, _) = column(connection, link).await?;
        ordinary(connection, schema, line_table).await?;
        if line_table == table || !tables.insert(line_table) {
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
        let occupied: bool = sqlx::query_scalar(sql(profile,
            "SELECT EXISTS (SELECT 1 FROM {sales}sales_bindings WHERE table_id = $1)
                 OR EXISTS (SELECT 1 FROM {sales}sales_line_bindings b JOIN table_definition_columns c ON c.id = b.link_column_id WHERE c.table_definition_id = $1 AND b.document_table_id <> $2)"))
            .bind(line_table).bind(table).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if occupied {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f60085689e73",
            ));
        }
    }
    let is_line: bool = sqlx::query_scalar(sql(profile,
        "SELECT EXISTS (SELECT 1 FROM {sales}sales_line_bindings b JOIN table_definition_columns c ON c.id = b.link_column_id WHERE c.table_definition_id = $1)"))
        .bind(table).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if is_line {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ab1f7080a84a",
        ));
    }
    for id in tables {
        sqlx::query("SELECT id FROM table_definitions WHERE id = $1 FOR UPDATE")
            .bind(id)
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let source = ordinary(connection, schema, id).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
            source.physical_relation()
        )))
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    }
    let (customer, total) = business_columns(connection, table, customer_id, total_id).await?;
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
    let states: Vec<Option<String>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT {} FROM {}",
        quote(&state),
        source.physical_relation()
    )))
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if current.is_none() && states.iter().any(|value| value.as_deref() != Some("draft")) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-d2893c684b24",
        ));
    }
    for link in &binding.line_link_column_ids {
        let (line_table, physical, _) = column(connection, super::model::id(link)?).await?;
        let lines = ordinary(connection, schema, line_table).await?;
        let invalid: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} line LEFT JOIN {} document ON document.id = line.{} WHERE line.deleted = FALSE AND (document.id IS NULL OR document.deleted = TRUE))",
            lines.physical_relation(), source.physical_relation(), quote(&physical))))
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

pub(super) async fn save(
    connection: &mut PgConnection,
    profile: &str,
    binding: &api::Binding,
) -> Result<api::Binding, Status> {
    let table = super::model::id(&binding.table_id)?;
    if binding.revision != "0" {
        let revision: Option<i64> = sqlx::query_scalar(sql(profile,
            "UPDATE {sales}sales_bindings SET customer_column_id = $1, total_column_id = $2, revision = DEFAULT WHERE table_id = $3 AND revision = $4 RETURNING revision"))
            .bind(super::model::id(&binding.customer_column_id)?).bind(super::model::id(&binding.total_column_id)?)
            .bind(table).bind(super::model::id(&binding.revision)?).fetch_optional(connection).await.map_err(crate::error::internal)?;
        return revision
            .map(|revision| api::Binding {
                revision: revision.to_string(),
                ..binding.clone()
            })
            .ok_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-9b50eedc6bbc"));
    }
    let revision: i64 = sqlx::query_scalar(sql(profile,
        "INSERT INTO {sales}sales_bindings (table_id, state_column_id, kind, customer_column_id, total_column_id) VALUES ($1, $2, $3, $4, $5) RETURNING revision"))
        .bind(table).bind(super::model::id(&binding.state_column_id)?).bind(binding.kind)
        .bind(super::model::id(&binding.customer_column_id)?).bind(super::model::id(&binding.total_column_id)?)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    for link in &binding.line_link_column_ids {
        sqlx::query(sql(profile, "INSERT INTO {sales}sales_line_bindings (link_column_id, document_table_id) VALUES ($1, $2)"))
            .bind(super::model::id(link)?).bind(table).execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    Ok(api::Binding {
        revision: revision.to_string(),
        ..binding.clone()
    })
}
