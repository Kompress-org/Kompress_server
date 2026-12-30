use common::field_type::FieldType;
#[cfg(test)]
pub(super) use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::catalog::repo::columns::{self as column_repo, StoredColumn};
use crate::catalog::shared::typed_column::{
    self, ColumnMismatch, LinkColumn, MoneyColumn, ResolvedTable, RowVisibility, TextColumn,
};
use common::proto::kompress::sales::DocumentKind;
use sqlx::PgConnection;
use tonic::Status;

/// Validated customer and total columns of a Sales document table.
#[derive(Clone, Debug)]
pub(super) struct BusinessColumns {
    pub customer: LinkColumn,
    pub total: MoneyColumn,
}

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
    let rows = sqlx::query!(
        r#"SELECT b.id, b.table_id, b.kind, b.state_column_id, b.customer_column_id, b.total_column_id,
                ARRAY(SELECT l.link_column_id FROM sales_line_rules l WHERE l.binding_id = b.id AND NOT l.deleted ORDER BY l.link_column_id) AS "links!"
         FROM sales_rules b WHERE b.schema_id = $1 AND NOT b.deleted AND ($2::BIGINT IS NULL OR b.id = $2) ORDER BY b.table_id"#,
        schema, id)
        .fetch_all(connection).await.map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(Binding {
                id: row.id,
                table_id: row.table_id,
                kind: super::model::kind(&row.kind)?,
                state_column_id: row.state_column_id,
                customer_column_id: row.customer_column_id,
                total_column_id: row.total_column_id,
                line_link_column_ids: row.links,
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
        sqlx::query_scalar!(r#"SELECT table_kind = 'dynamic' AS "dynamic!" FROM table_definitions WHERE id = $1"#, table)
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

pub(super) async fn stored_column(
    connection: &mut PgConnection,
    id: i64,
) -> Result<StoredColumn, Status> {
    column_repo::by_id(connection, id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-06e7531e3a1e"))
}

pub(super) async fn column(
    connection: &mut PgConnection,
    id: i64,
) -> Result<(i64, String, FieldType), Status> {
    let column = stored_column(connection, id).await?;
    Ok((
        column.table_definition_id,
        column.physical_name,
        column.field_type,
    ))
}

pub(super) async fn state_column(
    connection: &mut PgConnection,
    table: i64,
    id: i64,
) -> Result<TextColumn, Status> {
    let meta = stored_column(connection, id).await?;
    TextColumn::resolve(&meta, table)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-37c16b701fde"))
}

pub(super) async fn line_link_column(
    connection: &mut PgConnection,
    line_table: i64,
    document_table: i64,
    id: i64,
) -> Result<LinkColumn, Status> {
    let meta = stored_column(connection, id).await?;
    LinkColumn::resolve_to(&meta, line_table, document_table)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-87c2c02dd68f"))
}

pub(super) async fn business_columns(
    connection: &mut PgConnection,
    table: i64,
    customer: i64,
    total: i64,
) -> Result<BusinessColumns, Status> {
    let customer_meta = stored_column(connection, customer).await?;
    let customer_col = LinkColumn::resolve(&customer_meta, table)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-72a7e6cdf91d"))?;
    let config: Option<serde_json::Value> = sqlx::query_scalar!(
        "SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2",
        table,
        customer_col.physical(),
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let required = config
        .map(|config| {
            crate::table_validation::config::deserialize_field_validation(
                customer_col.physical().to_string(),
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
    let total_meta = stored_column(connection, total).await?;
    let total_col = MoneyColumn::resolve_fixed(&total_meta, table).map_err(|error| match error {
        ColumnMismatch::WrongTable { .. } | ColumnMismatch::WrongFieldType { .. } => {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-c9bd246a941b")
        }
        ColumnMismatch::MissingFixedCurrency => {
            crate::column_types::money::require_iso_currency_code("")
                .map_err(Status::invalid_argument)
                .unwrap_err()
        }
        ColumnMismatch::InvalidCurrency(message) => Status::invalid_argument(message),
        other => other.into_internal("sales total"),
    })?;
    Ok(BusinessColumns {
        customer: customer_col,
        total: total_col,
    })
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
    let document_table = ResolvedTable::from_source(table, &source);
    let state = state_column(connection, table, binding.state_column_id).await?;
    let is_line: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM sales_line_rules l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE l.schema_id = $1 AND NOT l.deleted AND c.table_definition_id = $2) AS "exists!""#,
        schema, table)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if is_line {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ab1f7080a84a",
        ));
    }
    let mut lines = Vec::new();
    for &link in &binding.line_link_column_ids {
        let link_meta = stored_column(connection, link).await?;
        let line_table = link_meta.table_definition_id;
        let line_source = ordinary(connection, schema, line_table).await?;
        if line_table == table {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7453f1de2747",
            ));
        }
        let link_col = LinkColumn::resolve_to(&link_meta, line_table, table)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-87c2c02dd68f"))?;
        // A line table belongs to one binding through one parent link.
        let owners: Vec<i64> = sqlx::query_scalar!(
            "SELECT l.binding_id FROM sales_line_rules l JOIN table_definition_columns c ON c.id = l.link_column_id
             WHERE l.schema_id = $1 AND NOT l.deleted AND c.table_definition_id = $2 AND l.link_column_id <> $3",
            schema, line_table, link)
            .fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        if owners.contains(&binding.id) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7453f1de2747",
            ));
        }
        let document: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM sales_rules WHERE schema_id = $1 AND table_id = $2 AND NOT deleted) AS "exists!""#,
            schema,
            line_table,
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if document || !owners.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f60085689e73",
            ));
        }
        lines.push((ResolvedTable::from_source(line_table, &line_source), link_col));
    }
    // Line writers lock their line table before their document row, so lines
    // are locked first and the document table last.
    let mut tables: Vec<i64> = lines.iter().map(|(line_target, _)| line_target.table_id()).collect();
    tables.sort_unstable();
    tables.push(table);
    for id in tables {
        sqlx::query_scalar!("SELECT id FROM table_definitions WHERE id = $1 FOR UPDATE", id)
            .fetch_optional(&mut *connection)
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
    let business = business_columns(
        connection,
        table,
        binding.customer_column_id,
        binding.total_column_id,
    )
    .await?;
    let incomplete = typed_column::any_column_is_null(
        &mut *connection,
        &document_table,
        &[business.customer.as_ref(), business.total.as_ref()],
        RowVisibility::Live,
    )
    .await?;
    if incomplete {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-8422a2a5a63a",
        ));
    }
    // Binding existing data is explicit, but cannot retroactively claim already
    // agreed documents. The user must first resolve those records themselves.
    if workflow_changed {
        let states = typed_column::distinct_values(
            &mut *connection,
            &document_table,
            &state,
            RowVisibility::Any,
        )
        .await?;
        if states.iter().any(|value| value.as_deref() != Some("draft")) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d2893c684b24",
            ));
        }
    }
    for (line_target, link_col) in &lines {
        let invalid = typed_column::has_broken_link(
            &mut *connection,
            line_target,
            link_col,
            &document_table,
        )
        .await?;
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
    let id: i64 = sqlx::query_scalar!(
        "INSERT INTO sales_rules (schema_id, name, table_id, kind, state_column_id, customer_column_id, total_column_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
        schema, name, binding.table_id, super::model::stored_kind(binding.kind)?,
        binding.state_column_id, binding.customer_column_id, binding.total_column_id)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    for link in &binding.line_link_column_ids {
        let row = sqlx::query_scalar!("INSERT INTO sales_line_rules (schema_id, binding_id, link_column_id) VALUES ($1, $2, $3) RETURNING id", schema, id, link)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        crate::tables_data::operations::link_positions::after_module_insert(connection, schema, super::tables::LINES, row).await?;
    }
    Ok(id)
}
