use super::{model, storage};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    row_data::PhysicalRow,
    table_source::{self, TableSource, quote},
};
use crate::column_types::money_calculation::{exact_add, exact_sub};
use common::proto::komp_ac::sales as api;
use prost::Message;
use prost_types::{Value, value::Kind};
use rust_decimal::Decimal;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

pub(super) struct Column {
    pub id: String,
    pub name: String,
    pub physical: String,
    pub kind: String,
    pub linked: String,
    pub currency: String,
}
pub(super) async fn columns(
    connection: &mut PgConnection,
    table: i64,
) -> Result<Vec<Column>, Status> {
    sqlx::query("SELECT c.id, c.display_name, c.physical_name, c.field_type, c.currency, l.linked_table_id FROM table_definition_columns c LEFT JOIN table_definition_links l ON l.column_id = c.id WHERE c.table_definition_id = $1 ORDER BY c.ordinal")
        .bind(table).fetch_all(connection).await.map_err(crate::error::internal)?.into_iter().map(|r| Ok(Column {
            id: r.try_get::<i64,_>("id").map_err(crate::error::internal)?.to_string(), name: r.try_get("display_name").map_err(crate::error::internal)?,
            physical: r.try_get("physical_name").map_err(crate::error::internal)?, kind: r.try_get("field_type").map_err(crate::error::internal)?,
            currency: r.try_get::<Option<String>,_>("currency").map_err(crate::error::internal)?.unwrap_or_default(),
            linked: r.try_get::<Option<i64>,_>("linked_table_id").map_err(crate::error::internal)?.map(|v| v.to_string()).unwrap_or_default(),
        })).collect()
}
fn column<'a>(columns: &'a [Column], id: &str) -> Result<&'a Column, Status> {
    columns.iter().find(|v| v.id == id).ok_or_else(|| {
        Status::failed_precondition("A configured column is unavailable; review Sales settings")
    })
}
fn field_role(value: i32) -> Result<api::FieldRole, Status> {
    api::FieldRole::try_from(value)
        .ok()
        .filter(|v| *v != api::FieldRole::Unspecified)
        .ok_or_else(|| Status::invalid_argument("Unknown field role"))
}
pub(super) async fn source(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    id: &str,
    write: bool,
) -> Result<TableSource, Status> {
    let id = model::id(id)?;
    let source = table_source::load(&mut *connection, id).await?;
    if source.schema_id != schema && (write || source.schema != "global") {
        return Err(Status::permission_denied("Table is outside this company"));
    }
    rbac::authorize_catalogue_on(&mut *connection, role, id, action::READ).await?;
    if write {
        if source.storage.is_some() {
            return Err(Status::invalid_argument(
                "Choose an ordinary business table",
            ));
        }
        rbac::authorize_catalogue_on(connection, role, id, action::INSERT).await?;
    }
    Ok(source)
}
pub(super) async fn validate_reference(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    reference: &api::RecordRef,
    expected: &str,
) -> Result<(), Status> {
    if expected.is_empty() || reference.table_id != expected {
        return Err(Status::invalid_argument(
            "Record does not belong to the configured directory",
        ));
    }
    let source = source(connection, schema, role, &reference.table_id, false).await?;
    let exists: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} r WHERE id = $1 AND deleted = FALSE)",
        source.read_sql()
    )))
    .bind(model::id(&reference.row_id)?)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)?;
    if !exists {
        return Err(Status::not_found("Selected record is unavailable"));
    }
    Ok(())
}
pub(super) async fn validate_quote(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    settings: &api::Settings,
    quote: &api::Sale,
) -> Result<(), Status> {
    if let Some(record) = quote.customer.as_ref().and_then(|v| v.record.as_ref()) {
        validate_reference(
            connection,
            schema,
            role,
            record,
            &settings.customer_table_id,
        )
        .await?;
    }
    for line in &quote.lines {
        if let Some(record) = &line.item {
            validate_reference(connection, schema, role, record, &settings.item_table_id).await?;
        }
    }
    Ok(())
}
pub(super) async fn validate_settings(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    settings: &api::Settings,
) -> Result<(), Status> {
    crate::column_types::money::require_iso_currency_code(&settings.currency)
        .map_err(Status::invalid_argument)?;
    for id in [&settings.customer_table_id, &settings.item_table_id] {
        if !id.is_empty() {
            source(connection, schema, role, id, false).await?;
        }
    }
    let mut kinds = HashSet::new();
    for binding in &settings.bindings {
        let kind = model::kind(binding.kind)?;
        if binding.header_fields.iter().any(|field| {
            matches!(
                field_role(field.role),
                Ok(api::FieldRole::Item
                    | api::FieldRole::Quantity
                    | api::FieldRole::UnitPrice
                    | api::FieldRole::OriginalRecord)
            )
        }) {
            return Err(Status::invalid_argument(
                "Line-only roles cannot be mapped on a document header",
            ));
        }
        if !kinds.insert(binding.kind) {
            return Err(Status::invalid_argument("Configure each integration once"));
        }
        if !binding.required_module.is_empty()
            && !crate::capabilities::registry()
                .ids()
                .contains(&binding.required_module.as_str())
        {
            return Err(Status::invalid_argument("Unknown required module"));
        }
        if binding.required_module == super::ID {
            return Err(Status::invalid_argument(
                "An integration cannot depend on Sales itself",
            ));
        }
        let target = source(connection, schema, role, &binding.table_id, false).await?;
        if target.schema_id != schema || target.storage.is_some() {
            return Err(Status::invalid_argument(
                "Choose an ordinary business table in this company",
            ));
        }
        validate_fields(
            connection,
            &binding.table_id,
            &binding.fields,
            &binding.defaults,
            settings,
        )
        .await?;
        for required in [api::FieldRole::Quantity, api::FieldRole::Item] {
            if !binding.fields.iter().any(|v| v.role == required as i32) {
                return Err(Status::invalid_argument(
                    "Integration requires item and quantity mappings",
                ));
            }
        }
        if matches!(
            kind,
            api::IntegrationKind::Invoice
                | api::IntegrationKind::Credit
                | api::IntegrationKind::Pricing
        ) && !binding
            .fields
            .iter()
            .any(|v| v.role == api::FieldRole::UnitPrice as i32)
        {
            return Err(Status::invalid_argument("Map the unit price"));
        }
        if matches!(
            kind,
            api::IntegrationKind::Return | api::IntegrationKind::Credit
        ) && !binding
            .fields
            .iter()
            .any(|v| v.role == api::FieldRole::OriginalRecord as i32)
        {
            return Err(Status::invalid_argument(
                "Returns and credits must link to their original delivery or invoice line",
            ));
        }
        if !binding.header_table_id.is_empty() {
            let header = source(connection, schema, role, &binding.header_table_id, false).await?;
            if header.schema_id != schema || header.storage.is_some() {
                return Err(Status::invalid_argument(
                    "Choose an ordinary header table in this company",
                ));
            }
            validate_fields(
                connection,
                &binding.header_table_id,
                &binding.header_fields,
                &binding.header_defaults,
                settings,
            )
            .await?;
            let columns = columns(connection, model::id(&binding.table_id)?).await?;
            if column(&columns, &binding.header_link_column_id)?.linked != binding.header_table_id
                || binding
                    .fields
                    .iter()
                    .any(|v| v.column_id == binding.header_link_column_id)
                || binding
                    .defaults
                    .iter()
                    .any(|v| v.column_id == binding.header_link_column_id)
            {
                return Err(Status::invalid_argument(
                    "Choose an unused link from lines to the document header",
                ));
            }
        } else if !binding.header_link_column_id.is_empty()
            || !binding.header_fields.is_empty()
            || !binding.header_defaults.is_empty()
        {
            return Err(Status::invalid_argument(
                "Header mappings require a header table",
            ));
        }
        if kind == api::IntegrationKind::Pricing && !binding.header_table_id.is_empty() {
            return Err(Status::invalid_argument(
                "Pricing preview requires a flat draft source",
            ));
        }
    }
    Ok(())
}
async fn validate_fields(
    connection: &mut PgConnection,
    table: &str,
    fields: &[api::FieldMapping],
    defaults: &[api::DefaultValue],
    settings: &api::Settings,
) -> Result<(), Status> {
    let columns = columns(connection, model::id(table)?).await?;
    let mut roles = HashSet::new();
    let mut ids = HashSet::new();
    for field in fields {
        let role = field_role(field.role)?;
        if !roles.insert(field.role) || !ids.insert(&field.column_id) {
            return Err(Status::invalid_argument("Duplicate integration mapping"));
        }
        let column = column(&columns, &field.column_id)?;
        let valid = match role {
            api::FieldRole::OriginalRecord => !column.linked.is_empty(),
            api::FieldRole::Customer => {
                !settings.customer_table_id.is_empty()
                    && column.linked == settings.customer_table_id
            }
            api::FieldRole::Item => {
                !settings.item_table_id.is_empty() && column.linked == settings.item_table_id
            }
            api::FieldRole::Quantity => {
                matches!(column.kind.as_str(), "numeric" | "int" | "bigint")
            }
            api::FieldRole::UnitPrice | api::FieldRole::Outstanding => {
                column.kind == "money" && column.currency == settings.currency
            }
            api::FieldRole::Date => column.kind == "date",
            api::FieldRole::Posted => matches!(column.kind.as_str(), "boolean" | "bool"),
            api::FieldRole::Reference | api::FieldRole::Description | api::FieldRole::Currency => {
                matches!(column.kind.as_str(), "text" | "string")
            }
            api::FieldRole::Unspecified => false,
        };
        if !valid {
            return Err(Status::invalid_argument(format!(
                "Column '{}' has an incompatible type, currency, or link target",
                column.name
            )));
        }
    }
    for value in defaults {
        column(&columns, &value.column_id)?;
        if !ids.insert(&value.column_id) || value.value.len() > 16000 {
            return Err(Status::invalid_argument("Duplicate or oversized default"));
        }
    }
    Ok(())
}
pub(super) async fn mapped_row(
    connection: &mut PgConnection,
    table: &str,
    fields: &[api::FieldMapping],
    defaults: &[api::DefaultValue],
    sale: &api::Sale,
    line: Option<&api::Line>,
    quantity: &str,
    date: &str,
    original: Option<&api::RecordRef>,
) -> Result<PhysicalRow<Value>, Status> {
    let columns = columns(connection, model::id(table)?).await?;
    let mut row = HashMap::new();
    for default in defaults {
        let column = column(&columns, &default.column_id)?;
        let value =
            if matches!(column.kind.as_str(), "boolean" | "bool") {
                Kind::BoolValue(default.value.parse::<bool>().map_err(|_| {
                    Status::invalid_argument("Boolean defaults must be true or false")
                })?)
            } else {
                Kind::StringValue(default.value.clone())
            };
        row.insert(column.physical.clone(), Value { kind: Some(value) });
    }
    for field in fields {
        let role = field_role(field.role)?;
        if role == api::FieldRole::Outstanding {
            continue;
        }
        let column = column(&columns, &field.column_id)?;
        let value = match role {
            api::FieldRole::OriginalRecord => {
                if original.is_some_and(|v| v.table_id != column.linked) {
                    return Err(Status::failed_precondition(
                        "The selected original record does not match the correction link",
                    ));
                }
                original.map(|v| v.row_id.clone())
            }
            api::FieldRole::Customer => sale
                .customer
                .as_ref()
                .and_then(|v| v.record.as_ref())
                .map(|v| v.row_id.clone()),
            api::FieldRole::Item => line.and_then(|v| v.item.as_ref()).map(|v| v.row_id.clone()),
            api::FieldRole::Quantity => Some(quantity.to_string()),
            api::FieldRole::UnitPrice => line.map(|v| v.unit_price.clone()),
            api::FieldRole::Date => Some(date.to_string()),
            api::FieldRole::Reference => Some(sale.number.clone()),
            api::FieldRole::Description => Some(
                line.map(|v| v.description.clone())
                    .unwrap_or_else(|| sale.terms.clone()),
            ),
            api::FieldRole::Currency => Some(sale.currency.clone()),
            api::FieldRole::Posted => {
                row.insert(
                    column.physical.clone(),
                    Value {
                        kind: Some(Kind::BoolValue(true)),
                    },
                );
                continue;
            }
            _ => None,
        }
        .ok_or_else(|| {
            Status::failed_precondition(
                "The sale is missing a customer or item required by this integration",
            )
        })?;
        if matches!(role, api::FieldRole::UnitPrice) && column.currency != sale.currency {
            return Err(Status::failed_precondition(
                "Sale currency differs from the target price column",
            ));
        }
        row.insert(
            column.physical.clone(),
            Value {
                kind: Some(Kind::StringValue(value)),
            },
        );
    }
    Ok(PhysicalRow::from_storage(row))
}
async fn read_relation(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
    row: i64,
    lock: bool,
) -> Result<(String, Decimal, String), Status> {
    let source = source(connection, schema, role, &binding.table_id, false).await?;
    let columns = columns(connection, model::id(&binding.table_id)?).await?;
    let field = |role| -> Result<Option<&Column>, Status> {
        binding
            .fields
            .iter()
            .find(|v| v.role == role as i32)
            .map(|v| column(&columns, &v.column_id))
            .transpose()
    };
    let quantity = field(api::FieldRole::Quantity)?
        .ok_or_else(|| Status::failed_precondition("Quantity mapping is unavailable"))?;
    let posted = field(api::FieldRole::Posted)?
        .map(|v| format!("r.{} = TRUE", quote(&v.physical)))
        .unwrap_or_else(|| "TRUE".into());
    let outstanding = field(api::FieldRole::Outstanding)
        .ok()
        .flatten()
        .map(|v| format!("r.{}::text", quote(&v.physical)))
        .unwrap_or_else(|| "NULL::text".into());
    let suffix = if lock && source.storage.is_none() {
        " FOR SHARE"
    } else {
        ""
    };
    let result = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT r.{}::text AS quantity, ({posted}) AS posted, {outstanding} AS outstanding FROM {} r WHERE r.id = $1 AND r.deleted = FALSE{suffix}", quote(&quantity.physical), source.read_sql())))
        .bind(row).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::failed_precondition("A related business record is unavailable"))?;
    let posted: bool = result.try_get("posted").map_err(crate::error::internal)?;
    let quantity = model::decimal(
        &result
            .try_get::<String, _>("quantity")
            .map_err(crate::error::internal)?,
    )?;
    if quantity < Decimal::ZERO {
        return Err(Status::failed_precondition(
            "Related quantities must be nonnegative",
        ));
    }
    let outstanding: Option<String> = result
        .try_get("outstanding")
        .map_err(crate::error::internal)?;
    Ok((
        source.relation,
        if posted { quantity } else { Decimal::ZERO },
        outstanding.unwrap_or_default(),
    ))
}
pub(super) async fn progress(
    connection: &mut PgConnection,
    profile: &str,
    schema: i64,
    role: &str,
    sale: &mut api::Sale,
    required: Option<api::IntegrationKind>,
) -> Result<(), Status> {
    sale.related.clear();
    sale.progress.clear();
    if sale.kind != api::SaleKind::Order as i32 {
        return Ok(());
    }
    let rows = sqlx::query(storage::sql(profile, "SELECT line_id, kind, table_id, row_id, binding FROM {sales}sales_relations WHERE order_id = $1 ORDER BY table_id, row_id"))
        .bind(model::identity(&sale.id)?.1).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut sums: HashMap<String, (Decimal, Decimal, bool)> = sale
        .lines
        .iter()
        .map(|v| (v.id.clone(), (Decimal::ZERO, Decimal::ZERO, true)))
        .collect();
    for row in rows {
        let line: String = row.try_get("line_id").map_err(crate::error::internal)?;
        let kind = model::kind(row.try_get("kind").map_err(crate::error::internal)?)?;
        let binding: api::Binding = storage::decode(
            &row.try_get::<Vec<u8>, _>("binding")
                .map_err(crate::error::internal)?,
        )?;
        let row_id: i64 = row.try_get("row_id").map_err(crate::error::internal)?;
        let sum = sums
            .get_mut(&line)
            .ok_or_else(|| Status::data_loss("Related record references an unknown order line"))?;
        let critical = required.is_some_and(|requested| {
            matches!(
                requested,
                api::IntegrationKind::Delivery | api::IntegrationKind::Return
            ) == matches!(
                kind,
                api::IntegrationKind::Delivery | api::IntegrationKind::Return
            )
        });
        sqlx::query("SAVEPOINT sales_observer")
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let observed = read_relation(connection, schema, role, &binding, row_id, critical).await;
        if observed.is_err() {
            sqlx::query("ROLLBACK TO SAVEPOINT sales_observer")
                .execute(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
        }
        sqlx::query("RELEASE SAVEPOINT sales_observer")
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        match observed {
            Ok((table_name, quantity, outstanding)) => {
                let target = if matches!(
                    kind,
                    api::IntegrationKind::Delivery | api::IntegrationKind::Return
                ) {
                    &mut sum.0
                } else {
                    &mut sum.1
                };
                let delta = if matches!(
                    kind,
                    api::IntegrationKind::Return | api::IntegrationKind::Credit
                ) {
                    -quantity
                } else {
                    quantity
                };
                *target = exact_add(*target, delta)
                    .ok_or_else(|| Status::out_of_range("Quantity overflow"))?;
                sale.related.push(api::RelatedRecord {
                    kind: kind as i32,
                    line_id: line,
                    record: Some(api::RecordRef {
                        table_id: binding.table_id,
                        row_id: row_id.to_string(),
                    }),
                    table_name,
                    quantity: quantity.normalize().to_string(),
                    outstanding,
                    state: api::ProgressState::Current as i32,
                });
            }
            Err(error) if !critical => {
                tracing::debug!(code = ?error.code(), "Sales related record is unavailable");
                sum.2 = false;
                // Do not leak source identities after its read permission was revoked.
            }
            Err(error) => return Err(error),
        }
    }
    sale.progress = sale
        .lines
        .iter()
        .map(|line| {
            let (delivered, invoiced, available) = sums[&line.id];
            api::Progress {
                line_id: line.id.clone(),
                delivered: delivered.normalize().to_string(),
                invoiced: invoiced.normalize().to_string(),
                state: if available {
                    api::ProgressState::Current
                } else {
                    api::ProgressState::Unavailable
                } as i32,
            }
        })
        .collect();
    Ok(())
}
pub(super) async fn create(
    service: &super::grpc::SalesService,
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    schema: i64,
    role: &str,
    actor: uuid::Uuid,
    sale: &mut api::Sale,
    input: &api::ActionRequest,
) -> Result<(), Status> {
    let action = api::SalesAction::try_from(input.action)
        .map_err(|_| Status::invalid_argument("Unknown action"))?;
    let kind = match action {
        api::SalesAction::Deliver => api::IntegrationKind::Delivery,
        api::SalesAction::Invoice => api::IntegrationKind::Invoice,
        api::SalesAction::Return => api::IntegrationKind::Return,
        api::SalesAction::Credit => api::IntegrationKind::Credit,
        _ => return Err(Status::invalid_argument("Not a document action")),
    };
    let settings = storage::settings(tx, profile).await?;
    let binding = settings
        .bindings
        .iter()
        .find(|v| v.kind == kind as i32)
        .ok_or_else(|| Status::failed_precondition("Configure this Sales integration first"))?;
    if !binding.required_module.is_empty() {
        crate::capabilities::runtime::selection::require_enabled_on(
            &mut **tx,
            profile,
            &binding.required_module,
        )
        .await?;
    }
    model::date(&input.date)?;
    validate_quote(tx, schema, role, &settings, sale).await?;
    progress(tx, profile, schema, role, sale, Some(kind)).await?;
    if input.quantities.is_empty() || input.quantities.len() > sale.lines.len() {
        return Err(Status::invalid_argument("Select quantities to process"));
    }
    let mut seen = HashSet::new();
    for selected in &input.quantities {
        let line = sale
            .lines
            .iter()
            .find(|v| v.id == selected.line_id)
            .ok_or_else(|| Status::invalid_argument("Unknown order line"))?;
        let progress = sale
            .progress
            .iter()
            .find(|v| v.line_id == line.id)
            .ok_or_else(|| Status::data_loss("Missing order progress"))?;
        let quantity = model::decimal(&selected.quantity)?;
        let ordered = model::decimal(&line.quantity)?;
        let delivered = model::decimal(&progress.delivered)?;
        let invoiced = model::decimal(&progress.invoiced)?;
        let remaining = match kind {
            api::IntegrationKind::Delivery => exact_sub(ordered, delivered),
            api::IntegrationKind::Invoice => exact_sub(ordered, invoiced),
            api::IntegrationKind::Return => Some(delivered),
            api::IntegrationKind::Credit => Some(invoiced),
            _ => None,
        }
        .ok_or_else(|| Status::out_of_range("Quantity overflow"))?;
        if !seen.insert(&line.id) || quantity <= Decimal::ZERO || quantity > remaining {
            return Err(Status::failed_precondition(
                "Quantity exceeds the remaining order, delivery, or invoice quantity",
            ));
        }
        if matches!(
            kind,
            api::IntegrationKind::Return | api::IntegrationKind::Credit
        ) {
            let original = selected.original.as_ref().ok_or_else(|| {
                Status::invalid_argument("Select the original delivery or invoice line")
            })?;
            let original_kind = if kind == api::IntegrationKind::Return {
                api::IntegrationKind::Delivery
            } else {
                api::IntegrationKind::Invoice
            };
            let original_binding: Vec<u8> = sqlx::query_scalar(storage::sql(profile, "SELECT binding FROM {sales}sales_relations WHERE order_id = $1 AND line_id = $2 AND kind = $3 AND table_id = $4 AND row_id = $5"))
                .bind(model::identity(&sale.id)?.1).bind(&line.id).bind(original_kind as i32).bind(model::id(&original.table_id)?).bind(model::id(&original.row_id)?)
                .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?.ok_or_else(|| Status::invalid_argument("Original record does not belong to this order line"))?;
            let original_binding: api::Binding = storage::decode(&original_binding)?;
            let (_, original_quantity, _) = read_relation(
                tx,
                schema,
                role,
                &original_binding,
                model::id(&original.row_id)?,
                true,
            )
            .await?;
            let previous = sqlx::query(storage::sql(profile, "SELECT row_id, binding FROM {sales}sales_relations WHERE order_id = $1 AND line_id = $2 AND kind = $3 ORDER BY table_id, row_id"))
                .bind(model::identity(&sale.id)?.1).bind(&line.id).bind(kind as i32).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
            let mut corrected = Decimal::ZERO;
            for previous in previous {
                let prior: api::Binding = storage::decode(
                    &previous
                        .try_get::<Vec<u8>, _>("binding")
                        .map_err(crate::error::internal)?,
                )?;
                let row_id: i64 = previous.try_get("row_id").map_err(crate::error::internal)?;
                let source = source(tx, schema, role, &prior.table_id, false).await?;
                let columns = columns(tx, model::id(&prior.table_id)?).await?;
                let mapped = prior
                    .fields
                    .iter()
                    .find(|v| v.role == api::FieldRole::OriginalRecord as i32)
                    .ok_or_else(|| {
                        Status::failed_precondition("Correction original mapping is unavailable")
                    })?;
                let mapped = column(&columns, &mapped.column_id)?;
                if mapped.linked != original.table_id {
                    continue;
                }
                let target: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT {} FROM {} r WHERE r.id = $1 AND r.deleted = FALSE FOR SHARE",
                    quote(&mapped.physical),
                    source.read_sql()
                )))
                .bind(row_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(crate::error::internal)?
                .flatten();
                if target == Some(model::id(&original.row_id)?) {
                    let (_, prior_quantity, _) =
                        read_relation(tx, schema, role, &prior, row_id, true).await?;
                    corrected = exact_add(corrected, prior_quantity)
                        .ok_or_else(|| Status::out_of_range("Quantity overflow"))?;
                }
            }
            if quantity
                > exact_sub(original_quantity, corrected)
                    .ok_or_else(|| Status::out_of_range("Quantity overflow"))?
            {
                return Err(Status::failed_precondition(
                    "Correction exceeds the remaining quantity of the original record",
                ));
            }
        } else if selected.original.is_some() {
            return Err(Status::invalid_argument(
                "Original records apply only to returns and credits",
            ));
        }
    }
    let header = if !binding.header_table_id.is_empty() {
        let values = mapped_row(
            tx,
            &binding.header_table_id,
            &binding.header_fields,
            &binding.header_defaults,
            sale,
            None,
            "",
            &input.date,
            None,
        )
        .await?;
        Some(
            insert(
                service,
                tx,
                schema,
                role,
                actor,
                profile,
                &binding.header_table_id,
                values,
            )
            .await?,
        )
    } else {
        None
    };
    for selected in &input.quantities {
        let line = sale
            .lines
            .iter()
            .find(|v| v.id == selected.line_id)
            .ok_or_else(|| Status::invalid_argument("Unknown order line"))?;
        let mut values = mapped_row(
            tx,
            &binding.table_id,
            &binding.fields,
            &binding.defaults,
            sale,
            Some(line),
            &selected.quantity,
            &input.date,
            selected.original.as_ref(),
        )
        .await?;
        if let Some(header) = header {
            let columns = columns(tx, model::id(&binding.table_id)?).await?;
            values.insert(
                column(&columns, &binding.header_link_column_id)?
                    .physical
                    .clone(),
                Value {
                    kind: Some(Kind::StringValue(header.to_string())),
                },
            );
        }
        let row_id = insert(
            service,
            tx,
            schema,
            role,
            actor,
            profile,
            &binding.table_id,
            values,
        )
        .await?;
        let (_, actual, _) = read_relation(tx, schema, role, binding, row_id, true).await?;
        if actual != model::decimal(&selected.quantity)? {
            return Err(Status::failed_precondition(
                "The created document is not posted for the requested quantity; review its mapping and business rules",
            ));
        }
        sqlx::query(storage::sql(profile, "INSERT INTO {sales}sales_relations (order_id, line_id, kind, table_id, row_id, binding) VALUES ($1, $2, $3, $4, $5, $6)"))
            .bind(model::identity(&sale.id)?.1).bind(&line.id).bind(kind as i32).bind(model::id(&binding.table_id)?).bind(row_id).bind(binding.encode_to_vec())
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}
async fn insert(
    service: &super::grpc::SalesService,
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    role: &str,
    actor: uuid::Uuid,
    profile: &str,
    table: &str,
    values: PhysicalRow<Value>,
) -> Result<i64, Status> {
    let source = source(tx, schema, role, table, true).await?;
    let preferences =
        crate::tables_data::grpc::load_user_table_preferences(&service.db_pool, actor).await?;
    let result =
        crate::tables_data::operations::post_table_data::insert_table_data_row_in_transaction(
            &service.db_pool,
            tx,
            profile,
            &source.relation,
            values,
            Vec::new(),
            common::proto::komp_ac::tables_data::ImportAccountMatch::Id,
            &service.indexer_tx,
            None,
            &preferences.timezone,
            Some(&preferences.phone_country),
            Some(actor),
            None,
        )
        .await?;
    Ok(result.inserted_id)
}
