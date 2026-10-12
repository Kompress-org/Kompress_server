use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{model, storage};
use crate::auth::rbac;
use crate::catalog::shared::{
    row_data::PhysicalRow,
    table_source::{self, TableSource, quote},
};

#[derive(Clone)]
pub(super) struct Column {
    pub id: i64,
    pub name: String,
    pub physical: String,
    pub kind: String,
    pub currency: Option<String>,
    pub linked: Option<i64>,
}

pub(super) async fn columns(
    connection: &mut PgConnection,
    table: i64,
) -> Result<Vec<Column>, Status> {
    sqlx::query("SELECT c.id, c.display_name, c.physical_name, c.field_type, c.currency, link.linked_table_id
                 FROM table_definition_columns c LEFT JOIN table_definition_links link ON link.column_id = c.id
                 WHERE c.table_definition_id = $1 ORDER BY c.ordinal")
        .bind(table).fetch_all(connection).await.map_err(crate::error::internal)?.iter().map(|row| Ok(Column {
            id: row.try_get("id").map_err(crate::error::internal)?, name: row.try_get("display_name").map_err(crate::error::internal)?,
            physical: row.try_get("physical_name").map_err(crate::error::internal)?, kind: row.try_get("field_type").map_err(crate::error::internal)?,
            currency: row.try_get("currency").map_err(crate::error::internal)?, linked: row.try_get("linked_table_id").map_err(crate::error::internal)?,
        })).collect()
}

fn column(columns: &[Column], id: &str) -> Result<Column, Status> {
    let id = model::id(id)?;
    columns
        .iter()
        .find(|column| column.id == id)
        .cloned()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-4121340d133a"))
}

fn optional(columns: &[Column], id: &str) -> Result<Option<Column>, Status> {
    if id.is_empty() {
        Ok(None)
    } else {
        column(columns, id).map(Some)
    }
}

fn require_type(column: &Column, allowed: &[&str]) -> Result<(), Status> {
    if !allowed
        .iter()
        .any(|kind| column.kind.eq_ignore_ascii_case(kind))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3ee7a344956d",
            &[
                ("v0", format!("{}", column.name)),
                ("v1", format!("{}", allowed.join(" or "))),
            ],
        ));
    }
    Ok(())
}

async fn table(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    id: &str,
) -> Result<TableSource, Status> {
    let id = model::id(id)?;
    let table = table_source::load(&mut *connection, id).await?;
    if table.schema_id != schema {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-ce28ba98e464",
        ));
    }
    // Business bindings use ordinary managed tables; module-private ledgers require a declared export.
    if table.storage.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d41b4d6dffb9",
        ));
    }
    rbac::authorize_catalogue_read_on(&mut *connection, role, id).await?;
    Ok(table)
}

pub(super) struct Source {
    pub kind: api::SourceKind,
    pub table_id: i64,
    pub table: TableSource,
    pub amount: Column,
    pub credit: Option<Column>,
    pub date: Column,
    pub reference: Option<Column>,
    pub counterparty: Option<Column>,
    pub account: Option<Column>,
    pub currency: Option<Column>,
    pub flow: api::Flow,
    pub account_value: String,
    pub links: Vec<Column>,
}

pub(super) async fn source(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
    mapping: &api::SourceBinding,
) -> Result<Source, Status> {
    let table = table(connection, schema, role, &mapping.table_id).await?;
    let columns = columns(connection, model::id(&mapping.table_id)?).await?;
    let mut source = Source {
        kind: model::kind(mapping.kind)?,
        table_id: model::id(&mapping.table_id)?,
        table,
        amount: column(&columns, &mapping.amount_column_id)?,
        credit: optional(&columns, &mapping.credit_column_id)?,
        date: column(&columns, &mapping.date_column_id)?,
        reference: optional(&columns, &mapping.reference_column_id)?,
        counterparty: optional(&columns, &mapping.counterparty_column_id)?,
        account: optional(&columns, &mapping.account_column_id)?,
        currency: optional(&columns, &mapping.currency_column_id)?,
        flow: model::flow(mapping.flow)?,
        account_value: binding.account_row_id.clone(),
        links: columns
            .iter()
            .filter(|column| {
                column.linked.is_some_and(|target| {
                    binding
                        .sources
                        .iter()
                        .any(|source| source.table_id == target.to_string())
                })
            })
            .cloned()
            .collect(),
    };
    require_type(&source.amount, &["money", "numeric"])?;
    require_type(&source.date, &["date"])?;
    match (&source.credit, source.flow) {
        (Some(credit), api::Flow::DebitCredit) => {
            require_type(credit, &["money", "numeric"])?;
            if credit.id == source.amount.id || credit.currency != source.amount.currency {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-f8497c2c5cc2",
                ));
            }
        }
        (None, api::Flow::DebitCredit) => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-8cf29716d412",
            ));
        }
        (Some(_), _) => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e361b423b213",
            ));
        }
        _ => {}
    }
    if let Some(currency) = &source.currency {
        require_type(
            currency,
            &["text", "varchar", "currency", "account_currency"],
        )?;
    }
    if source.currency.is_none()
        && source.amount.currency.as_deref() != Some(binding.currency.as_str())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-487229237ddf",
        ));
    }
    if let Some(account) = &source.account {
        if account.linked != Some(model::id(&binding.account_table_id)?) {
            let account_columns =
                self::columns(connection, model::id(&binding.account_table_id)?).await?;
            let linked = column(&account_columns, &binding.account_link_column_id)?;
            if linked.linked.is_none() || linked.linked != account.linked {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-5741d19c09e3",
                ));
            }
            let account_table =
                table_source::load(&mut *connection, model::id(&binding.account_table_id)?).await?;
            let row = read_record(
                connection,
                &account_table,
                model::id(&binding.account_row_id)?,
            )
            .await?;
            source.account_value = model::id(text(&row, &linked)?)?.to_string();
        }
    } else if source.kind != api::SourceKind::Invoice {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b3843be09a5e",
        ));
    }
    Ok(source)
}

pub(super) async fn validate(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &mut api::Binding,
) -> Result<Vec<i64>, Status> {
    if binding.name.trim().is_empty() || binding.name.len() > 200 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d47f0ffc227f",
        ));
    }
    if !matches!(api::Bank::try_from(binding.bank), Ok(bank) if bank != api::Bank::Unspecified) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-60873cd259c1",
        ));
    }
    let account_table = table(connection, schema, role, &binding.account_table_id).await?;
    let columns = columns(connection, model::id(&binding.account_table_id)?).await?;
    let iban = column(&columns, &binding.iban_column_id)?;
    let currency = column(&columns, &binding.currency_column_id)?;
    require_type(&iban, &["iban", "text", "varchar"])?;
    require_type(
        &currency,
        &["text", "varchar", "currency", "account_currency"],
    )?;
    let row = read_record(
        connection,
        &account_table,
        model::id(&binding.account_row_id)?,
    )
    .await?;
    binding.iban = model::iban(text(&row, &iban)?)?;
    binding.currency = text(&row, &currency)?.into();
    crate::column_types::money::require_iso_currency_code(&binding.currency)
        .map_err(Status::invalid_argument)?;
    model::date(&binding.ledger_start_date)?;
    model::decimal(&binding.ledger_opening_balance)?;
    if binding.sources.is_empty() || binding.sources.len() > 32 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-69714da7f7ef",
        ));
    }
    let mut ids = vec![iban.id, currency.id];
    if !binding.account_link_column_id.is_empty() {
        let linked = column(&columns, &binding.account_link_column_id)?;
        if linked.linked.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-475b6b333a73",
            ));
        }
        model::id(text(&row, &linked)?)?;
        ids.push(linked.id);
    }
    let mut seen = HashSet::new();
    for mapping in &binding.sources {
        let source = source(connection, schema, role, binding, mapping).await?;
        if !seen.insert((source.kind, source.table_id)) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d8dbdff634e7",
            ));
        }
        ids.extend([source.amount.id, source.date.id]);
        ids.extend(
            [
                source.reference,
                source.counterparty,
                source.account,
                source.currency,
                source.credit,
            ]
            .into_iter()
            .flatten()
            .map(|column| column.id),
        );
    }
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

pub(super) async fn authorize(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
) -> Result<(), Status> {
    let mut current = binding.clone();
    validate(connection, schema, role, &mut current).await?;
    if current.iban != binding.iban || current.currency != binding.currency {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-ff31575a98ef",
        ));
    }
    Ok(())
}

pub(super) async fn authorize_tables(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
) -> Result<(), Status> {
    table(connection, schema, role, &binding.account_table_id).await?;
    for source in &binding.sources {
        table(connection, schema, role, &source.table_id).await?;
    }
    Ok(())
}

pub(super) async fn save(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    mut binding: api::Binding,
) -> Result<api::Binding, Status> {
    let ids = validate(connection, schema, role, &mut binding).await?;
    storage::lock(connection, schema).await?;
    if binding.id.is_empty() {
        let id: i64 = sqlx::query_scalar("INSERT INTO bank_bindings (schema_id, name, iban, currency, binding) VALUES ($1, $2, $3, $4, $5) RETURNING id")
            .bind(schema).bind(&binding.name).bind(&binding.iban).bind(&binding.currency).bind(binding.encode_to_vec())
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        binding.id = id.to_string();
        binding.revision = "1".into();
    } else {
        let old = storage::binding(connection, schema, &binding.id).await?;
        if old.revision != binding.revision {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-8991192d1d66",
            ));
        }
        let has_history: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM bank_imports WHERE schema_id = $1 AND binding_id = $2)",
        )
        .bind(schema)
        .bind(model::id(&binding.id)?)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if has_history
            && (old.iban != binding.iban
                || old.currency != binding.currency
                || old.account_table_id != binding.account_table_id
                || old.account_row_id != binding.account_row_id)
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-a8941359d0e1",
            ));
        }
        let revision: i64 = sqlx::query_scalar("UPDATE bank_bindings SET name = $3, iban = $4, currency = $5, binding = $6, revision = revision + 1 WHERE schema_id = $1 AND id = $2 RETURNING revision")
            .bind(schema).bind(model::id(&binding.id)?).bind(&binding.name).bind(&binding.iban).bind(&binding.currency).bind(binding.encode_to_vec())
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        binding.revision = revision.to_string();
    }
    let id = model::id(&binding.id)?;
    sqlx::query("DELETE FROM bank_binding_columns WHERE binding_id = $1")
        .bind(id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    for column in ids {
        sqlx::query("INSERT INTO bank_binding_columns (binding_id, column_id) VALUES ($1, $2)")
            .bind(id)
            .bind(column)
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    }
    storage::audit(
        connection,
        schema,
        id,
        None,
        None,
        actor,
        storage::AuditAction::BindingSaved,
        "",
        &binding.encode_to_vec(),
    )
    .await?;
    Ok(binding)
}

pub(super) async fn read_record(
    connection: &mut PgConnection,
    table: &TableSource,
    id: i64,
) -> Result<PhysicalRow<String>, Status> {
    let sql = format!(
        "SELECT field.key, field.value FROM {} record CROSS JOIN LATERAL jsonb_each_text(to_jsonb(record)) field WHERE record.id = $1 AND record.deleted = FALSE",
        table.read_sql()
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .fetch_all(connection)
        .await
        .map_err(crate::error::internal)?;
    if rows.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-3e7e31878638",
        ));
    }
    let fields = rows
        .iter()
        .map(|row| {
            Ok((
                row.try_get::<String, _>("key")
                    .map_err(crate::error::internal)?,
                row.try_get::<Option<String>, _>("value")
                    .map_err(crate::error::internal)?
                    .unwrap_or_default(),
            ))
        })
        .collect::<Result<HashMap<_, _>, Status>>()?;
    Ok(PhysicalRow::from_storage(fields))
}

fn text<'a>(row: &'a PhysicalRow<String>, column: &Column) -> Result<&'a str, Status> {
    row.get(&column.physical)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-37f0d7d5600b",
                &[("v0", format!("{}", column.name))],
            )
        })
}

pub(super) struct Record {
    pub reference: api::RecordReference,
    pub amount: Decimal,
    pub currency: String,
    pub date: String,
    pub payment_reference: String,
    pub counterparty: String,
    pub links: Vec<(String, String)>,
}

pub(super) fn record(
    source: &Source,
    binding: &api::Binding,
    row: &PhysicalRow<String>,
) -> Result<Record, Status> {
    let currency = match &source.currency {
        Some(column) => text(row, column)?,
        None => source.amount.currency.as_deref().unwrap_or(""),
    };
    crate::column_types::money::require_iso_currency_code(currency)
        .map_err(Status::invalid_argument)?;
    if source
        .amount
        .currency
        .as_ref()
        .is_some_and(|fixed| !fixed.is_empty() && fixed != currency)
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-90b69d660c14",
        ));
    }
    if let Some(account) = &source.account {
        if text(row, account)? != source.account_value {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-1e7503b77869",
            ));
        }
    }
    let amount = if source.flow == api::Flow::DebitCredit {
        let optional_amount = |column: &Column| {
            row.get(&column.physical)
                .filter(|value| !value.is_empty())
                .map(|value| model::decimal(value))
                .transpose()
                .map(|amount| amount.unwrap_or(Decimal::ZERO))
        };
        let debit = optional_amount(&source.amount)?;
        let credit = optional_amount(source.credit.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-2523913722ff")
        })?)?;
        if model::money(debit, currency)?.is_negative()
            || model::money(credit, currency)?.is_negative()
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-f83eb8a5e5ea",
            ));
        }
        model::subtract(currency, debit, credit)?
    } else {
        model::signed(
            currency,
            model::decimal(text(row, &source.amount)?)?,
            source.flow,
        )?
    };
    let date = model::date(text(row, &source.date)?)?.to_string();
    let optional = |column: &Option<Column>| {
        column
            .as_ref()
            .and_then(|column| row.get(&column.physical))
            .cloned()
            .unwrap_or_default()
    };
    Ok(Record {
        reference: api::RecordReference {
            kind: source.kind as i32,
            table_id: source.table_id.to_string(),
            row_id: row.get("id").cloned().unwrap_or_default(),
            version: row.get("version").cloned().unwrap_or_default(),
        },
        amount,
        currency: currency.into(),
        date,
        payment_reference: optional(&source.reference),
        counterparty: optional(&source.counterparty),
        links: source
            .links
            .iter()
            .filter_map(|column| {
                let value = row.get(&column.physical)?;
                model::id(value).ok()?;
                Some((column.linked?.to_string(), value.clone()))
            })
            .collect(),
    })
}

pub(super) async fn records(
    connection: &mut PgConnection,
    source: &Source,
    binding: &api::Binding,
) -> Result<Vec<Record>, Status> {
    let condition = source.account.as_ref().map_or_else(
        || "$1::TEXT IS NOT NULL".into(),
        |account| format!("record.{}::TEXT = $1", quote(&account.physical)),
    );
    let sql = format!(
        "SELECT (SELECT jsonb_object_agg(field.key, field.value) FROM jsonb_each_text(to_jsonb(record)) field) AS fields FROM {} record WHERE record.deleted = FALSE AND {} ORDER BY record.id LIMIT 100001",
        source.table.read_sql(),
        condition
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&source.account_value)
        .fetch_all(connection)
        .await
        .map_err(crate::error::internal)?;
    if rows.len() > 100_000 {
        return Err(crate::i18n::status(
            tonic::Code::ResourceExhausted,
            "server-d79e83021be9",
        ));
    }
    rows.iter()
        .map(|row| {
            let values: serde_json::Value =
                row.try_get("fields").map_err(crate::error::internal)?;
            let values: HashMap<String, Option<String>> =
                serde_json::from_value(values).map_err(crate::error::internal)?;
            let row = PhysicalRow::from_storage(
                values
                    .into_iter()
                    .map(|(key, value)| (key, value.unwrap_or_default()))
                    .collect(),
            );
            record(source, binding, &row)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(id: i64, physical: &str, kind: &str) -> Column {
        Column {
            id,
            name: format!("Renamed {physical}"),
            physical: physical.into(),
            kind: kind.into(),
            currency: (kind == "money").then(|| "EUR".into()),
            linked: None,
        }
    }

    fn source() -> Source {
        Source {
            kind: api::SourceKind::Ledger,
            table_id: 1,
            table: TableSource {
                schema_id: 2,
                schema: "company".into(),
                relation: "ledger".into(),
                storage: None,
            },
            amount: column(10, "10", "money"),
            credit: Some(column(11, "11", "money")),
            date: column(12, "12", "date"),
            reference: Some(column(13, "13", "text")),
            counterparty: None,
            account: Some(column(14, "14", "link")),
            currency: None,
            flow: api::Flow::DebitCredit,
            account_value: "42".into(),
            links: Vec::new(),
        }
    }

    fn row() -> PhysicalRow<String> {
        PhysicalRow::from_storage(HashMap::from([
            ("id".into(), "9007199254740993".into()),
            ("version".into(), "3".into()),
            ("10".into(), "0.10000000000000000001".into()),
            ("11".into(), "".into()),
            ("12".into(), "2026-09-27".into()),
            ("13".into(), "000123".into()),
            ("14".into(), "42".into()),
            ("Renamed 10".into(), "9999".into()),
        ]))
    }

    #[test]
    fn ledger_bindings_use_physical_columns_and_exact_debit_credit_amounts() {
        let record = record(&source(), &api::Binding::default(), &row()).unwrap();
        assert_eq!(
            record.amount,
            model::decimal("0.10000000000000000001").unwrap()
        );
        assert_eq!(record.payment_reference, "000123");
        assert_eq!(record.reference.row_id, "9007199254740993");
        assert_eq!(record.reference.version, "3");
    }

    #[test]
    fn source_account_and_fixed_currency_cannot_be_relabelled() {
        let mut source = source();
        source.account_value = "43".into();
        assert!(record(&source, &api::Binding::default(), &row()).is_err());
        source.account_value = "42".into();
        source.currency = Some(column(15, "15", "text"));
        let mut row = row();
        row.insert("15".into(), "USD".into());
        assert!(record(&source, &api::Binding::default(), &row).is_err());
    }
}
