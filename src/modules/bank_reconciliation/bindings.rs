use common::field_type::{AccountingField, FieldType};
use crate::column_types::money as amounts;
use common::proto::komp_ac::bank_reconciliation as api;
use common::row_currency::{CurrencySource, FillRule, RowCurrency};
use sqlx::PgConnection;
use tonic::Status;

use super::model;
use crate::auth::rbac;
use crate::column_types::money::IsoMoney;
use crate::catalog::shared::{
    row_data::PhysicalRow,
    table_source::{self, TableSource, quote},
};

#[derive(Clone)]
pub(super) struct Column {
    pub id: i64,
    pub name: String,
    pub physical: String,
    pub kind: FieldType,
    pub currency: Option<String>,
    pub row_currency: RowCurrency,
    pub linked: Option<i64>,
}

pub(super) async fn columns(
    connection: &mut PgConnection,
    table: i64,
) -> Result<Vec<Column>, Status> {
    sqlx::query!(
        "SELECT c.id, c.display_name, c.physical_name, c.field_type, c.currency, c.currency_column,
                c.currency_fill, c.currency_source_link, c.currency_source_column, link.linked_table_id AS \"linked_table_id?\"
         FROM table_definition_columns c LEFT JOIN table_definition_links link ON link.column_id = c.id
         WHERE c.table_definition_id = $1 ORDER BY c.ordinal",
        table,
    )
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|row| {
        let kind = FieldType::parse(&row.field_type).map_err(|error| {
            crate::error::internal(sqlx::Error::ColumnDecode {
                index: "field_type".into(),
                source: Box::new(error),
            })
        })?;
        let row_currency = stored_row_currency(
            row.currency_column,
            row.currency_fill.as_deref(),
            row.currency_source_link,
            row.currency_source_column,
        )
        .map_err(|error| crate::error::internal(sqlx::Error::Decode(error.into())))?;
        Ok(Column {
            id: row.id,
            name: row.display_name,
            physical: row.physical_name,
            kind,
            currency: row.currency,
            row_currency,
            linked: row.linked_table_id,
        })
    })
    .collect()
}

fn stored_row_currency(
    currency_column: Option<String>,
    fill: Option<&str>,
    source_link: Option<String>,
    source_column: Option<String>,
) -> Result<RowCurrency, String> {
    let source = || match (source_link, source_column) {
        (Some(link_column), Some(source_column)) => Ok(CurrencySource { link_column, source_column }),
        _ => Err("A currency filled from a source must name that source".to_string()),
    };
    match (currency_column, fill) {
        (None, None) => Ok(RowCurrency::None),
        (Some(currency_column), None) => Ok(RowCurrency::Amount { currency_column }),
        (None, Some("manual")) => Ok(RowCurrency::Currency { fill: FillRule::Manual }),
        (None, Some("default_from_source")) => Ok(RowCurrency::Currency {
            fill: FillRule::DefaultFromSource { source: source()? },
        }),
        (Some(field), Some("locked_to_source")) => Ok(RowCurrency::SourceAmount {
            field,
            source: source()?,
        }),
        (None, Some("locked_to_source")) => {
            Err("A currency taken from a source is not stored in a column".to_string())
        }
        (None, Some(other)) => Err(format!("Unknown currency fill '{other}'")),
        (Some(_), Some(_)) => Err("A column is either an amount or a currency".to_string()),
    }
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

fn require_type(column: &Column, allowed: &[FieldType]) -> Result<(), Status> {
    if !allowed.contains(&column.kind) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3ee7a344956d",
            &[
                ("v0", format!("{}", column.name)),
                (
                    "v1",
                    allowed.iter().map(ToString::to_string).collect::<Vec<_>>().join(" or "),
                ),
            ],
        ));
    }
    Ok(())
}

/// The column a source reads its currency from. An amount with its own currency
/// column can only be read in that one, whatever the binding chose.
fn amount_currency_column(
    amount: &Column,
    chosen: Option<Column>,
    columns: &[Column],
) -> Result<Option<Column>, Status> {
    let refused = || {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-row-currency-other-column",
            &[("v0", amount.name.clone())],
        )
    };
    if amount.row_currency.amount_source().is_some() {
        return if chosen.is_some() { Err(refused()) } else { Ok(None) };
    }
    let Some(own) = amount.row_currency.stored_currency_column() else {
        return Ok(chosen);
    };
    if chosen.as_ref().is_some_and(|chosen| chosen.physical != own) {
        return Err(refused());
    }
    columns
        .iter()
        .find(|column| column.physical == own)
        .cloned()
        .map(Some)
        .ok_or_else(refused)
}

async fn table(
    connection: &mut PgConnection,
    schema: i64,
    role: Option<&str>,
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
    // Row writes check structure only; every reader authorizes its own role.
    if let Some(role) = role {
        rbac::authorize_catalogue_read_on(&mut *connection, role, id).await?;
    }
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
    role: Option<&str>,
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
    require_type(&source.amount, &[FieldType::Money, FieldType::Numeric])?;
    require_type(&source.date, &[FieldType::Date])?;
    match (&source.credit, source.flow) {
        (Some(credit), api::Flow::DebitCredit) => {
            require_type(credit, &[FieldType::Money, FieldType::Numeric])?;
            if credit.id == source.amount.id
                || credit.currency != source.amount.currency
                || credit.row_currency != source.amount.row_currency
            {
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
            &[
                FieldType::Text,
                FieldType::Currency,
                FieldType::Accounting(AccountingField::AccountCurrency),
            ],
        )?;
    }
    source.currency = amount_currency_column(&source.amount, source.currency.take(), &columns)?;
    if source.currency.is_none()
        && source.amount.row_currency.amount_source().is_none()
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
                model::id(&binding.account_table_id)?,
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

/// Checks the account part of a binding and refreshes its IBAN and currency
/// from the bound account record. Sources are checked separately so each
/// configuration row can be written on its own.
pub(super) async fn validate_account(
    connection: &mut PgConnection,
    schema: i64,
    role: Option<&str>,
    binding: &mut api::Binding,
) -> Result<(), Status> {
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
    require_type(&iban, &[FieldType::Iban, FieldType::Text])?;
    require_type(
        &currency,
        &[FieldType::Text, FieldType::Accounting(AccountingField::AccountCurrency)],
    )?;
    let row = read_record(
        connection,
        &account_table,
        model::id(&binding.account_table_id)?,
        model::id(&binding.account_row_id)?,
    )
    .await?;
    binding.iban = model::iban(text(&row, &iban)?)?;
    binding.currency = text(&row, &currency)?.into();
    crate::column_types::money::require_iso_currency_code(&binding.currency)
        .map_err(Status::invalid_argument)?;
    model::date(&binding.ledger_start_date)?;
    if !binding.account_link_column_id.is_empty() {
        let linked = column(&columns, &binding.account_link_column_id)?;
        if linked.linked.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-475b6b333a73",
            ));
        }
        model::id(text(&row, &linked)?)?;
    }
    Ok(())
}

pub(super) async fn validate_source(
    connection: &mut PgConnection,
    schema: i64,
    role: Option<&str>,
    binding: &api::Binding,
    mapping: &api::SourceBinding,
) -> Result<(), Status> {
    if binding.sources.len() > 32 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3d0ab8ed3f06",
        ));
    }
    source(connection, schema, role, binding, mapping).await?;
    if binding.sources.iter().any(|other| {
        other.id != mapping.id && other.kind == mapping.kind && other.table_id == mapping.table_id
    }) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d8dbdff634e7",
        ));
    }
    Ok(())
}

async fn validate(
    connection: &mut PgConnection,
    schema: i64,
    role: Option<&str>,
    binding: &mut api::Binding,
) -> Result<(), Status> {
    validate_account(connection, schema, role, binding).await?;
    for mapping in &binding.sources {
        validate_source(connection, schema, role, binding, mapping).await?;
    }
    Ok(())
}

pub(super) async fn authorize(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
) -> Result<(), Status> {
    let mut current = binding.clone();
    validate(connection, schema, Some(role), &mut current).await?;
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
    table(connection, schema, Some(role), &binding.account_table_id).await?;
    for source in &binding.sources {
        table(connection, schema, Some(role), &source.table_id).await?;
    }
    Ok(())
}

pub(super) async fn read_record(
    connection: &mut PgConnection,
    table: &TableSource,
    table_id: i64,
    id: i64,
) -> Result<PhysicalRow<String>, Status> {
    let (row, columns, extra) = read_record_data(connection, table, table_id, id).await?;
    crate::tables_data::source_row_strings(&row, &columns, &extra)
}

pub(super) async fn read_source_record(
    connection: &mut PgConnection,
    source: &Source,
    id: i64,
) -> Result<Record, Status> {
    let (row, columns, extra) = read_record_data(connection, &source.table, source.table_id, id).await?;
    let currency = crate::column_types::row_currency::currency_on_row(
        &row, &source.amount.kind, source.amount.currency.as_deref(), &source.amount.row_currency,
    )?;
    record(source, &crate::tables_data::source_row_strings(&row, &columns, &extra)?, currency.as_deref())
}

async fn read_record_data(
    connection: &mut PgConnection,
    table: &TableSource,
    table_id: i64,
    id: i64,
) -> Result<(sqlx::postgres::PgRow, Vec<crate::catalog::shared::column_mapping::TableColumnMapping>, Vec<String>), Status> {
    let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection,
        table_id,
        &[],
    )
    .await
    .map_err(crate::error::internal)?;
    let sources = crate::column_types::row_currency::CurrencySources::load(
        &mut *connection, table_id, &columns,
    ).await?;
    let extra = crate::tables_data::source_extra_columns(&mut *connection, table_id).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} record WHERE record.id = $1 AND record.deleted = FALSE",
        crate::tables_data::source_string_select(&columns, &extra, "record", &sources)?,
        table.read_sql(),
    )))
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-3e7e31878638"))?;
    Ok((row, columns, extra))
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
    pub key: model::RecordKey,
    /// The row revision, which advances with every edit of the row. Only a
    /// confirm compares it, to refuse a decision made on a row that changed
    /// since it was shown.
    pub revision: i64,
    pub amount: IsoMoney,
    pub date: String,
    pub payment_reference: String,
    pub counterparty: String,
    /// The table and row each link column points at.
    pub links: Vec<(i64, i64)>,
}

impl Record {
    pub fn currency(&self) -> &'static str {
        self.amount.currency().iso_alpha_code
    }

    pub fn reference(&self) -> api::RecordReference {
        self.key.reference(self.revision)
    }
}

pub(super) fn record(
    source: &Source,
    row: &PhysicalRow<String>,
    source_currency: Option<&str>,
) -> Result<Record, Status> {
    let currency = match &source.currency {
        Some(column) => text(row, column)?,
        None if source.amount.row_currency.amount_source().is_some() => source_currency
            .ok_or_else(|| Status::failed_precondition("The amount's source has no currency"))?,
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
                .map(|value| amounts::money(value, currency))
                .transpose()?
                .map_or_else(|| amounts::zero(currency), Ok)
        };
        let debit = optional_amount(&source.amount)?;
        let credit = optional_amount(source.credit.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-2523913722ff")
        })?)?;
        if debit.is_negative() || credit.is_negative() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-f83eb8a5e5ea",
            ));
        }
        amounts::subtract(debit, credit)?
    } else {
        model::signed(amounts::money(text(row, &source.amount)?, currency)?, source.flow)?
    };
    let date = model::date(text(row, &source.date)?)?.to_string();
    let optional = |column: &Option<Column>| {
        column
            .as_ref()
            .and_then(|column| row.get(&column.physical))
            .cloned()
            .unwrap_or_default()
    };
    let system = |column: &str| model::id(row.get(column).map(String::as_str).unwrap_or_default());
    Ok(Record {
        key: model::RecordKey {
            kind: source.kind,
            table_id: source.table_id,
            row_id: system("id")?,
        },
        revision: system("row_revision")?,
        amount,
        date,
        payment_reference: optional(&source.reference),
        counterparty: optional(&source.counterparty),
        links: source
            .links
            .iter()
            .filter_map(|column| {
                let value = row.get(&column.physical)?;
                Some((column.linked?, model::id(value).ok()?))
            })
            .collect(),
    })
}

pub(super) async fn records(
    connection: &mut PgConnection,
    source: &Source,
) -> Result<Vec<Record>, Status> {
    let condition = source.account.as_ref().map_or_else(
        || "$1::TEXT IS NOT NULL".into(),
        |account| format!("record.{}::TEXT = $1", quote(&account.physical)),
    );
    let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection,
        source.table_id,
        &[],
    )
    .await
    .map_err(crate::error::internal)?;
    let sources = crate::column_types::row_currency::CurrencySources::load(
        &mut *connection, source.table_id, &columns,
    ).await?;
    let extra = crate::tables_data::source_extra_columns(&mut *connection, source.table_id).await?;
    let sql = format!(
        "SELECT {} FROM {} record WHERE record.deleted = FALSE AND {} ORDER BY record.id LIMIT 100001",
        crate::tables_data::source_string_select(&columns, &extra, "record", &sources)?,
        source.table.read_sql(),
        condition,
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
            let currency = crate::column_types::row_currency::currency_on_row(
                row, &source.amount.kind, source.amount.currency.as_deref(), &source.amount.row_currency,
            )?;
            let row = crate::tables_data::source_row_strings(row, &columns, &extra)?;
            record(source, &row, currency.as_deref())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn column(id: i64, physical: &str, kind: FieldType) -> Column {
        Column {
            id,
            name: format!("Renamed {physical}"),
            physical: physical.into(),
            kind: kind.clone(),
            currency: kind.is_money().then(|| "EUR".into()),
            row_currency: Default::default(),
            linked: None,
        }
    }

    fn source() -> Source {
        Source {
            kind: api::SourceKind::Ledger,
            table_id: 1,
            table: TableSource {
                link_paths: None,
                schema_id: 2,
                schema: "company".into(),
                relation: "ledger".into(),
                storage: None,
            },
            amount: column(10, "10", FieldType::Money),
            credit: Some(column(11, "11", FieldType::Money)),
            date: column(12, "12", FieldType::Date),
            reference: Some(column(13, "13", FieldType::Text)),
            counterparty: None,
            account: Some(column(14, "14", FieldType::Link("accounts".into()))),
            currency: None,
            flow: api::Flow::DebitCredit,
            account_value: "42".into(),
            links: Vec::new(),
        }
    }

    fn row() -> PhysicalRow<String> {
        PhysicalRow::from_storage(HashMap::from([
            ("id".into(), "9007199254740993".into()),
            ("row_revision".into(), "3".into()),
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
        let record = record(&source(), &row(), None).unwrap();
        assert_eq!(
            record.amount,
            amounts::money("0.10000000000000000001", "EUR").unwrap()
        );
        assert_eq!(record.payment_reference, "000123");
        assert_eq!(record.key.row_id, 9007199254740993);
        assert_eq!(record.revision, 3);
    }

    #[test]
    fn a_per_row_amount_is_only_read_in_its_own_currency_column() {
        let mut amount = column(10, "price", FieldType::Money);
        amount.currency = None;
        amount.row_currency = common::row_currency::RowCurrency::Amount { currency_column: "mena".into() };
        let own = column(11, "mena", FieldType::Currency);
        let other = column(12, "other", FieldType::Currency);
        let columns = [amount.clone(), own.clone(), other.clone()];
        let read_from = |chosen: Option<Column>| {
            amount_currency_column(&amount, chosen, &columns)
                .map(|column| column.map(|column| column.physical))
        };

        assert_eq!(read_from(None).unwrap().as_deref(), Some("mena"));
        assert_eq!(read_from(Some(own)).unwrap().as_deref(), Some("mena"));
        assert!(read_from(Some(other)).is_err());
    }

    #[test]
    fn a_fixed_amount_keeps_the_column_the_binding_chose() {
        let amount = column(10, "price", FieldType::Money);
        let other = column(12, "other", FieldType::Text);
        let columns = [amount.clone(), other.clone()];

        let kept = amount_currency_column(&amount, Some(other), &columns).unwrap();
        assert_eq!(kept.unwrap().physical, "other");
        assert!(amount_currency_column(&amount, None, &columns).unwrap().is_none());
    }

    #[test]
    fn a_source_amount_is_reconciled_in_its_resolved_currency() {
        let mut source = source();
        source.amount.currency = None;
        source.amount.row_currency = common::row_currency::RowCurrency::SourceAmount {
            field: "Mena".into(),
            source: common::row_currency::CurrencySource {
                link_column: "14".into(), source_column: "currency".into(),
            },
        };
        source.credit.as_mut().unwrap().currency = None;
        source.credit.as_mut().unwrap().row_currency = source.amount.row_currency.clone();
        assert!(amount_currency_column(&source.amount, None, &[]).unwrap().is_none());
        assert!(amount_currency_column(&source.amount, Some(column(15, "other", FieldType::Currency)), &[]).is_err());
        assert!(record(&source, &row(), None).is_err());
        let record = record(&source, &row(), Some("USD")).unwrap();
        assert_eq!(record.currency(), "USD");
        assert_eq!(record.amount, amounts::money("0.10000000000000000001", "USD").unwrap());
    }

    #[test]
    fn source_account_and_fixed_currency_cannot_be_relabelled() {
        let mut source = source();
        source.account_value = "43".into();
        assert!(record(&source, &row(), None).is_err());
        source.account_value = "42".into();
        source.currency = Some(column(15, "15", FieldType::Text));
        let mut row = row();
        row.insert("15".into(), "USD".into());
        assert!(record(&source, &row, None).is_err());
    }
}
