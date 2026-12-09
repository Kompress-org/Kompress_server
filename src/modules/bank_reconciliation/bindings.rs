use common::field_type::{AccountingField, FieldType};
use crate::column_types::money as amounts;
use common::proto::kompress::bank_reconciliation as api;
use common::row_currency::{CurrencySource, FillRule, RowCurrency};
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::Status;

use super::model;
use crate::auth::rbac;
use crate::column_types::money::IsoMoney;
use crate::column_types::row_currency::{CurrencySources, currency_on_row};
use crate::catalog::repo::columns::{self as column_repo, StoredColumn};
use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::PhysicalRow,
    table_source::{self, TableSource},
    typed_column::{
        DateColumn, DecimalColumn, LinkColumn, MoneyColumn, ResolvedTable, RowReadable, TextColumn,
    },
};

#[derive(Clone)]
pub(super) struct Column {
    pub stored: StoredColumn,
    pub row_currency: RowCurrency,
}

pub(super) async fn columns(
    connection: &mut PgConnection,
    table: i64,
) -> Result<Vec<Column>, Status> {
    column_repo::by_table(connection, table)
        .await?
        .into_iter()
        .map(|stored| {
            let row_currency = stored_row_currency(
                stored.currency_column.clone(),
                stored.currency_fill.as_deref(),
                stored.currency_source_link.clone(),
                stored.currency_source_column.clone(),
            )
            .map_err(|error| crate::error::internal(sqlx::Error::Decode(error.into())))?;
            Ok(Column { stored, row_currency })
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
        .find(|column| column.stored.id == id)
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
    if !allowed.contains(&column.stored.field_type) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3ee7a344956d",
            &[
                ("v0", format!("{}", column.stored.display_name)),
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
            &[("v0", amount.stored.display_name.clone())],
        )
    };
    if amount.row_currency.amount_source().is_some() {
        return if chosen.is_some() { Err(refused()) } else { Ok(None) };
    }
    let Some(own) = amount.row_currency.stored_currency_column() else {
        return Ok(chosen);
    };
    if chosen.as_ref().is_some_and(|chosen| chosen.stored.physical_name != own) {
        return Err(refused());
    }
    columns
        .iter()
        .find(|column| column.stored.physical_name == own)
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
    pub target: ResolvedTable,
    table: TableSource,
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
    let table_id = model::id(&mapping.table_id)?;
    let columns = columns(connection, table_id).await?;
    let mut source = Source {
        kind: model::kind(mapping.kind)?,
        target: ResolvedTable::from_source(table_id, &table),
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
                column.stored.linked_table_id.is_some_and(|target| {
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
            if credit.stored.id == source.amount.stored.id
                || credit.stored.currency != source.amount.stored.currency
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
        && source.amount.stored.currency.as_deref() != Some(binding.currency.as_str())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-487229237ddf",
        ));
    }
    if let Some(account) = &source.account {
        if account.stored.linked_table_id != Some(model::id(&binding.account_table_id)?) {
            let account_columns =
                self::columns(connection, model::id(&binding.account_table_id)?).await?;
            let linked = column(&account_columns, &binding.account_link_column_id)?;
            if linked.stored.linked_table_id.is_none()
                || linked.stored.linked_table_id != account.stored.linked_table_id
            {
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
        if linked.stored.linked_table_id.is_none() {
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
    let columns = SourceColumns::resolve(source)?;
    let select = columns.select(connection, source).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {select} FROM {} record WHERE record.id = $1 AND record.deleted = FALSE",
        source.table.read_sql(),
    )))
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-3e7e31878638"))?;
    columns.record(source, &row)
}

async fn read_record_data(
    connection: &mut PgConnection,
    table: &TableSource,
    table_id: i64,
    id: i64,
) -> Result<(PgRow, Vec<TableColumnMapping>, Vec<String>), Status> {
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
    row.get(&column.stored.physical_name)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| missing_value(column))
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

enum AmountColumn {
    Money(MoneyColumn),
    Numeric(DecimalColumn),
}

impl AmountColumn {
    fn resolve(column: &Column, table_id: i64) -> Result<Self, Status> {
        if column.stored.field_type.is_money() {
            MoneyColumn::resolve(&column.stored, table_id).map(Self::Money)
        } else {
            DecimalColumn::resolve(&column.stored, table_id).map(Self::Numeric)
        }
        .map_err(|error| error.into_internal(&column.stored.display_name))
    }

    fn read(&self, row: &PgRow, column: &Column, currency: &str) -> Result<Option<IsoMoney>, Status> {
        match self {
            Self::Money(money) => {
                let Some(stored_currency) = column.currency_on_row(row)? else {
                    // A NULL amount can lack a currency. For a present amount,
                    // retain the stored-money error for an incomplete value.
                    return display_value(row, column).map(|_| None);
                };
                if stored_currency != currency {
                    return Err(currency_mismatch());
                }
                money.read_from_row_in(row, money.physical(), &stored_currency)
            }
            Self::Numeric(numeric) => numeric.read_from_row(row, numeric.physical())?
                .map(|amount| amounts::money_from_decimal(amount, currency).map_err(Status::invalid_argument))
                .transpose(),
        }
    }
}

struct SourceColumns {
    amount: AmountColumn,
    credit: Option<AmountColumn>,
    date: DateColumn,
    account: Option<LinkColumn>,
    links: Vec<LinkColumn>,
}

impl SourceColumns {
    fn resolve(source: &Source) -> Result<Self, Status> {
        let table_id = source.target.table_id();
        let link = |column: &Column| {
            LinkColumn::resolve(&column.stored, table_id)
                .map_err(|error| error.into_internal(&column.stored.display_name))
        };
        Ok(Self {
            amount: AmountColumn::resolve(&source.amount, table_id)?,
            credit: source.credit.as_ref()
                .map(|column| AmountColumn::resolve(column, table_id))
                .transpose()?,
            date: DateColumn::resolve(&source.date.stored, table_id)
                .map_err(|error| error.into_internal(&source.date.stored.display_name))?,
            account: source.account.as_ref().map(link).transpose()?,
            links: source.links.iter().map(link).collect::<Result<_, _>>()?,
        })
    }

    async fn select(&self, connection: &mut PgConnection, source: &Source) -> Result<String, Status> {
        let table_id = source.target.table_id();
        let columns = load_table_column_mappings(&mut *connection, table_id, &[])
            .await
            .map_err(crate::error::internal)?;
        let sources = CurrencySources::load(&mut *connection, table_id, &columns).await?;
        let mut select = crate::tables_data::source_string_select(&columns, &[], "record", &sources)?;
        for (index, link) in self.links.iter().enumerate() {
            select.push_str(&format!(", {} AS __bank_link_{index}", link.qualified("record")));
        }
        if let Some(account) = &self.account {
            select.push_str(&format!(", {} AS __bank_account", account.qualified("record")));
        }
        Ok(select)
    }

    fn record(&self, source: &Source, row: &PgRow) -> Result<Record, Status> {
        let currency = match &source.currency {
            Some(column) => Some(display_value(row, column)?),
            None if source.amount.row_currency.amount_source().is_some() => {
                source.amount.currency_on_row(row)?
            }
            None => Some(source.amount.stored.currency.clone().unwrap_or_default()),
        };
        let code = currency.as_deref().unwrap_or_default();
        if let Err(error) = amounts::require_iso_currency_code(code) {
            display_value(row, &source.amount)?;
            if let Some(credit) = &source.credit {
                display_value(row, credit)?;
            }
            return Err(match (&source.currency, currency.as_deref()) {
                (Some(column), Some("")) => missing_value(column),
                (None, None) => crate::i18n::status(tonic::Code::FailedPrecondition, "server-fa12667c0346"),
                _ => Status::invalid_argument(error),
            });
        }
        if source.amount.stored.currency.as_deref()
            .is_some_and(|fixed| !fixed.is_empty() && fixed != code)
        {
            return Err(currency_mismatch());
        }
        if let Some((account, column)) = self.account.as_ref().zip(source.account.as_ref()) {
            let account = account.read_from_row(row, "__bank_account")?
                .ok_or_else(|| missing_value(column))?;
            if account.to_string() != source.account_value {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-1e7503b77869",
                ));
            }
        }
        let amount = self.amount.read(row, &source.amount, code)?;
        let amount = if source.flow == api::Flow::DebitCredit {
            let (credit, column) = self.credit.as_ref().zip(source.credit.as_ref()).ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-2523913722ff")
            })?;
            let debit = amount.map_or_else(|| amounts::zero(code), Ok)?;
            let credit = credit.read(row, column, code)?
                .map_or_else(|| amounts::zero(code), Ok)?;
            if debit.is_negative() || credit.is_negative() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-f83eb8a5e5ea",
                ));
            }
            amounts::subtract(debit, credit)?
        } else {
            model::signed(amount.ok_or_else(|| missing_value(&source.amount))?, source.flow)?
        };
        let date = self.date.read_from_row(row, self.date.physical())?
            .ok_or_else(|| missing_value(&source.date))?;
        if date.year() <= 0 {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-466a497febf5"));
        }
        let optional = |column: &Option<Column>| {
            column.as_ref().map(|column| display_value(row, column)).transpose()
                .map(Option::unwrap_or_default)
        };
        let system = |column: &str| {
            model::id(row.try_get::<&str, _>(column).map_err(crate::error::internal)?)
        };
        let mut links = Vec::new();
        for (index, link) in self.links.iter().enumerate() {
            let alias = format!("__bank_link_{index}");
            if let Some(id) = link.read_from_row(row, &alias)?.filter(|id| *id > 0) {
                links.push((link.target_table_id(), id));
            }
        }
        Ok(Record {
            key: model::RecordKey {
                kind: source.kind,
                table_id: source.target.table_id(),
                row_id: system("id")?,
            },
            revision: system("row_revision")?,
            amount,
            date: date.to_string(),
            payment_reference: optional(&source.reference)?,
            counterparty: optional(&source.counterparty)?,
            links,
        })
    }
}

impl Column {
    fn currency_on_row(&self, row: &PgRow) -> Result<Option<String>, Status> {
        currency_on_row(
            row, &self.stored.field_type, self.stored.currency.as_deref(), &self.row_currency,
        )
    }
}

fn display_value(row: &PgRow, column: &Column) -> Result<String, Status> {
    let stored = &column.stored;
    if stored.field_type == FieldType::Text {
        let text = TextColumn::resolve(stored, stored.table_definition_id)
            .map_err(|error| error.into_internal(&stored.display_name))?;
        return Ok(text.read_from_row(row, text.physical())?.unwrap_or_default());
    }
    let currency = column.currency_on_row(row)?;
    crate::column_types::column_text::column_text(
        row, &stored.physical_name, &stored.physical_name, Some(&stored.field_type),
        currency.as_deref(), crate::column_types::temporal::InstantText::Canonical,
    )
}

fn currency_mismatch() -> Status {
    crate::i18n::status(tonic::Code::FailedPrecondition, "server-90b69d660c14")
}

fn missing_value(column: &Column) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-37f0d7d5600b",
        &[("v0", column.stored.display_name.clone())],
    )
}

pub(super) async fn records(
    connection: &mut PgConnection,
    source: &Source,
) -> Result<Vec<Record>, Status> {
    let columns = SourceColumns::resolve(source)?;
    let condition = columns.account.as_ref().map_or_else(
        || "$1::TEXT IS NOT NULL".into(),
        |account| format!("{}::TEXT = $1", account.qualified("record")),
    );
    let select = columns.select(connection, source).await?;
    let sql = format!(
        "SELECT {select} FROM {} record WHERE record.deleted = FALSE AND {condition} ORDER BY record.id LIMIT 100001",
        source.table.read_sql(),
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
        .map(|row| columns.record(source, row))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::shared::table_source::quote;
    use crate::column_types::row_currency::currency_alias;

    fn column(id: i64, physical: &str, kind: FieldType) -> Column {
        Column {
            stored: StoredColumn {
                id,
                table_definition_id: 1,
                physical_name: physical.into(),
                display_name: format!("Renamed {physical}"),
                currency: kind.is_money().then(|| "EUR".into()),
                linked_table_id: matches!(kind, FieldType::Link(_)).then_some(2),
                field_type: kind,
                currency_column: None,
                currency_fill: None,
                currency_source_link: None,
                currency_source_column: None,
                link_version_column: None,
            },
            row_currency: Default::default(),
        }
    }

    fn source() -> Source {
        let table = TableSource {
            link_paths: None,
            schema_id: 2,
            schema: "company".into(),
            relation: "ledger".into(),
            storage: None,
        };
        Source {
            kind: api::SourceKind::Ledger,
            target: ResolvedTable::from_source(1, &table),
            table,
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

    async fn row(
        pool: &sqlx::PgPool,
        source: &Source,
        source_currency: Option<&str>,
    ) -> PgRow {
        let alias = source.amount.row_currency.currency_key()
            .map(currency_alias)
            .unwrap_or_else(|| "unused".into());
        let sql = format!(
            r#"SELECT '9007199254740993'::text AS id, '3'::text AS row_revision,
                      0.10000000000000000001::numeric AS "10", NULL::numeric AS "11",
                      DATE '2026-09-27' AS "12", '000123'::text AS "13",
                      42::bigint AS __bank_account, 'USD'::text AS "15",
                      9999::numeric AS "Renamed 10", $1::text AS {}"#,
            quote(&alias),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(source_currency)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[sqlx::test(migrations = false)]
    async fn ledger_bindings_use_physical_columns_and_exact_debit_credit_amounts(pool: sqlx::PgPool) {
        let source = source();
        let columns = SourceColumns::resolve(&source).unwrap();
        let record = columns.record(&source, &row(&pool, &source, None).await).unwrap();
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
        amount.stored.currency = None;
        amount.row_currency = common::row_currency::RowCurrency::Amount { currency_column: "mena".into() };
        let own = column(11, "mena", FieldType::Currency);
        let other = column(12, "other", FieldType::Currency);
        let columns = [amount.clone(), own.clone(), other.clone()];
        let read_from = |chosen: Option<Column>| {
            amount_currency_column(&amount, chosen, &columns)
                .map(|column| column.map(|column| column.stored.physical_name))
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
        assert_eq!(kept.unwrap().stored.physical_name, "other");
        assert!(amount_currency_column(&amount, None, &columns).unwrap().is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn a_source_amount_is_reconciled_in_its_resolved_currency(pool: sqlx::PgPool) {
        let mut source = source();
        source.amount.stored.currency = None;
        source.amount.row_currency = common::row_currency::RowCurrency::SourceAmount {
            field: "Mena".into(),
            source: common::row_currency::CurrencySource {
                link_column: "14".into(), source_column: "currency".into(),
            },
        };
        source.credit.as_mut().unwrap().stored.currency = None;
        source.credit.as_mut().unwrap().row_currency = source.amount.row_currency.clone();
        assert!(amount_currency_column(&source.amount, None, &[]).unwrap().is_none());
        assert!(amount_currency_column(&source.amount, Some(column(15, "other", FieldType::Currency)), &[]).is_err());
        let columns = SourceColumns::resolve(&source).unwrap();
        assert!(columns.record(&source, &row(&pool, &source, None).await).is_err());
        let record = columns.record(&source, &row(&pool, &source, Some("USD")).await).unwrap();
        assert_eq!(record.currency(), "USD");
        assert_eq!(record.amount, amounts::money("0.10000000000000000001", "USD").unwrap());
    }

    #[sqlx::test(migrations = false)]
    async fn source_account_and_fixed_currency_cannot_be_relabelled(pool: sqlx::PgPool) {
        let mut source = source();
        source.account_value = "43".into();
        let columns = SourceColumns::resolve(&source).unwrap();
        let row = row(&pool, &source, None).await;
        assert!(columns.record(&source, &row).is_err());
        source.account_value = "42".into();
        source.currency = Some(column(15, "15", FieldType::Text));
        assert!(columns.record(&source, &row).is_err());
    }
}
