//! Saves a calculated invoice into the invoice tables of a profile.

use std::collections::{BTreeMap, HashMap};

use invoice_calculation::{Adjustment, AdjustmentKind, Field, Invoice, Values};
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::draft::{EURO, text};
use crate::auth::rbac::{action, guard};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::tables_data::operations::computed_value::ComputedValues;
use crate::tables_data::operations::post_table_data::{IncomingRow, TransactionalInsert};
use crate::tables_data::operations::row_batch::RowBatch;

pub(super) const INVOICES: &str = "einvoices";
const PARTIES: &str = "einvoice_parties";
const LINES: &str = "einvoice_lines";
const LINE_ADJUSTMENTS: &str = "einvoice_line_adjustments";
const REFERENCES: &str = "einvoice_references";
const PAYMENTS: &str = "einvoice_payments";
const ADJUSTMENTS: &str = "einvoice_adjustments";
const VAT: &str = "einvoice_vat";

const COMMERCIAL_INVOICE: &str = "380";

pub(super) struct Writer<'a> {
    pub profile: &'a str,
    pub role: &'a str,
    pub actor: Uuid,
    pub timezone: &'a str,
}

/// One row to insert, by public column name. Blank values are left out.
#[derive(Default)]
struct NewRow {
    texts: BTreeMap<&'static str, String>,
    links: Vec<(&'static str, i64)>,
}

impl NewRow {
    fn from_values(values: &Values) -> Self {
        let mut row = Self::default();
        for (field, value) in values {
            row.set(field.name(), value.clone());
        }
        row
    }

    fn set(&mut self, column: &'static str, value: impl Into<String>) {
        self.texts.insert(column, value.into());
    }

    fn set_amount(&mut self, column: &'static str, amount: Decimal) {
        self.set(column, amount.to_string());
    }

    fn link(mut self, column: &'static str, id: i64) -> Self {
        self.links.push((column, id));
        self
    }
}

struct InvoiceTable {
    name: &'static str,
    names: ColumnNames,
    columns: HashMap<String, TableColumnMapping>,
}

impl InvoiceTable {
    async fn open(
        connection: &mut PgConnection,
        writer: &Writer<'_>,
        schema_id: i64,
        name: &'static str,
    ) -> Result<Self, Status> {
        let id = table_id(connection, schema_id, name).await?;
        guard::authorize_catalogue_on(connection, writer.role, id, action::INSERT).await?;
        let columns = load_table_column_mappings(connection, id, &[]).await.map_err(crate::error::internal)?;
        Ok(Self {
            name,
            names: ColumnNames::from_mappings(&columns)?,
            columns: columns.into_iter().map(|column| (column.physical_name.clone(), column)).collect(),
        })
    }

    fn column(&self, name: &str) -> Result<&TableColumnMapping, Status> {
        let physical = self.names.physical(name).map_err(|_| tables_unusable(&format!("{}.{name}", self.name)))?;
        Ok(&self.columns[physical])
    }

    async fn insert(&self, batch: &mut RowBatch<'_>, writer: &Writer<'_>, row: NewRow) -> Result<i64, Status> {
        let mut cells = HashMap::new();
        for (name, value) in row.texts.iter().filter(|(_, value)| !value.is_empty()) {
            let column = self.column(name)?;
            let cell =
                Cell::parse_import(value, &column.field_type, column.currency.as_deref(), &column.display_name, false)?;
            cells.insert(column.physical_name.clone(), cell);
        }
        for (name, id) in row.links {
            cells.insert(self.column(name)?.physical_name.clone(), Cell::Link { id, version: None });
        }
        batch
            .insert(TransactionalInsert {
                profile_name: writer.profile.to_owned(),
                table_name: self.name.to_owned(),
                row: IncomingRow::MappedInputs(PhysicalRow::from_storage(cells)),
                computed: ComputedValues::Server,
                actor: writer.actor,
                user_timezone: writer.timezone.to_owned(),
                phone_country: None,
            })
            .await
    }
}

fn tables_unusable(what: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-invoice-source-tables",
        &[("v0", what.to_owned())],
    )
}

pub(super) async fn table_id(connection: &mut PgConnection, schema_id: i64, name: &str) -> Result<i64, Status> {
    crate::catalog::repo::tables::local_id_in_schema(connection, schema_id, name)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| tables_unusable(name))
}

/// Inserts every row of the invoice through the ordinary record path and
/// returns the invoice's id. The caller commits.
pub(super) async fn insert(
    batch: &mut RowBatch<'_>,
    writer: &Writer<'_>,
    schema_id: i64,
    invoice: &Invoice,
) -> Result<i64, Status> {
    let currency = text(&invoice.header, Field::CurrencyCode);
    let parties = InvoiceTable::open(batch.connection(), writer, schema_id, PARTIES).await?;
    let mut seller = NewRow::from_values(&invoice.seller);
    seller.set("Tax registration", invoice.seller_tax_registration.clone().unwrap_or_default());
    let seller = parties.insert(batch, writer, seller).await?;
    let buyer = parties.insert(batch, writer, NewRow::from_values(&invoice.buyer)).await?;

    let invoices = InvoiceTable::open(batch.connection(), writer, schema_id, INVOICES).await?;
    let header = header_row(invoice).link("Seller", seller).link("Buyer", buyer);
    let invoice_id = invoices.insert(batch, writer, header).await?;

    let lines = InvoiceTable::open(batch.connection(), writer, schema_id, LINES).await?;
    let mut line_adjustments = Vec::new();
    for (index, line) in invoice.lines.iter().enumerate() {
        let mut row = NewRow::from_values(&line.values);
        row.set("Line ID", (index + 1).to_string());
        row.set_amount("Line amount", line.amount);
        let line_id = lines.insert(batch, writer, row.link("Invoice", invoice_id)).await?;
        line_adjustments.extend(line.adjustments.iter().map(|adjustment| {
            let mut row = adjustment_row(adjustment);
            row.set("Currency code", currency);
            row.link("Line", line_id)
        }));
    }
    let owned = |row: NewRow| row.link("Invoice", invoice_id);
    let vat = invoice.vat.iter().map(|part| {
        let mut row = NewRow::default();
        row.set("VAT category", part.category.code());
        row.set("VAT rate", part.rate.map(|rate| rate.to_string()).unwrap_or_default());
        row.set_amount("Taxable amount", part.taxable);
        row.set_amount("Tax amount", part.tax);
        if let Some(exemption) = &part.exemption {
            row.set("Exemption reason", exemption.reason.clone());
            row.set("Exemption reason code", exemption.code.unwrap_or_default());
        }
        owned(row)
    });
    for (table, rows) in [
        (LINE_ADJUSTMENTS, line_adjustments),
        (REFERENCES, invoice.references.iter().map(|values| owned(NewRow::from_values(values))).collect()),
        (PAYMENTS, invoice.payments.iter().map(|values| owned(NewRow::from_values(values))).collect()),
        (ADJUSTMENTS, invoice.adjustments.iter().map(|adjustment| owned(adjustment_row(adjustment))).collect()),
        (VAT, vat.collect()),
    ] {
        // A table the invoice has nothing for needs no access either.
        if rows.is_empty() {
            continue;
        }
        let table = InvoiceTable::open(batch.connection(), writer, schema_id, table).await?;
        for row in rows {
            table.insert(batch, writer, row).await?;
        }
    }
    Ok(invoice_id)
}

fn header_row(invoice: &Invoice) -> NewRow {
    let mut row = NewRow::from_values(&invoice.header);
    // EN 16931 states the tax point date only when it is not the issue date.
    if text(&invoice.header, Field::TaxPointDate) == text(&invoice.header, Field::IssueDate) {
        row.set(Field::TaxPointDate.name(), "");
    }
    row.set("Type code", COMMERCIAL_INVOICE);
    if let Some(vat_in_eur) = invoice.vat_in_eur {
        row.set("VAT currency", EURO);
        row.set_amount(Field::VatTotalInEur.name(), vat_in_eur);
    }
    let totals = &invoice.totals;
    for (column, amount) in [
        ("Line total", Some(totals.lines)),
        ("Allowances", Some(totals.allowances)),
        ("Charges", Some(totals.charges)),
        ("Tax exclusive total", Some(totals.tax_exclusive)),
        ("Tax total", Some(totals.tax)),
        ("Tax inclusive total", Some(totals.tax_inclusive)),
        (Field::PaidAmount.name(), totals.paid),
        (Field::Rounding.name(), totals.rounding),
        ("Payable amount", Some(totals.payable)),
    ] {
        if let Some(amount) = amount {
            row.set_amount(column, amount);
        }
    }
    row
}

fn adjustment_row(adjustment: &Adjustment) -> NewRow {
    let mut row = NewRow::from_values(&adjustment.values);
    row.set("Charge", (adjustment.kind == AdjustmentKind::Charge).to_string());
    row.set_amount(Field::Amount.name(), adjustment.amount);
    if let Some(base) = adjustment.base {
        row.set_amount(Field::BaseAmount.name(), base);
    }
    row
}
