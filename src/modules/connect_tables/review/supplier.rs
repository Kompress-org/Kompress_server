//! A reviewed purchase links a directory company first, then a contact of
//! that company. The received document is evidence, never a directory update.

use super::data::{Filter, Record, Relation};
use super::evaluate::Eval;
use super::select::Selection;
use super::*;
use crate::column_types::iban::{normalize_iban, plain_iban};
use crate::modules::{companies_sk, einvoicing};
use common::company_registry::DIRECTORY_TABLE;
use common::proto::kompress::companies::{CompanyDetails, CompanySuggestion};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Default)]
pub(super) enum Action {
    #[default]
    Ordinary,
    Link,
    Register(Box<CompanySuggestion>),
    Choose(String),
    Contact { account: Option<i64>, offer: Account },
}

pub(super) enum Account {
    Absent,
    Supplier(String),
    Check,
}

impl Action {
    pub fn account(&self, column: i64) -> bool {
        matches!(self, Self::Contact { account, .. } if Some(column) == *account)
    }

    pub fn review(&self, column: i64, before: Option<&Cell>, value: &mut Cell, display: &mut String) {
        let Self::Contact { account, offer } = self else { return };
        let saved = before.filter(|old| !old.is_empty());
        if Some(column) == *account {
            // Neither an accepted difference nor a typed override may turn a
            // withheld account into a supplier account during this transfer.
            let check = match offer {
                Account::Absent => false,
                Account::Supplier(iban) => saved.is_some_and(|old| plain_iban(&old.to_string()) != *iban),
                Account::Check => true,
            };
            *value = match offer {
                Account::Supplier(iban) => Cell::Text(iban.clone()),
                _ => Cell::Empty,
            };
            if check {
                if !display.is_empty() {
                    display.push('\n');
                }
                display.push_str(&crate::i18n::text("server-connect-review-account"));
            }
        }
        if let Some(old) = saved {
            value.clone_from(old);
        }
    }
}

pub(super) fn show_registered(
    out: &mut api::ReviewTarget,
    relation: &Relation,
    target: &api::Target,
    details: &CompanyDetails,
) -> Result<()> {
    out.display = format!("RPO · {}", describe(details));
    for pair in &target.pairs {
        let column = need(&pair.column)?;
        let field = relation.column(column.id)?;
        let text = match field.physical_name.as_str() {
            "name" => &details.name,
            "registration_number" => &details.registration_number,
            "country_code" => &details.country_code,
            "street" => &details.street,
            "postal_code" => &details.postal_code,
            "city" => &details.city,
            "vat_id" => &details.vat_id,
            "tax_id" => &details.tax_id,
            _ => continue,
        };
        let shown = field.preview_value(&Cell::Text(text.clone()));
        out.cells.push(api::Cell {
            column: Some(column.clone()),
            state: api::CellState::Same.into(),
            before: Some(shown.clone()),
            after: Some(shown),
            ..Default::default()
        });
    }
    Ok(())
}

const TYPE: &str = "cbc:InvoiceTypeCode";
const PROCESS: &str = "cbc:ProfileID";
const SPEC: &str = "cbc:CustomizationID";
const NAME: &str = "cac:AccountingSupplierParty/cac:Party/cac:PartyLegalEntity/cbc:RegistrationName";
const REGISTRATION: &str = "cac:AccountingSupplierParty/cac:Party/cac:PartyLegalEntity/cbc:CompanyID";
const COUNTRY: &str = "cac:AccountingSupplierParty/cac:Party/cac:PostalAddress/cac:Country/cbc:IdentificationCode";
const SCHEME: &str = "cac:AccountingSupplierParty/cac:Party/cac:PartyLegalEntity/cbc:CompanyID/@schemeID";
const ENDPOINT: &str = "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID";
const ROUTING: &str = "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID/@schemeID";
const TAX: &str = "cac:AccountingSupplierParty/cac:Party/cac:PartyTaxScheme/cbc:CompanyID";
const TAX_SCHEME: &str = "cac:AccountingSupplierParty/cac:Party/cac:PartyTaxScheme/cac:TaxScheme/cbc:ID";
const PAYEE: [&str; 3] = [
    "cac:PayeeParty/cac:PartyName/cbc:Name",
    "cac:PayeeParty/cac:PartyLegalEntity/cbc:CompanyID",
    "cac:PayeeParty/cac:PartyIdentification/cbc:ID",
];
const ACCOUNT: &str = "cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:ID";
const DEBIT: &str = "cac:PaymentMeans/cac:PaymentMandate/cac:PayerFinancialAccount/cbc:ID";
const MEANS: &str = "cac:PaymentMeans/cbc:PaymentMeansCode";

struct Fields(HashMap<String, i64>);

impl Fields {
    fn read<'a>(&self, row: &'a Record, path: &str) -> Option<&'a str> {
        match row.cells.get(self.0.get(path)?)? {
            Cell::Text(s) => Some(s.trim()),
            Cell::Empty => Some(""),
            _ => None,
        }
    }
}

fn child(pair: &api::Pair) -> Option<&api::Child> {
    match pair.value.as_ref()?.kind.as_ref()? {
        api::value::Kind::Child(child) => Some(child),
        _ => None,
    }
}

async fn children(eval: &mut Eval<'_, '_>, child: &api::Child) -> Result<Vec<Record>> {
    let via = need(&child.via)?;
    eval.store.rows(need(&via.table)?.id, Filter::linked(via, eval.source.id)).await
}

async fn account(eval: &mut Eval<'_, '_>, fields: &Fields, source: &api::Child) -> Result<Account> {
    let root = eval.source;
    let payments = children(eval, source).await?;
    if payments.is_empty() {
        return Ok(Account::Absent);
    }
    if fields.read(root, TYPE) != Some("380")
        || [SPEC, PROCESS].iter().any(|key| fields.read(root, key).is_none_or(|v| v.contains(":selfbilling:")))
        || PAYEE.iter().any(|key| fields.read(root, key) != Some(""))
        || fields.0.get(ACCOUNT) != Some(&need(&source.column)?.id)
    {
        return Ok(Account::Check);
    }
    let mut ibans = BTreeSet::new();
    for row in &payments {
        if fields.read(row, DEBIT) != Some("") {
            return Ok(Account::Check);
        }
        let Some(raw) = fields.read(row, ACCOUNT) else { return Ok(Account::Check) };
        if raw.is_empty() {
            continue;
        }
        let Ok(iban) = normalize_iban(raw) else { return Ok(Account::Check) };
        if !matches!(fields.read(row, MEANS), Some("30" | "58" | "")) {
            return Ok(Account::Check);
        }
        ibans.insert(iban.electronic);
    }
    let Some(iban) = ibans.pop_first() else { return Ok(Account::Absent) };
    if !ibans.is_empty() || !einvoicing::supplier_account_allowed(eval.store.db, root.table, root.id, &iban).await? {
        return Ok(Account::Check);
    }
    Ok(Account::Supplier(iban))
}

fn describe(d: &CompanyDetails) -> String {
    [&d.name, &d.country_code, &d.registration_number, &d.tax_id, &d.vat_id]
        .into_iter().map(String::as_str).filter(|s| !s.is_empty()).collect::<Vec<_>>().join(" · ")
}

fn agrees(invoice: &CompanyDetails, company: &CompanyDetails) -> bool {
    !invoice.country_code.is_empty() && invoice.country_code == company.country_code
        && !invoice.registration_number.is_empty() && invoice.registration_number == company.registration_number
        && [(&invoice.tax_id, &company.tax_id), (&invoice.vat_id, &company.vat_id)]
            .into_iter().all(|(a, b)| a.is_empty() || b.is_empty() || a.eq_ignore_ascii_case(b))
}

async fn resolve(
    eval: &mut Eval<'_, '_>,
    company: &api::Target,
    pick: &mut Selection,
    fields: &Fields,
) -> Result<bool> {
    let table = need(&company.table)?.id;
    let directory = eval.store.relation(table).await?;
    let column = |key: &str| directory.columns.iter().find(|c| c.physical_name == key).map(|c| c.id).ok_or_else(invalid);
    let read = |cells: &BTreeMap<i64, Cell>| -> Result<CompanyDetails> {
        let get = |key: &str| -> Result<String> {
            Ok(cells.get(&column(key)?).map(|c| c.to_string().trim().to_owned()).unwrap_or_default())
        };
        Ok(CompanyDetails {
            name: get("name")?,
            country_code: get("country_code")?,
            registration_number: get("registration_number")?,
            tax_id: get("tax_id")?,
            vat_id: get("vat_id")?,
            ..Default::default()
        })
    };
    // Read every tax row below. A scalar Child expression alone loses the
    // distinction between a missing identifier and several different ones.
    let mut invoice = CompanyDetails {
        name: fields.read(eval.source, NAME).unwrap_or_default().into(),
        country_code: fields.read(eval.source, COUNTRY).unwrap_or_default().into(),
        registration_number: fields.read(eval.source, REGISTRATION).unwrap_or_default().into(),
        ..Default::default()
    };
    let domestic = invoice.country_code == "SK";
    let mut certain = !invoice.country_code.is_empty() && !invoice.registration_number.is_empty()
        && (!domestic || (invoice.registration_number.len() == 8
            && invoice.registration_number.bytes().all(|b| b.is_ascii_digit())
            && matches!(fields.read(eval.source, SCHEME), Some("" | "0158"))));
    if let Some(lookup) = company.pairs.iter().find_map(child)
        && fields.0.get(TAX) == Some(&need(&lookup.column)?.id)
    {
        let mut vat = BTreeSet::new();
        let mut tax = BTreeSet::new();
        for row in children(eval, lookup).await? {
            let Some(number) = fields.read(&row, TAX) else { certain = false; continue };
            if number.is_empty() { continue; }
            match fields.read(&row, TAX_SCHEME) {
                Some("VAT") => { vat.insert(number.to_ascii_uppercase()); }
                Some("TAX" | "TA") if domestic => { tax.insert(number.to_owned()); }
                None => certain = false,
                _ => {}
            }
        }
        certain &= tax.len() <= 1 && vat.len() <= 1;
        invoice.tax_id = tax.pop_first().unwrap_or_default();
        invoice.vat_id = vat.pop_first().unwrap_or_default();
    } else {
        certain = false;
    }
    // A Peppol address can contradict a known DIČ, but is never sufficient
    // to select a company or supply a directory tax number.
    if domestic && fields.read(eval.source, ROUTING) == Some("0245")
        && let Some(route) = fields.read(eval.source, ENDPOINT).filter(|v| !v.is_empty())
    {
        certain &= invoice.tax_id.is_empty() || invoice.tax_id == route;
        invoice.tax_id = route.to_owned();
    }
    if let Some(saved) = &pick.row {
        pick.supplier = Action::Link;
        return Ok(certain && agrees(&invoice, &read(&saved.cells)?));
    }
    if eval.answer.create.contains(&company.key) {
        return Ok(certain && !eval.answer.typed.iter().any(|t| t.target == company.key));
    }
    let mut found = eval.find(table, &company.find, None, &[]).await?;
    // A VAT group or a tax number alone can only add candidates for review.
    for (field, value) in [("tax_id", &invoice.tax_id), ("vat_id", &invoice.vat_id)] {
        if value.is_empty() { continue; }
        let filter = Filter {
            tests: vec![(column(field)?, vec![Cell::Text(value.clone())])],
            ..Default::default()
        };
        for row in eval.store.rows(table, filter).await? {
            found.rows.insert(row.id, row);
        }
    }
    if certain && let Some(row) = found.agreed() && agrees(&invoice, &read(&row.cells)?) {
        pick.row = Some(row.clone());
        pick.supplier = Action::Link;
        return Ok(true);
    }
    if found.rows.is_empty() {
        let values = BTreeMap::from([(column("name")?, Cell::Text(invoice.name.clone()))]);
        for (_, row) in eval.store.namesakes(table, &values, 0).await? {
            found.rows.insert(row.id, row);
        }
    }
    let mut saved = Vec::new();
    if certain && found.rows.is_empty() && domestic
        && let Some(data) = &eval.store.registry
        && crate::capabilities::for_table_on(eval.store.db, table).await?.contains(companies_sk::MODULE)
        && let Ok(Some(suggestion)) = companies_sk::supplier(data, &invoice.registration_number).await
    {
        let details = need(&suggestion.details)?;
        if agrees(&invoice, details) {
            pick.supplier = Action::Register(Box::new(suggestion));
            return Ok(true);
        }
        saved.push(describe(details));
    }
    for row in found.rows.values() {
        pick.candidates.insert(row.id);
        saved.push(describe(&read(&row.cells)?));
    }
    pick.needs_choice = true;
    pick.supplier = Action::Choose(if saved.is_empty() {
        crate::i18n::text("server-connect-review-choose-company")
    } else {
        crate::i18n::text_args("server-connect-review-supplier", &[
            ("invoice", describe(&invoice)), ("saved", saved.join(" / ")),
        ])
    });
    Ok(false)
}

/// Only the purchase chain whose contact lookup uses the selected directory
/// row participates. Older, independent address lookups retain their behavior.
pub(super) async fn prepare(
    eval: &mut Eval<'_, '_>,
    group: &api::Group,
    picks: &mut HashMap<String, Selection>,
) -> Result<()> {
    let Some(company) = group.targets.iter().find(|t| t.table.as_ref().is_some_and(|table| {
        table.global && table.name == DIRECTORY_TABLE
    })) else { return Ok(()) };
    let Some(via) = &company.reached_by else { return Ok(()) };
    let book = need(&via.table)?.id;
    let Some(contact) = group.targets.iter().find(|target| {
        target.table.as_ref().is_some_and(|t| t.id == book)
            && target.find.iter().flat_map(|m| &m.pairs).any(|p| {
                p.column.as_ref().is_some_and(|c| c.id == via.id)
                    && matches!(p.value.as_ref().and_then(|v| v.kind.as_ref()),
                        Some(api::value::Kind::Row(key)) if key == &company.key)
            })
    }) else { return Ok(()) };
    let modules = crate::capabilities::for_table_on(eval.store.db, eval.source.table).await?;
    if !modules.contains(einvoicing::ID) { return Ok(()) }
    let mut paths = vec![
        TYPE, PROCESS, SPEC, NAME, COUNTRY, REGISTRATION, SCHEME, ENDPOINT, ROUTING,
        TAX, TAX_SCHEME, ACCOUNT, DEBIT, MEANS,
    ];
    paths.extend(PAYEE);
    let fields = Fields(einvoicing::mapped_fields(eval.store.db, eval.source.table, &paths).await?.into_iter().collect());
    if fields.0.is_empty() {
        return Ok(());
    }

    // A bill chosen by hand keeps its supplier, and an existing contact keeps
    // its company, including when a stale review submits another selection.
    for target in [contact, company] {
        let Some(link) = &target.reached_by else { continue };
        let Some(parent) = picks.values().filter_map(|p| p.row.as_ref())
            .find(|row| link.table.as_ref().is_some_and(|t| t.id == row.table)) else { continue };
        if let Some(id) = parent.read(link)?.link_id()
            && picks.get(&target.key).and_then(|p| p.row.as_ref()).map(|r| r.id) != Some(id)
        {
            return Err(invalid());
        }
    }
    let pick = picks.entry(company.key.clone()).or_default();
    let consistent = resolve(eval, company, pick, &fields).await?;
    let mut accounts = contact.pairs.iter().filter(|p| child(p).is_some());
    let (account, mut offer) = if let Some(pair) = accounts.next() {
        if accounts.next().is_some() { return Err(invalid()) }
        let offer = account(eval, &fields, child(pair).ok_or_else(invalid)?).await?;
        (Some(need(&pair.column)?.id), offer)
    } else {
        (None, Account::Absent)
    };
    if !consistent && matches!(offer, Account::Supplier(_)) {
        offer = Account::Check;
    }
    picks.entry(contact.key.clone()).or_default().supplier = Action::Contact { account, offer };
    Ok(())
}
