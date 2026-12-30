//! A Slovak company's electronic address is its DIČ under the scheme 0245.
//! Where the invoice's party has the number and only the address is empty,
//! the number fills it in, so nobody has to write it twice.

use std::collections::BTreeMap;

use sqlx::PgConnection;
use tonic::Status;

use super::super::received::{CAC, CBC};
use crate::auth::rbac;
use crate::catalog::shared::{schema_qualifier::quote_identifier, table_source};
use crate::modules::xml::service::{Element, Record, Template, Value};

const DIC_SCHEME: &str = "0245";

/// The invoice columns one party's electronic address is written from.
struct Party<'t> {
    address: &'t str,
    scheme: &'t str,
    country: Option<&'t Value>,
}

fn child<'t>(element: &'t Element, namespace: &str, local: &str) -> Option<&'t Element> {
    element.children.iter().find(|child| child.matches(Some(namespace), local))
}

fn column(value: Option<&Value>) -> Option<&str> {
    match value? {
        Value::Column { physical, .. } => Some(physical),
        _ => None,
    }
}

impl<'t> Party<'t> {
    fn of(root: &'t Element, party: &str) -> Option<Self> {
        let party = child(child(root, CAC, party)?, CAC, "Party")?;
        let endpoint = child(party, CBC, "EndpointID")?;
        let scheme = endpoint.attributes.iter()
            .find(|attribute| attribute.namespace.is_none() && attribute.name.local == "schemeID")?;
        let country = child(party, CAC, "PostalAddress").and_then(|address| child(address, CAC, "Country"))
            .and_then(|country| child(country, CBC, "IdentificationCode"));
        Some(Self {
            address: column(endpoint.text.export.as_ref())?,
            scheme: column(scheme.slot.export.as_ref())?,
            country: country.and_then(|country| country.text.export.as_ref()),
        })
    }

    fn incomplete(&self, record: &Record) -> bool {
        [self.address, self.scheme].iter().any(|column| value(record, column).is_empty())
    }

    /// Never replaces what somebody wrote, and never guesses for another country.
    fn fill(&self, record: &mut Record, number: &str) {
        let (address, scheme) = (value(record, self.address), value(record, self.scheme));
        let country = match self.country {
            Some(Value::Column { physical, .. }) => value(record, physical),
            Some(Value::Constant(country)) => country,
            _ => "",
        };
        if number.len() == 10 && number.bytes().all(|byte| byte.is_ascii_digit())
            && matches!(country, "" | "SK")
            && (address.is_empty() || address == number)
            && (scheme.is_empty() || scheme == DIC_SCHEME)
        {
            record.values.insert(self.address.into(), number.into());
            record.values.insert(self.scheme.into(), DIC_SCHEME.into());
        }
    }
}

fn value<'r>(record: &'r Record, column: &str) -> &'r str {
    record.values.get(column).map_or("", |value| value.trim())
}

/// The link the address is copied through, the linked table and its column
/// that takes the DIČ from the company directory.
const TAX_SOURCE: &str =
        "FROM table_definition_columns address
         JOIN table_definition_link_projections copied ON copied.output_column_id = address.id
         JOIN table_definition_columns link ON link.id = copied.link_column_id
         JOIN table_definition_links linked ON linked.column_id = link.id
         JOIN table_definition_columns number ON number.table_definition_id = linked.linked_table_id
         JOIN table_definition_link_projections origin ON origin.output_column_id = number.id
         JOIN table_definition_columns source ON source.id = origin.source_column_id AND source.display_name = 'tax_id'
         JOIN table_definitions directory ON directory.id = source.table_definition_id
              AND directory.canonical_table_name = $2";

async fn tax_number(
    tx: &mut PgConnection,
    table: i64,
    party: &Party<'_>,
) -> Result<Option<(String, i64, String, super::AddressBook)>, Status> {
    let row = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT link.physical_name, linked.linked_table_id, number.physical_name,
                book.table_name, origin.overridable, address.display_name, scheme.display_name
         {TAX_SOURCE}
         JOIN table_definitions book ON book.id = linked.linked_table_id
         JOIN table_definition_columns scheme ON scheme.table_definition_id = address.table_definition_id
              AND scheme.physical_name = $4
         WHERE address.table_definition_id = $1 AND address.physical_name = $3
         ORDER BY number.id LIMIT 1"
    )))
    .bind(table).bind(common::company_registry::DIRECTORY_TABLE).bind(party.address).bind(party.scheme)
    .fetch_optional(tx).await.map_err(crate::error::internal)?;
    Ok(row.map(|(link, id, column, name, tax_id_overridable, draft_address, draft_scheme)| {
        (link, id, column, super::AddressBook { name, tax_id_overridable, draft_address, draft_scheme })
    }))
}

#[derive(sqlx::FromRow)]
pub(in crate::modules::einvoicing) struct TaxSource {
    pub link: String,
    pub table_id: i64,
    pub column_name: String,
    pub outputs: Vec<String>,
}

/// A layout chosen after issue can use any of the party's projected fields
/// as its address. Keep the association with the same DIČ source as above.
pub(in crate::modules::einvoicing) async fn tax_sources(
    tx: &mut PgConnection, table: i64,
) -> Result<Vec<TaxSource>, Status> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT ON (link.id) link.physical_name AS link,
                linked.linked_table_id AS table_id, number.physical_name AS column_name,
                array_agg(address.physical_name::TEXT ORDER BY address.id) AS outputs
         {TAX_SOURCE}
         WHERE address.table_definition_id = $1
         GROUP BY link.id, linked.linked_table_id, number.id
         ORDER BY link.id, number.id"
    ))).bind(table).bind(common::company_registry::DIRECTORY_TABLE)
        .fetch_all(tx).await.map_err(crate::error::internal)
}

pub(in crate::modules::einvoicing) fn complete_frozen<'a>(
    template: &Template, record: &mut Record, number: impl Fn(&str) -> Option<&'a str>,
) {
    for role in ["AccountingSupplierParty", "AccountingCustomerParty"] {
        if let Some(party) = Party::of(&template.root, role)
            && party.incomplete(record)
            && let Some(number) = number(party.address)
        {
            party.fill(record, number.trim());
        }
    }
}

/// Without the right to read the linked records the addresses stay as they are.
/// Keep the actual source names for any addresses the user still needs to fill in.
pub(super) async fn complete(
    tx: &mut PgConnection,
    template: &Template,
    role: Option<&str>,
    mut records: Vec<&mut Record>,
) -> Result<super::AddressBooks, Status> {
    let mut books = super::AddressBooks::new();
    for role_name in ["AccountingSupplierParty", "AccountingCustomerParty"] {
        let Some(party) = Party::of(&template.root, role_name) else { continue };
        records.sort_by_key(|record| !party.incomplete(record));
        let open = records.partition_point(|record| party.incomplete(record));
        if open == 0 {
            continue;
        }
        let Some((link, table, column, book)) = tax_number(tx, template.scopes[0].table_id, &party).await? else {
            continue;
        };
        if let Some(role) = role && rbac::authorize_catalogue_read_on(tx, role, table).await.is_err() {
            continue;
        }
        books.insert(role_name, book);
        let linked = |record: &Record| value(record, &link).parse::<i64>().ok();
        let ids: Vec<_> = records[..open].iter().filter_map(|record| linked(record)).collect();
        let source = table_source::load(&mut *tx, table).await?;
        let numbers: BTreeMap<i64, String> = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, COALESCE({}::TEXT, '') FROM {} linked WHERE id = ANY($1)",
            quote_identifier(&column), source.read_sql(),
        ))).bind(ids).fetch_all(&mut *tx).await.map_err(crate::error::internal)?.into_iter().collect();
        for record in &mut records[..open] {
            if let Some(number) = linked(record).and_then(|id| numbers.get(&id)) {
                party.fill(record, number.trim());
            }
        }
    }
    Ok(books)
}

#[test]
fn only_an_empty_slovak_address_takes_the_tax_number() {
    let country = Value::Column { physical: "country".into(), default: None };
    let party = Party { address: "address", scheme: "scheme", country: Some(&country) };
    let filled = |address: &str, scheme: &str, country: &str, number: &str| {
        let mut record = Record::default();
        for (column, text) in [("address", address), ("scheme", scheme), ("country", country)] {
            record.values.insert(column.into(), text.into());
        }
        party.fill(&mut record, number);
        format!("{}:{}", value(&record, "scheme"), value(&record, "address"))
    };
    assert_eq!(filled("", "", "SK", "2020123456"), "0245:2020123456");
    assert_eq!(filled("2020123456", "", "", "2020123456"), "0245:2020123456");
    assert_eq!(filled("", "", "CZ", "2020123456"), ":");
    assert_eq!(filled("", "", "SK", "CZ12345678"), ":");
    // What somebody wrote stays, also when it is only half of an address.
    assert_eq!(filled("9501101530003", "", "SK", "2020123456"), ":9501101530003");
    assert_eq!(filled("", "9950", "SK", "2020123456"), "9950:");
}
