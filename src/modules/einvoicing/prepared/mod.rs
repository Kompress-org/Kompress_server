//! Invoice headers from the configured tables, including drafts whose current
//! mapping cannot generate a file. Browsing does not retry any delivery.
pub(super) mod addresses;

use std::collections::BTreeMap;

use super::{postman::routing, presets::SELF_BILLING_PROCESS, printed, received::{CAC, CBC}, service, storage, ubl::Node};
use crate::{auth::rbac, catalog::shared::{schema_qualifier::quote_identifier, table_source}, db::DatabaseContext, modules::xml};
use common::iso_money::{money_from_strings, money_to_proto};
use common::proto::kompress::einvoicing as api;
use sqlx::PgConnection;
use tonic::{Code, Status};

const PAGE: usize = 25;

pub(super) async fn page(db: &DatabaseContext, role: &str, request: &api::ListPreparedInvoicesRequest) -> Result<api::ListPreparedInvoicesResponse, Status> {
    if request.before_id < 0 {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-postman-page"));
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let schema = service::require_enabled(&mut tx, &request.profile_name).await?;
    let channel = if request.channel.is_empty() {
        storage::setup(&mut tx, schema).await?
    } else {
        let channel = storage::load_channel(&mut tx, schema, &request.channel).await?;
        storage::require_current(&mut tx, &channel).await?;
        channel
    };
    let table = channel.table_id;
    rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
    let source = table_source::load(&mut *tx, table).await?;
    // A named sandbox can still show which numbers have been tried. The
    // account-independent manual list includes every sandbox draft.
    let same_number = if request.channel.is_empty() {
        "FALSE".to_owned()
    } else {
        match xml::service::mapping_on(&mut tx, schema, &channel.mapping).await {
            Ok((_, base)) => storage::header_column(&base, "ID").map_or("TRUE".into(), |number| {
                format!("(d.route->>'number' = h.{}::TEXT) IS NOT FALSE", quote_identifier(number))
            }),
            Err(error) if super::outgoing::unavailable(&error) => "TRUE".to_owned(),
            Err(error) => return Err(error),
        }
    };
    let active = if source.has_retirement_columns() { "AND h.retired_at IS NULL" } else { "" };
    let printed_alone = crate::documents::attached::closed_by_document_sql("$2", "$3", "h.id");
    let mut ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT h.id FROM {} h
         WHERE NOT h.deleted {active} AND ($1 = 0 OR h.id < $1) AND NOT {printed_alone}
           AND NOT EXISTS (SELECT 1 FROM einvoicing_issues i
                           WHERE i.schema_id = $2 AND i.source_table_id = $3 AND i.record_id = h.id)
           AND NOT EXISTS (
             SELECT 1 FROM einvoicing_deliveries d
             WHERE d.schema_id = $2 AND d.source_table_id = $3 AND d.record_id = h.id AND NOT d.retried
               AND (d.status IN ('accepted', 'pending', 'submitted', 'unconfirmed', 'failed')
                 OR (d.status = 'tested' AND {same_number} AND (SELECT sandbox FROM einvoicing_channels WHERE id = $4))))
         ORDER BY h.id DESC LIMIT $5", source.read_sql()
    ))).bind(request.before_id).bind(schema).bind(table).bind(channel.id).bind(PAGE as i64 + 1)
        .fetch_all(&mut *tx).await.map_err(crate::error::database)?;
    let next_before_id = if ids.len() > PAGE { ids.truncate(PAGE); ids[PAGE - 1] } else { 0 };
    let mut invoices = match read(&mut tx, role, schema, &channel, &ids, false).await {
        Ok(invoices) => invoices,
        Err(error) if super::outgoing::unavailable(&error) => ids.iter().map(|&record_id| {
            (record_id, Header {
                invoice: api::PreparedInvoice { record_id, unreadable: true, ..Default::default() },
                drafts: Vec::new(),
            })
        }).collect(),
        Err(error) => return Err(error),
    };
    let mut offers = printed::offers(&mut tx, role, table, &ids).await?;
    for (id, header) in &mut invoices {
        let printed::Offer { source_profile, templates } = offers.remove(id).unwrap_or_default();
        header.invoice.source_profile = source_profile;
        header.invoice.templates = templates;
    }
    let may_act = printed::may_act(&mut tx, role, schema, &channel).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::ListPreparedInvoicesResponse {
        invoices: invoices.into_values().rev().map(|header| header.invoice).collect(),
        next_before_id,
        may_send: false,
        may_issue: may_act,
    })
}

pub(super) struct Header {
    pub invoice: api::PreparedInvoice,
    /// The corrections an issued invoice allows.
    pub drafts: Vec<api::DraftKind>,
}

/// The headers of these invoices, each through the layout of its type.
pub(super) async fn read(
    tx: &mut PgConnection, role: &str, schema: i64, channel: &storage::Channel, ids: &[i64], drafts: bool,
) -> Result<BTreeMap<i64, Header>, Status> {
    let table = channel.table_id;
    let (_, base) = xml::service::mapping_on(tx, schema, &channel.mapping).await?;
    let mut headers = load(tx, role, &base, ids).await?;
    let mut invoices = BTreeMap::new();
    if !channel.layouts.is_empty() {
        let kind = storage::type_column(&base)?;
        for layout in &channel.layouts {
            let matching: Vec<_> = headers.iter().filter_map(|(&id, row)| {
                row.values.get(kind).is_some_and(|code| layout.type_codes.contains(code)).then_some(id)
            }).collect();
            if matching.is_empty() { continue; }
            let (_, alternate) = xml::service::mapping_on(tx, schema, &layout.mapping).await?;
            if alternate.scopes[0].table_id != table || storage::type_column(&alternate)? != kind {
                return Err(crate::i18n::status(Code::InvalidArgument, "server-postman-layout-source"));
            }
            for id in &matching { headers.remove(id); }
            let rows = load(tx, role, &alternate, &matching).await?;
            summarize(tx, role, &alternate, rows, drafts, &mut invoices).await?;
        }
    }
    summarize(tx, role, &base, headers, drafts, &mut invoices).await?;
    Ok(invoices)
}

type Headers = BTreeMap<i64, xml::service::Record>;
pub(super) type AddressBooks = BTreeMap<&'static str, AddressBook>;

pub(super) struct AddressBook {
    pub name: String,
    pub tax_id_overridable: bool,
    pub draft_address: String,
    pub draft_scheme: String,
}

async fn load(tx: &mut PgConnection, role: &str, template: &xml::service::Template, ids: &[i64]) -> Result<Headers, Status> {
    for (_, target) in &template.scopes[0].linked {
        rbac::authorize_catalogue_read_on(tx, role, target.id).await?;
    }
    xml::service::load_headers(tx, template, ids).await
}

async fn summarize(tx: &mut PgConnection, role: &str, template: &xml::service::Template, mut headers: Headers, drafts: bool, target: &mut BTreeMap<i64, Header>) -> Result<(), Status> {
    addresses::complete(tx, template, Some(role), headers.values_mut().collect()).await?;
    let number = storage::header_column(template, "ID");
    let drafts = drafts && !headers.is_empty() && service::draft::binding(tx, template).await?.is_some();
    for (record_id, header) in headers {
        let document = xml::service::render(template, &header).and_then(|text| xml::parse(&text));
        target.insert(record_id, match document {
            Ok(document) => Header {
                invoice: summary(record_id, &document),
                drafts: if drafts { service::draft::choices(&document).into_iter().map(|(kind, _)| kind).collect() } else { Vec::new() },
            },
            // Only this invoice is broken. Check names the place.
            Err(_) => Header {
                invoice: api::PreparedInvoice {
                    record_id,
                    number: number.and_then(|column| header.values.get(column)).cloned().unwrap_or_default(),
                    unreadable: true,
                    ..Default::default()
                },
                drafts: Vec::new(),
            },
        });
    }
    Ok(())
}

pub(super) fn recipient(root: Node<'_>) -> &'static str {
    if root.value("ProfileID").ok() == Some(SELF_BILLING_PROCESS) { "AccountingSupplierParty" } else { "AccountingCustomerParty" }
}

pub(super) fn name<'a>(root: Node<'a>, party: &'static str) -> &'a str {
    root.one(CAC, party).and_then(|n| n.one(CAC, "Party")).and_then(|n| {
        n.one(CAC, "PartyLegalEntity").and_then(|entity| entity.value("RegistrationName"))
            .or_else(|_| n.one(CAC, "PartyName").and_then(|p| p.value("Name")))
    }).unwrap_or_default()
}

pub(super) fn summary(record_id: i64, document: &xml::XmlElement) -> api::PreparedInvoice {
    let root = Node(document);
    let party = recipient(root);
    let total = (|| {
        let monetary = root.one(CAC, "LegalMonetaryTotal").ok()?;
        let amount = monetary.one(CBC, "TaxInclusiveAmount").or_else(|_| monetary.one(CBC, "PayableAmount")).ok()?;
        let (_, currency) = amount.0.attributes.iter().find(|(k, _)| k.namespace.is_none() && k.local == "currencyID")?;
        let money = money_from_strings(currency, amount.text().ok()?).ok()?;
        Some(money_to_proto(&money))
    })();
    api::PreparedInvoice {
        record_id,
        number: root.value("ID").unwrap_or_default().into(),
        customer: name(root, party).into(),
        total,
        issue_date: root.value("IssueDate").unwrap_or_default().into(),
        recipient_participant_id: routing::participant(document, party).unwrap_or_default(),
        unreadable: false,
        suggestion: printed::suggestion(document).into(),
        ..Default::default()
    }
}

/// The invoice as it goes out. The list, Check and Send all complete the addresses alike.
pub(super) async fn export(tx: &mut PgConnection, schema: i64, template: &xml::service::Template, id: i64, role: Option<&str>) -> Result<xml::service::ExportedRecord, Status> {
    Ok(export_for_review(tx, schema, template, id, role).await?.0)
}

pub(super) async fn export_for_review(
    tx: &mut PgConnection, schema: i64, template: &xml::service::Template, id: i64, role: Option<&str>,
) -> Result<(xml::service::ExportedRecord, AddressBooks), Status> {
    let mut loaded = xml::service::load_template_on(tx, schema, template, id).await?;
    let books = addresses::complete(tx, template, role, vec![&mut loaded.record]).await?;
    Ok((xml::service::exported(template, loaded)?, books))
}

#[test]
fn prepared_header_keeps_the_customer_date_currency_and_routing_address() {
    let xml = format!(r#"<Invoice xmlns:cac="{CAC}" xmlns:cbc="{CBC}">
        <cbc:ID>27101</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate>
        <cac:AccountingCustomerParty><cac:Party><cbc:EndpointID schemeID="0245">1234567890</cbc:EndpointID>
        <cac:PartyLegalEntity><cbc:RegistrationName>Customer</cbc:RegistrationName></cac:PartyLegalEntity>
        </cac:Party></cac:AccountingCustomerParty>
        <cac:LegalMonetaryTotal><cbc:TaxInclusiveAmount currencyID="EUR">400.5</cbc:TaxInclusiveAmount></cac:LegalMonetaryTotal>
        </Invoice>"#);
    let invoice = summary(42, &xml::parse(&xml).unwrap());
    assert_eq!(invoice.number, "27101");
    assert_eq!(invoice.customer, "Customer");
    assert_eq!(invoice.issue_date, "2027-01-05");
    assert_eq!(invoice.recipient_participant_id, "0245:1234567890");
    let total = invoice.total.unwrap();
    assert_eq!((total.amount.as_str(), total.currency.as_str()), ("400.50", "EUR"));
}
