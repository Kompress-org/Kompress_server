//! The send queue is a view of the current mapping's headers, not another
//! set of invoices. Check and Send always read the complete document again.
mod addresses;

use std::collections::BTreeMap;

use super::{postman::routing, presets::SELF_BILLING_PROCESS, received::{CAC, CBC}, service, storage, ubl::Node};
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
    storage::release_abandoned(db, &request.profile_name).await;
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let schema = service::require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::load_channel(&mut tx, schema, &request.channel).await?;
    storage::require_current(&mut tx, &channel).await?;
    let table = channel.table_id;
    rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
    let source = table_source::load(&mut *tx, table).await?;
    let (_, base) = xml::service::mapping_on(&mut tx, schema, &channel.mapping).await?;
    // A sandbox keeps numbers too. A tested invoice returns under a new one.
    let same_number = storage::header_column(&base, "ID").map_or("TRUE".into(), |number| {
        format!("(d.route->>'number' = h.{}::TEXT) IS NOT FALSE", quote_identifier(number))
    });
    let active = if source.has_retirement_columns() { "AND h.retired_at IS NULL" } else { "" };
    // A transport failure can only be retried on its original channel
    // while the same key is still usable. The reservation rechecks this.
    let mut ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT h.id FROM {} h
         WHERE NOT h.deleted {active} AND ($1 = 0 OR h.id < $1)
           AND NOT EXISTS (
             SELECT 1 FROM einvoicing_deliveries d
             WHERE d.schema_id = $2 AND d.source_table_id = $3 AND d.record_id = h.id AND NOT d.retried
               AND (d.status IN ('accepted', 'pending', 'submitted', 'unconfirmed')
                 OR (d.status = 'tested' AND {same_number} AND (SELECT sandbox FROM einvoicing_channels WHERE id = $4))
                 OR (d.status = 'failed' AND (d.channel_id = $4 AND d.retry_until > clock_timestamp() + INTERVAL '10 minutes'
                     AND NOT (SELECT activated FROM einvoicing_channels WHERE id = $4)) IS NOT TRUE)))
         ORDER BY h.id DESC LIMIT $5", source.read_sql()
    ))).bind(request.before_id).bind(schema).bind(table).bind(channel.id).bind(PAGE as i64 + 1)
        .fetch_all(&mut *tx).await.map_err(crate::error::database)?;
    let next_before_id = if ids.len() > PAGE { ids.truncate(PAGE); ids[PAGE - 1] } else { 0 };
    let mut headers = load(&mut tx, role, &base, &ids).await?;
    let mut invoices = BTreeMap::new();
    if !channel.layouts.is_empty() {
        let kind = storage::type_column(&base)?;
        for layout in &channel.layouts {
            let matching: Vec<_> = headers.iter().filter_map(|(&id, row)| {
                row.values.get(kind).is_some_and(|code| layout.type_codes.contains(code)).then_some(id)
            }).collect();
            if matching.is_empty() { continue; }
            let (_, alternate) = xml::service::mapping_on(&mut tx, schema, &layout.mapping).await?;
            if alternate.scopes[0].table_id != table || storage::type_column(&alternate)? != kind {
                return Err(crate::i18n::status(Code::InvalidArgument, "server-postman-layout-source"));
            }
            for id in &matching { headers.remove(id); }
            let rows = load(&mut tx, role, &alternate, &matching).await?;
            summarize(&mut tx, role, &alternate, rows, &mut invoices).await?;
        }
    }
    summarize(&mut tx, role, &base, headers, &mut invoices).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::ListPreparedInvoicesResponse { invoices: invoices.into_values().rev().collect(), next_before_id })
}

type Headers = BTreeMap<i64, xml::service::Record>;

async fn load(tx: &mut PgConnection, role: &str, template: &xml::service::Template, ids: &[i64]) -> Result<Headers, Status> {
    for (_, target) in &template.scopes[0].linked {
        rbac::authorize_catalogue_read_on(tx, role, target.id).await?;
    }
    xml::service::load_headers(tx, template, ids).await
}

async fn summarize(tx: &mut PgConnection, role: &str, template: &xml::service::Template, mut headers: Headers, target: &mut BTreeMap<i64, api::PreparedInvoice>) -> Result<(), Status> {
    addresses::complete(tx, template, Some(role), headers.values_mut().collect()).await?;
    let number = storage::header_column(template, "ID");
    for (record_id, header) in headers {
        let document = xml::service::render(template, &header).and_then(|text| xml::parse(&text));
        target.insert(record_id, match document {
            Ok(document) => summary(record_id, &document),
            // Only this invoice is broken. Check names the place.
            Err(_) => api::PreparedInvoice {
                record_id,
                number: number.and_then(|column| header.values.get(column)).cloned().unwrap_or_default(),
                unreadable: true,
                ..Default::default()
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

fn summary(record_id: i64, document: &xml::XmlElement) -> api::PreparedInvoice {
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
    }
}

/// The invoice as it goes out. The list, Check and Send all complete the addresses alike.
pub(super) async fn export(tx: &mut PgConnection, schema: i64, template: &xml::service::Template, id: i64, role: Option<&str>) -> Result<xml::service::ExportedRecord, Status> {
    let mut loaded = xml::service::load_template_on(tx, schema, template, id).await?;
    addresses::complete(tx, template, role, vec![&mut loaded.record]).await?;
    xml::service::exported(template, loaded)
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
