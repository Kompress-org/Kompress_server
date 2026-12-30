//! Invoices issued only as PDF, and the PDFs of accepted ones.

use common::proto::kompress::einvoicing as api;
use tonic::{Code, Status};

use super::offers;
use crate::auth::rbac;
use crate::db::DatabaseContext;
use crate::documents::attached;
use crate::modules::einvoicing::{prepared, service, storage};
use crate::modules::xml;

const PAGE: usize = 25;

pub(in crate::modules::einvoicing) async fn page(
    db: &DatabaseContext,
    role: &str,
    request: &api::ListPrintedInvoicesRequest,
) -> Result<api::ListPrintedInvoicesResponse, Status> {
    if request.before_id < 0 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-postman-page",
        ));
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let schema = service::require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::setup(&mut tx, schema).await?;
    let table = channel.table_id;
    rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
    let mut closed = attached::closed_records(
        &mut tx,
        schema,
        table,
        None,
        request.before_id,
        PAGE as i64 + 1,
    )
    .await?;
    let next_before_id = if closed.len() > PAGE {
        closed.truncate(PAGE);
        closed[PAGE - 1].0
    } else {
        0
    };
    let (records, runs): (Vec<_>, Vec<_>) = closed.iter().copied().unzip();
    let mut issued = attached::issued_runs(&mut tx, &runs).await?;
    let mut headers = prepared::read(&mut tx, role, schema, &channel, &records, true).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let invoices = closed.into_iter().filter_map(|(record, run)| {
        let prepared::Header { invoice, drafts } = headers.remove(&record)?;
        let document = issued.remove(&run).map(super::printed);
        Some(api::ClosedInvoice {
            invoice: Some(invoice),
            document,
            draft_kinds: drafts.into_iter().map(Into::into).collect(),
        })
    });
    Ok(api::ListPrintedInvoicesResponse {
        invoices: invoices.collect(),
        next_before_id,
    })
}

/// Adds the PDF of each accepted delivery, or what it can be issued with.
pub(in crate::modules::einvoicing) async fn complete(
    db: &DatabaseContext,
    role: &str,
    deliveries: &mut [api::Delivery],
) -> Result<(), Status> {
    let accepted = |delivery: &&mut api::Delivery| {
        delivery.status() == api::DeliveryStatus::Accepted && !delivery.retried
    };
    let ids = deliveries
        .iter_mut()
        .filter(accepted)
        .map(|delivery| delivery.id)
        .collect::<Vec<_>>();
    if ids.is_empty() {
        return Ok(());
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let sources = sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT id, source_table_id, record_id FROM einvoicing_deliveries WHERE id = ANY($1) AND NOT sandbox",
    )
    .bind(ids)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::database)?;
    let tables = sources
        .iter()
        .map(|(_, table, _)| *table)
        .collect::<std::collections::BTreeSet<_>>();
    for table in tables {
        let of_table = sources.iter().filter(|source| source.1 == table);
        let records = of_table.clone().map(|source| source.2).collect::<Vec<_>>();
        let mut issued = attached::issued_with(&mut tx, table, &records).await?;
        let mut offers = offers(&mut tx, role, table, &records).await?;
        for &(id, _, record) in of_table {
            let Some(delivery) = deliveries.iter_mut().find(|delivery| delivery.id == id) else {
                continue;
            };
            match issued.remove(&record) {
                Some(document) => delivery.printed = Some(super::printed(document)),
                None => delivery.templates = offers.remove(&record).unwrap_or_default().templates,
            }
        }
    }
    tx.rollback().await.map_err(crate::error::internal)
}

/// The issued original that a correction starts from: its table, record, XML
/// and mapping, as a delivery keeps them.
pub(in crate::modules::einvoicing) async fn source(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    record: i64,
) -> Result<Option<(i64, i64, String, String)>, Status> {
    let channel = storage::setup(tx, schema).await?;
    if let Some((xml, mapping)) = super::super::issuance::original(tx, schema, channel.table_id, record).await? {
        return Ok(Some((channel.table_id, record, xml, mapping)));
    }
    if attached::closed_by_document(tx, schema, channel.table_id, record)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    storage::lock_channel(tx, schema, &channel.name).await?;
    let (_, base) = xml::service::mapping_on(tx, schema, &channel.mapping).await?;
    let (layout, template) = service::select_layout(tx, schema, &channel, record, base).await?;
    let exported = prepared::export(tx, schema, &template, record, None).await?;
    Ok(Some((
        channel.table_id,
        record,
        exported.xml,
        layout.mapping,
    )))
}
