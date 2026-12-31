//! Documents of the invoice that follows a saved record. An order pushes its
//! data into a draft invoice, and everything printed here reads that draft.

pub(super) mod standard;

use common::proto::kompress::{document_data::DocumentPdf, einvoicing as api};
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};

use super::{issuance, outgoing, prepared, printed, service, storage};
use crate::auth::rbac;
use crate::catalog::{repo, shared::table_source};
use crate::db::DatabaseContext;
use crate::documents::autogenerate::frozen::Purpose;
use crate::error::{database, internal};
use crate::modules::connect_tables::{Followed, followed};

pub(super) async fn list(
    db: &DatabaseContext,
    role: &str,
    request: &api::RecordInvoicesRequest,
) -> Result<api::RecordInvoices, Status> {
    let missing = || crate::i18n::status(Code::NotFound, "server-row-lock-row-missing");
    let mut tx = db.begin().await.map_err(database)?;
    let schema = service::require_enabled(&mut tx, &request.profile_name).await?;
    let channel = match storage::setup(&mut tx, schema).await {
        Ok(channel) => channel,
        // Without a set up invoice table no record leads to an invoice.
        Err(error) if error.code() == Code::FailedPrecondition => return Ok(Default::default()),
        Err(error) => return Err(error),
    };
    let table = channel.table_id;
    let year = repo::profiles::id_by_name(&mut *tx, &request.source_profile_name)
        .await
        .map_err(database)?
        .ok_or_else(missing)?;
    let source = repo::tables::id_in_schema(&mut *tx, year, &request.source_table_name)
        .await
        .map_err(database)?
        .ok_or_else(missing)?;
    rbac::authorize_catalogue_read_on(&mut tx, role, source).await?;
    let made = if source == table {
        Followed::Rows(vec![request.record_id])
    } else {
        followed(
            &mut tx,
            &request.source_profile_name,
            year,
            (source, request.record_id),
            table,
        )
        .await?
    };
    let mut answer = api::RecordInvoices {
        table_name: repo::tables::name_by_id(&mut *tx, table)
            .await
            .map_err(database)?
            .ok_or_else(missing)?,
        ..Default::default()
    };
    match made {
        Followed::Rows(ids) => {
            answer.followed = true;
            rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
            answer.may_issue = printed::may_act(&mut tx, role, schema, &channel).await?;
            answer.invoices = invoices(&mut tx, role, schema, &channel, &ids).await?;
        }
        Followed::Waiting(connections) => {
            answer.followed = !connections.is_empty();
            answer.conditions = connections
                .into_iter()
                .flat_map(|connection| connection.conditions)
                .filter_map(|condition| {
                    Some(api::InvoiceCondition {
                        column: condition.column?.name,
                        values: condition.values,
                        filled: condition.filled,
                    })
                })
                .collect();
        }
    }
    tx.rollback().await.map_err(internal)?;
    Ok(answer)
}

async fn invoices(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    schema: i64,
    channel: &storage::Channel,
    ids: &[i64],
) -> Result<Vec<api::RecordInvoice>, Status> {
    let table = channel.table_id;
    let source = table_source::load(&mut **tx, table).await?;
    let active = if source.has_retirement_columns() {
        "AND h.retired_at IS NULL"
    } else {
        ""
    };
    let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT h.id FROM {} h WHERE h.id = ANY($1) AND NOT h.deleted {active} ORDER BY h.id DESC",
        source.read_sql()
    )))
    .bind(ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(database)?;
    let mut headers = prepared::offered(tx, role, schema, channel, &ids).await?;
    let mut invoices = Vec::new();
    for id in ids {
        let Some(header) = headers.remove(&id) else {
            continue;
        };
        let open = match outgoing::require_open(tx, schema, table, id).await {
            Ok(()) => true,
            Err(error) if error.code() == Code::FailedPrecondition => false,
            Err(error) => return Err(error),
        };
        invoices.push(api::RecordInvoice {
            invoice: Some(header.invoice),
            open,
            issue_id: issuance::of(tx, schema, table, id)
                .await?
                .unwrap_or_default(),
        });
    }
    Ok(invoices)
}

pub(super) async fn render(
    db: &DatabaseContext,
    role: &str,
    request: &api::InvoiceDocumentRequest,
) -> Result<DocumentPdf, Status> {
    let layout = request
        .layout
        .as_ref()
        .ok_or_else(|| crate::i18n::status(Code::InvalidArgument, "server-printed-template"))?;
    let mut tx = db.begin().await.map_err(database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    let (print, date) = outgoing::document(
        &mut tx,
        role,
        &request.profile_name,
        request.record_id,
        layout,
    )
    .await?;
    // The renderer needs no database, so a slow layout holds no connection.
    tx.rollback().await.map_err(database)?;
    print.pdf(&date, Purpose::Preview).await
}
