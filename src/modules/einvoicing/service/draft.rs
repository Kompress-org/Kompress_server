//! An issued invoice can only be changed by issuing another document.
use super::{FreezeState, api, storage, write_transaction, xml};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    cell::Cell, link_paths::LinkDisplayCache, table_resolution::resolve_visible_table,
};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::presets::DocumentType;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::{
    grpc::UserTablePreferences,
    operations::{
        post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction},
        record_duplicate,
    },
};
use common::proto::kompress::{common::CellWrite, tables_data::RecordDuplicateRequest};
use sqlx::{Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

const REFERENCES: &str = "einvoice_references";
const CREDIT_OMISSIONS: &[&str] = &["einvoice_attachments", "einvoice_accounts", REFERENCES];

fn unavailable() -> Status {
    crate::i18n::status(
        tonic::Code::FailedPrecondition,
        "server-invoice-issued-required",
    )
}

pub(in crate::modules::einvoicing) fn choices(
    document: &xml::XmlElement,
) -> Vec<(api::DraftKind, &'static str)> {
    use crate::modules::einvoicing::{format::tax::domestic_party, ubl::Node};
    use DocumentType as D;
    use api::DraftKind::{Correction, CreditNote};
    let Some(kind) = DocumentType::of(document) else {
        return Vec::new();
    };
    let credit = match kind {
        D::SelfBilledInvoice | D::SelfBilledDebitNote => return vec![(CreditNote, "261")],
        D::FactoredInvoice => "396",
        D::CommercialInvoice | D::TaxInvoice | D::DebitNote => "381",
        _ => return Vec::new(),
    };
    let mut available = vec![(CreditNote, credit)];
    if domestic_party(Node(document), "AccountingSupplierParty")
        && domestic_party(Node(document), "AccountingCustomerParty")
    {
        available.push((Correction, "384"));
    }
    available
}

pub(in crate::modules::einvoicing) async fn create(
    db: &DatabaseContext,
    request: &api::CreateInvoiceDraftRequest,
    actor: Uuid,
    role: &str,
    preferences: &UserTablePreferences,
    indexer: &mpsc::Sender<IndexCommand>,
) -> Result<api::InvoiceDraft, Status> {
    let kind = api::DraftKind::try_from(request.kind).map_err(|_| unavailable())?;
    let operation = request
        .operation_id
        .parse::<Uuid>()
        .map_err(|_| Status::invalid_argument("Invalid operation id."))?;
    let _plans = crate::catalog::shared::read_plan_cache::read(db).await;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let profile = &request.profile_name;
        let schema = super::require_enabled(&mut tx, profile).await?;
        let (table, record, xml, digest) = sqlx::query_as::<_, (i64, i64, String, String)>(
            "SELECT source_table_id, record_id, xml, document_sha256 FROM einvoicing_deliveries
             WHERE schema_id = $1 AND id = $2 AND status = 'accepted' AND NOT advance_sandbox AND NOT retried",
        ).bind(schema).bind(request.delivery_id).fetch_optional(&mut *tx).await
            .map_err(crate::error::database)?.ok_or_else(unavailable)?;
        rbac::authorize_catalogue_on(&mut tx, role, table, action::READ).await?;
        let (source, state) = storage::lock_source(&mut tx, table, record).await?;
        if state != FreezeState::Sealed || source.schema_id != schema || source.relation != "einvoices" {
            return Err(unavailable());
        }
        storage::verify_xml(&xml, &digest)?;
        let code = choices(&xml::parse(&xml)?).into_iter().find(|(action, _)| *action == kind)
            .map(|(_, code)| code).ok_or_else(unavailable)?;
        let expected_revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1", source.physical_relation(),
        ))).bind(record).fetch_one(&mut *tx).await.map_err(crate::error::database)?;
        let references = resolve_visible_table(&mut *tx, profile, REFERENCES).await?;
        rbac::authorize_catalogue_on(&mut tx, role, references.table_definition_id, action::INSERT).await?;

        let blank = CellWrite::from(Cell::Empty.to_proto());
        let mut data = std::collections::HashMap::from([
            ("Type code".to_owned(), Cell::Text(code.into()).to_proto().into()),
            ("Number".to_owned(), blank.clone()),
            ("Issue date".to_owned(), blank.clone()),
        ]);
        let omitted = if kind == api::DraftKind::CreditNote {
            for field in ["Due date", "Delivery date", "Tax point date", "Period start", "Period end"] {
                data.insert(field.to_owned(), blank.clone());
            }
            CREDIT_OMISSIONS
        } else {
            &[]
        };
        let request = RecordDuplicateRequest {
            profile_name: profile.clone(),
            table_name: source.relation,
            id: record,
            expected_revision,
            data,
            ..Default::default()
        };
        let mut copy = record_duplicate::copy_in_transaction(
            db, &mut tx, &request, omitted, actor, role, preferences, indexer, operation,
        ).await?;
        if !copy.replayed {
            let reference = reference(&mut tx, db, profile, copy.id, record, actor, preferences, indexer).await?;
            copy.written.push(IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: profile.clone(), table_name: REFERENCES.into(), row_id: reference,
            }));
        }
        write_transaction::commit(tx, Some(actor)).await?;
        for command in copy.written {
            notify_indexer(indexer, command);
        }
        Ok(api::InvoiceDraft { record_id: copy.id })
    }).await
}

async fn reference(
    tx: &mut Transaction<'_, Postgres>,
    db: &DatabaseContext,
    profile: &str,
    invoice: i64,
    original: i64,
    actor: Uuid,
    preferences: &UserTablePreferences,
    indexer: &mpsc::Sender<IndexCommand>,
) -> Result<i64, Status> {
    let link = |id| CellWrite::from(Cell::Link { id, version: None }.to_proto());
    let insert = TransactionalInsert {
        profile_name: profile.into(),
        table_name: REFERENCES.into(),
        row: IncomingRow::Public(std::collections::HashMap::from([
            ("Invoice".to_owned(), link(invoice)),
            ("Original invoice".to_owned(), link(original)),
            (
                "Purpose".to_owned(),
                Cell::Text("change".into()).to_proto().into(),
            ),
        ])),
        actor,
        user_timezone: preferences.timezone.clone(),
        phone_country: Some(preferences.phone_country.clone()),
    };
    Ok(
        insert_row_in_transaction(db, tx, insert, indexer, &mut LinkDisplayCache::default())
            .await?
            .inserted_id,
    )
}
