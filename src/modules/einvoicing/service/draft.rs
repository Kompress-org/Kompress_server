//! An issued invoice can only be changed by issuing another document.
use super::{FreezeState, api, storage, write_transaction, xml};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    cell::Cell, column_mapping::load_table_column_mappings, link_paths::LinkDisplayCache,
    row_data::{ColumnNames, PhysicalRow},
};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::{presets::DocumentType, received::{CAC, CBC}};
use crate::modules::xml::service::{Element, Value};
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::{
    grpc::UserTablePreferences,
    operations::{
        post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction},
        record_duplicate,
    },
};
use common::proto::kompress::{common::CellWrite, tables_data::RecordDuplicateRequest};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

fn child<'a>(element: &'a Element, namespace: &str, name: &str) -> Result<&'a Element, Status> {
    element.children.iter().find(|field| field.matches(Some(namespace), name)).ok_or_else(unavailable)
}

fn column<'a>(parent: &'a Element, name: &str) -> Result<&'a str, Status> {
    match child(parent, CBC, name)?.text.export.as_ref() {
        Some(Value::Column { physical, .. }) => Ok(physical),
        _ => Err(unavailable()),
    }
}

// Purpose is local to the reference, so it has no XML path. Resolve its
// two-choice domain, never an editable label or the current formula result.
async fn purpose_column(connection: &mut sqlx::PgConnection, table: i64) -> Result<Option<String>, Status> {
    let rules = crate::table_validation::runtime::load_runtime_validations(connection, table).await?;
    let mut candidates = rules.into_iter().filter_map(|(column, rule)| {
        let options = rule.allowed_values?.values;
        (options.len() == 2 && ["advance", "change"].iter().all(|value| options.iter().any(|item| item == value)))
            .then_some(column)
    });
    let purpose = candidates.next();
    Ok(purpose.filter(|_| candidates.next().is_none()))
}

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
        let (table, record, xml, digest, mapping) = sqlx::query_as::<_, (i64, i64, String, String, String)>(
            "SELECT source_table_id, record_id, xml, document_sha256, route->>'mapping' FROM einvoicing_deliveries
             WHERE schema_id = $1 AND id = $2 AND status = 'accepted' AND NOT sandbox AND NOT retried",
        ).bind(schema).bind(request.delivery_id).fetch_optional(&mut *tx).await
            .map_err(crate::error::database)?.ok_or_else(unavailable)?;
        rbac::authorize_catalogue_on(&mut tx, role, table, action::READ).await?;
        let (source, state) = storage::lock_source(&mut tx, table, record).await?;
        if state != FreezeState::Sealed || source.schema_id != schema {
            return Err(unavailable());
        }
        storage::verify_xml(&xml, &digest)?;
        let code = choices(&xml::parse(&xml)?).into_iter().find(|(action, _)| *action == kind)
            .map(|(_, code)| code).ok_or_else(unavailable)?;
        let expected_revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1", source.physical_relation(),
        ))).bind(record).fetch_one(&mut *tx).await.map_err(crate::error::database)?;
        let (_, template) = xml::service::mapping_on(&mut tx, schema, &mapping).await?;
        if template.scopes[0].table_id != table {
            return Err(unavailable());
        }
        let root = &template.root;
        let reference = root.children.iter().find(|field| {
            field.matches(Some(CAC), "BillingReference") && field.repeat.is_some_and(|repeat| repeat.exports)
        }).ok_or_else(unavailable)?;
        let references = &template.scopes[reference.repeat.ok_or_else(unavailable)?.scope];
        if references.parent != Some(0) || references.via.is_some() {
            return Err(unavailable());
        }
        rbac::authorize_catalogue_on(&mut tx, role, references.table_id, action::INSERT).await?;
        let purpose = purpose_column(&mut tx, references.table_id).await?.ok_or_else(unavailable)?;
        let owner = references.link.as_ref().ok_or_else(unavailable)?;
        let number = column(child(reference, CAC, "InvoiceDocumentReference")?, "ID")?;
        // The reference number is copied through the link to the original.
        let original_link: String = sqlx::query_scalar(
            "SELECT link.physical_name FROM table_definition_columns output
             JOIN table_definition_link_projections p ON p.output_column_id = output.id
             JOIN table_definition_columns link ON link.id = p.link_column_id
             JOIN table_definition_links target ON target.column_id = link.id
             WHERE output.table_definition_id = $1 AND output.physical_name = $2
               AND target.linked_table_id = $3 AND link.physical_name <> $4",
        ).bind(references.table_id).bind(number).bind(table).bind(owner)
            .fetch_optional(&mut *tx).await.map_err(crate::error::database)?.ok_or_else(unavailable)?;

        let names = ColumnNames::from_mappings(&load_table_column_mappings(&mut *tx, table, &[])
            .await.map_err(crate::error::database)?)?;
        let defaults = crate::tables_data::operations::value_overrides::targets(&mut *tx, table).await?;
        let mut data = std::collections::HashMap::new();
        let mut set = |physical: &str, value: Cell| -> Result<(), Status> {
            let write = if defaults.contains_key(physical) {
                CellWrite::manual(value.to_proto())
            } else {
                CellWrite::from(value.to_proto())
            };
            data.insert(names.alias(physical)?.to_owned(), write);
            Ok(())
        };
        set(storage::type_column(&template)?, Cell::Text(code.into()))?;
        set(column(root, "ID")?, Cell::Empty)?;
        set(column(root, "IssueDate")?, Cell::Empty)?;
        let mut omitted = Vec::new();
        if kind == api::DraftKind::CreditNote {
            for (parent, name) in [
                (None, "DueDate"), (None, "TaxPointDate"), (Some("Delivery"), "ActualDeliveryDate"),
                (Some("InvoicePeriod"), "StartDate"), (Some("InvoicePeriod"), "EndDate"),
            ] {
                let Some(group) = parent.map_or(Some(root), |group| child(root, CAC, group).ok()) else { continue };
                if let Ok(field) = column(group, name) {
                    set(field, Cell::Empty)?;
                }
            }
            for field in &root.children {
                if ["BillingReference", "AdditionalDocumentReference", "PaymentMeans"].iter()
                    .any(|name| field.matches(Some(CAC), name))
                    && let Some(repeat) = field.repeat.filter(|repeat| repeat.exports)
                {
                    let scope = &template.scopes[repeat.scope];
                    if scope.parent == Some(0) && scope.via.is_none() {
                        omitted.push(scope.table_id);
                    }
                }
            }
        }
        let request = RecordDuplicateRequest {
            profile_name: profile.clone(),
            table_name: source.relation,
            id: record,
            expected_revision,
            data,
            ..Default::default()
        };
        let mut copy = record_duplicate::copy_in_transaction(
            db, &mut tx, &request, &omitted, actor, role, preferences, indexer, operation,
        ).await?;
        if !copy.replayed {
            let link = |id| Cell::Link { id, version: None };
            let insert = TransactionalInsert {
                profile_name: profile.clone(),
                table_name: references.table_name.clone(),
                row: IncomingRow::MappedInputs(PhysicalRow::from_storage(std::collections::HashMap::from([
                    (owner.clone(), link(copy.id)),
                    (original_link, link(record)),
                    (purpose, Cell::Text("change".into())),
                ]))),
                actor,
                user_timezone: preferences.timezone.clone(),
                phone_country: Some(preferences.phone_country.clone()),
            };
            let reference = insert_row_in_transaction(db, &mut tx, insert, indexer, &mut LinkDisplayCache::default()).await?;
            copy.written.push(IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: profile.clone(), table_name: references.table_name.clone(), row_id: reference.inserted_id,
            }));
        }
        write_transaction::commit(tx, Some(actor)).await?;
        for command in copy.written {
            notify_indexer(indexer, command);
        }
        Ok(api::InvoiceDraft { record_id: copy.id })
    }).await
}
