//! What the module does, independent of transport.

use common::proto::kompress::einvoicing::{self as api, ChannelChange, WaitingPolicy, put_channel_response::Outcome};
use sqlx::PgConnection;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use super::format::Format;
use super::protocol::Protocol;
use super::postman::{self, problem::{self, Problem, Work}};
use super::storage::{self, Channel, DeliveryStatus};
use crate::db::DatabaseContext;
use crate::modules::xml;
use crate::search::IndexCommand;

pub(super) mod draft;

/// The profile's schema id, if both this module and XML are enabled for it.
pub(crate) async fn require_enabled(
    connection: &mut PgConnection,
    profile: &str,
) -> Result<i64, Status> {
    let schema_id = xml::service::require_enabled(&mut *connection, profile).await?;
    let modules = crate::capabilities::for_profile_on(&mut *connection, profile).await?;
    if !modules.contains(super::ID) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-73a793f299e9",
            &[("v0", super::ID.to_string())],
        ));
    }
    Ok(schema_id)
}

pub(crate) async fn put_format(
    db: &DatabaseContext,
    format: api::Format,
) -> Result<api::Format, Status> {
    let format = Format::from_proto(&format)?;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    storage::save_format(&mut tx, &format).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(format.to_proto())
}

pub(crate) async fn get_format(db: &DatabaseContext, name: &str) -> Result<api::Format, Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    Ok(storage::load_format(&mut connection, name)
        .await?
        .1
        .to_proto())
}

pub(crate) async fn list_formats(db: &DatabaseContext) -> Result<Vec<api::Format>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let mut formats = Vec::new();
    for name in storage::format_names(&mut tx).await? {
        formats.push(storage::load_format(&mut tx, &name).await?.1.to_proto());
    }
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(formats)
}

pub(crate) async fn delete_format(db: &DatabaseContext, name: &str) -> Result<(), Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    storage::delete_format(&mut connection, name).await
}

#[cfg(test)]
pub(crate) async fn put_channel(
    db: &DatabaseContext,
    channel: api::Channel,
) -> Result<api::Channel, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &channel.profile_name).await?;
    storage::save_channel(&mut tx, schema_id, &channel).await?;
    let saved = storage::load_channel(&mut tx, schema_id, &channel.name).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(saved.to_proto(&channel.profile_name))
}

pub(super) struct Selection {
    pub change: ChannelChange,
    pub target: i64,
    pub expected: Vec<i64>,
    pub waiting: WaitingPolicy,
}

impl Selection {
    pub(super) fn read(input: &api::ChannelSelection) -> Result<Self, Status> {
        let change = ChannelChange::try_from(input.change).map_err(|_| postman::changed())?;
        let waiting = WaitingPolicy::try_from(input.waiting).map_err(|_| postman::changed())?;
        let target = input.target_id;
        // A single account is normal. Allow a small set of older active accounts.
        if input.expected_active_ids.len() > 64 {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-selection-limit"));
        }
        let mut expected = input.expected_active_ids.clone();
        expected.sort_unstable();
        if change == ChannelChange::Unspecified || waiting == WaitingPolicy::Unspecified
            || target < 0 || (change == ChannelChange::Connect) != (target == 0)
            || expected.iter().any(|id| *id <= 0) || expected.windows(2).any(|ids| ids[0] == ids[1])
        {
            return Err(postman::changed());
        }
        Ok(Self { change, target, expected, waiting })
    }

    fn fetch_waiting(&self) -> bool {
        self.waiting == WaitingPolicy::Fetch && self.expected.iter().any(|id| *id != self.target)
    }

    async fn snapshot(&self, connection: &mut PgConnection, schema: i64) -> Result<Vec<Channel>, Status> {
        let channels = storage::list_channels(connection, schema).await?;
        if storage::active_ids(connection).await? != self.expected
            || self.expected.iter().any(|id| !channels.iter().any(|c| c.id == *id && !c.disabled))
        {
            return Err(postman::changed());
        }
        Ok(channels)
    }
}

pub(super) async fn rename(
    db: &DatabaseContext,
    input: &api::Channel,
    selection: &Selection,
) -> Result<api::Channel, Status> {
    let name = input.name.trim();
    if name.is_empty() || selection.expected != [selection.target] {
        return Err(postman::changed());
    }
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = require_enabled(&mut tx, &input.profile_name).await?;
    storage::lock_accounts(&mut tx).await?;
    selection.snapshot(&mut tx, schema).await?;
    if storage::find_channel(&mut tx, schema, name).await?.is_some_and(|c| c.id != selection.target) {
        return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-postman-duplicate"));
    }
    sqlx::query("UPDATE einvoicing_channels SET name = $3 WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(selection.target).bind(name).execute(&mut *tx).await.map_err(crate::error::database)?;
    let saved = storage::load_channel(&mut tx, schema, name).await?;
    tx.commit().await.map_err(crate::error::database)?;
    Ok(saved.to_proto(&input.profile_name))
}

/// No database connection is held across provider calls. Commit only if both
/// the selected account and the accounts we just drained are still the same.
pub(super) async fn connect_channel<'a>(
    db: &DatabaseContext,
    mut input: api::Channel,
    selection: Selection,
    authorize: impl Future<Output = Result<(&'a mpsc::Sender<IndexCommand>, xml::Writer), Status>>,
) -> Result<Outcome, Status> {
    let (schema, channels) = {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        let schema = require_enabled(&mut connection, &input.profile_name).await?;
        let channels = selection.snapshot(&mut connection, schema).await?;
        if selection.change == ChannelChange::Connect && storage::find_channel(&mut connection, schema, &input.name).await?.is_some() {
            return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-postman-duplicate"));
        }
        (schema, channels)
    };
    let target = channels.iter().find(|c| c.id == selection.target);
    match (selection.change, target) {
        (ChannelChange::Connect, None) if selection.target == 0 => {}
        (ChannelChange::UseAgain, Some(old)) if old.disabled || selection.expected.len() > 1 => {
            input = old.to_proto(&input.profile_name);
        }
        (ChannelChange::ChangeKey, Some(old)) if selection.expected == [old.id] => {
            let keys = input.credentials;
            input = old.to_proto(&input.profile_name);
            input.credentials = keys;
        }
        // The same account once more, under its own name. Sandbox and real
        // invoices never share a connection.
        (ChannelChange::GoLive, Some(old)) if old.protocol == Protocol::Ipostar => {
            let (name, keys) = (input.name, input.credentials);
            input = old.to_proto(&input.profile_name);
            input.name = name;
            input.credentials = old.credentials.clone().into_iter().collect();
            input.credentials.extend(keys.into_iter().filter(|(_, key)| !key.trim().is_empty()));
        }
        _ => return Err(postman::changed()),
    }
    let previous = target.filter(|_| selection.change != ChannelChange::GoLive);
    input.disabled = true;
    let mut candidate = storage::proposed_channel(&input, previous)?;
    let mut result = postman::probe(&candidate).await?;
    if candidate.protocol == Protocol::Ipostar && candidate.participant_id.is_empty() && !result.participant_id.is_empty() {
        candidate.participant_id = result.participant_id.clone();
        let verified = postman::probe(&candidate).await?;
        if verified.environment() != result.environment() || verified.company_id != result.company_id
            || (result.company_id.is_empty() && verified.company_name != result.company_name) {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-profile"));
        }
        input.participant_id = candidate.participant_id;
        result = verified;
    }
    if input.participant_id.trim().is_empty() {
        return Ok(Outcome::ParticipantRequired(api::ParticipantRequired {}));
    }
    if let Some(old) = target.filter(|old| old.protocol == Protocol::Ipostar) {
        let same = {
            let mut connection = db.acquire().await.map_err(crate::error::internal)?;
            postman::check_environment(&mut connection, schema, old.id, result.environment()).await
        };
        match (selection.change, same) {
            (ChannelChange::GoLive, Err(error)) if postman::is_activation(&error) => {}
            (ChannelChange::GoLive, Ok(())) => {
                return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-not-activated"));
            }
            (change, Err(error)) => {
                if change == ChannelChange::UseAgain {
                    postman::note_activation(db, schema, old.id, &error).await;
                } else if postman::is_activation(&error) {
                    // The new key proves it for the account, not for the saved key.
                    postman::mark_activated(db, old.id).await;
                }
                return Err(error);
            }
            (_, Ok(())) => {}
        }
    }
    if !result.inbox_readable {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-inbox"));
    }
    input.disabled = false;
    if selection.fetch_waiting() {
        let (indexer, writer) = authorize.await?;
        for old in channels.iter().filter(|c| selection.expected.contains(&c.id) && c.id != selection.target) {
            let page = postman::inbox::receive(
                db, indexer, &writer, &input.profile_name, schema, old, postman::inbox::Fetch::BeforeSwitch,
            ).await;
            match page {
                Ok(page) if page.failures.is_empty() && !page.has_more => {}
                Err(error) if !matches!(error.code(), tonic::Code::Unavailable | tonic::Code::FailedPrecondition) => {
                    return Err(error);
                }
                _ => {
                    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
                    if selection.snapshot(&mut connection, schema).await? != channels {
                        return Err(postman::changed());
                    }
                    return Ok(Outcome::InboxPending(api::InboxPending {}));
                }
            }
        }
    }
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    // The accounts are read again after their lock, so the transaction can not be serializable.
    crate::capabilities::runtime::selection::wait_for_selection(&mut tx).await?;
    storage::lock_accounts(&mut tx).await?;
    if require_enabled(&mut tx, &input.profile_name).await? != schema
        || selection.snapshot(&mut tx, schema).await? != channels
    {
        return Err(postman::changed());
    }
    if previous.is_none() && storage::find_channel(&mut tx, schema, &input.name).await?.is_some() {
        return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-postman-duplicate"));
    }
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE, receiving_problem = NULL, updated_at = CURRENT_TIMESTAMP
                 WHERE schema_id = $1 AND NOT disabled AND id <> $2")
        .bind(schema).bind(previous.map_or(0, |old| old.id)).execute(&mut *tx).await.map_err(crate::error::database)?;
    let verified = storage::VerifiedChannel { previous, environment: result.environment() };
    storage::save_channel_if_current(&mut tx, schema, &input, Some(verified)).await?;
    let saved = storage::load_channel(&mut tx, schema, &input.name).await?;
    let ended = if matches!(selection.change, ChannelChange::Connect | ChannelChange::GoLive) {
        storage::continue_sandboxes(&mut tx, saved.id, selection.target).await?
    } else {
        Vec::new()
    };
    tx.commit().await.map_err(crate::error::internal)?;
    for sandbox in ended {
        storage::let_go(db, schema, sandbox).await;
    }
    Ok(Outcome::Saved(api::SavedChannel { channel: Some(saved.to_proto(&input.profile_name)), test: Some(result) }))
}

#[cfg(test)]
pub(crate) async fn list_channels(
    db: &DatabaseContext,
    profile: &str,
) -> Result<Vec<api::Channel>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let channels = storage::list_channels(&mut tx, schema_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(channels
        .iter()
        .map(|channel| channel.to_proto(profile))
        .collect())
}

pub(crate) async fn delete_channel(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
) -> Result<(), Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    storage::delete_channel(&mut tx, schema_id, name).await?;
    tx.commit().await.map_err(crate::error::internal)
}

/// Read the type through the primary XML mapping. A layout must never
/// switch to another header table, including after a mapping is edited.
pub(super) async fn select_layout(
    connection: &mut PgConnection,
    schema: i64,
    channel: &Channel,
    record_id: i64,
    base: xml::service::Template,
) -> Result<(storage::Layout, xml::service::Template), Status> {
    if channel.layouts.is_empty() {
        return Ok((channel.primary_layout(), base));
    }
    let column = storage::type_column(&base)?;
    let source = crate::catalog::shared::table_source::load(&mut *connection, channel.table_id).await?;
    let field = crate::catalog::shared::schema_qualifier::quote_identifier(column);
    let code: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {field} FROM {} WHERE id = $1", source.read_sql()
    )))
    .bind(record_id).fetch_optional(&mut *connection).await.map_err(crate::error::database)?.flatten();
    let Some(layout) = channel.layouts.iter().find(|layout| {
        code.as_ref().is_some_and(|code| layout.type_codes.contains(code))
    }) else {
        return Ok((channel.primary_layout(), base));
    };
    let (_, template) = xml::service::mapping_on(connection, schema, &layout.mapping).await?;
    if template.scopes[0].table_id != channel.table_id || storage::type_column(&template)? != column {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-layout-source"));
    }
    Ok((storage::Layout { mapping: layout.mapping.clone(), format: layout.format.clone() }, template))
}

/// Only provider evidence can close a submission whose outcome is unknown.
/// Lock the same row a retry would claim. This operation never sends XML.
pub(crate) async fn reconcile_delivery(
    db: &DatabaseContext,
    input: &api::ReconcileDeliveryRequest,
    actor: Uuid,
) -> Result<api::Delivery, Status> {
    storage::retry_pending(db, &input.profile_name).await;
    let invalid = || crate::i18n::status(tonic::Code::InvalidArgument, "server-delivery-reconciliation-invalid");
    let stale = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-delivery-reconciliation-stale");
    let mut resolution = match api::DeliveryResolution::try_from(input.resolution) {
        Ok(api::DeliveryResolution::Accepted) => DeliveryStatus::Accepted,
        Ok(api::DeliveryResolution::NotAccepted) => DeliveryStatus::Rejected,
        _ => return Err(invalid()),
    };
    let evidence = input.evidence.trim();
    let provider_id = input.provider_document_id.trim();
    if evidence.is_empty() || evidence.chars().count() > 2000 || provider_id.chars().count() > 512
        || evidence.contains('\0') || provider_id.contains('\0')
    {
        return Err(invalid());
    }
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = require_enabled(&mut tx, &input.profile_name).await?;
    let (name, record_id, xml, protocol, status) = sqlx::query_as::<_, (String, i64, String, String, String)>(
        "SELECT channel.name, delivery.record_id, delivery.xml, delivery.route->>'protocol', delivery.status
         FROM einvoicing_deliveries delivery
         JOIN einvoicing_channels channel ON channel.id = delivery.channel_id AND channel.schema_id = delivery.schema_id
         WHERE delivery.schema_id = $1 AND delivery.id = $2 FOR UPDATE OF delivery",
    )
    .bind(schema).bind(input.delivery_id)
    .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
    .ok_or_else(super::archive::delivery_not_found)?;
    let channel = storage::load_channel(&mut tx, schema, &name).await?;
    let find = |row: &api::Delivery| row.id == input.delivery_id;
    let delivery = storage::deliveries(&mut tx, &channel, Some(record_id)).await?
        .into_iter().find(find).ok_or_else(stale)?;
    if !delivery.can_reconcile || delivery.status != input.expected_status
        || delivery.document_sha256 != input.document_sha256
    {
        return Err(stale());
    }
    if crate::digest::sha256_hex(xml.as_bytes()) != delivery.document_sha256 {
        return Err(crate::error::data_loss("Delivered invoice XML digest mismatch"));
    }
    let protocol = Protocol::parse(&protocol)?;
    if (!delivery.provider_document_id.is_empty() && provider_id != delivery.provider_document_id)
        || (resolution == DeliveryStatus::Accepted && provider_id.is_empty())
    {
        return Err(invalid());
    }
    // A try can turn out to be real if its account was activated in the middle
    // of it. It then belongs to the connection for real sending.
    let mut real = None;
    if protocol == Protocol::Ipostar && resolution == DeliveryStatus::Accepted {
        if let Some(name) = storage::real_connection(&mut tx, channel.id).await? {
            real = Some(storage::load_channel(&mut tx, schema, &name).await?);
        }
        tx.rollback().await.map_err(crate::error::internal)?;
        let channel = real.as_ref().unwrap_or(&channel);
        let asked = postman::Asked::ByHand { tried: real.is_some() };
        let report = postman::verify_submission(db, &input.profile_name, schema, channel, provider_id, &xml, asked).await?;
        tx = db.begin().await.map_err(crate::error::internal)?;
        if require_enabled(&mut tx, &input.profile_name).await? != schema {
            return Err(stale());
        }
        storage::lock_receiver(&mut tx, schema, channel).await?;
        // Nothing follows a try of an activated account any more. It is over.
        let ended = real.is_some() && report.sandbox();
        resolution = if ended { DeliveryStatus::Tested } else { report.status() };
        report.save(&mut tx, input.delivery_id).await?;
        if ended {
            real = None;
        }
    }
    let updated = sqlx::query(
        "UPDATE einvoicing_deliveries
         SET previous_status = status, status = $3, resolution_evidence = $4, resolved_by = $5,
             resolved_at = clock_timestamp(), provider_document_id = $6,
             channel_id = COALESCE($9, channel_id), sandbox = sandbox AND $9::BIGINT IS NULL,
             route = route || jsonb_strip_nulls(jsonb_build_object('channel', $10::TEXT))
         WHERE schema_id = $1 AND id = $2 AND NOT retried AND status = $7 AND document_sha256 = $8",
    )
    .bind(schema).bind(input.delivery_id).bind(resolution.as_str()).bind(evidence).bind(actor).bind(provider_id)
    .bind(DeliveryStatus::parse(&status)?.as_str()).bind(&input.document_sha256)
    .bind(real.as_ref().map(|real| real.id)).bind(real.as_ref().map(|real| real.name.as_str()))
    .execute(&mut *tx).await.map_err(crate::error::database)?;
    if updated.rows_affected() != 1 {
        return Err(stale());
    }
    storage::notify_delivery(&mut tx, input.delivery_id).await?;
    let mut updated = storage::deliveries(&mut tx, real.as_ref().unwrap_or(&channel), Some(record_id)).await?
        .into_iter().find(find).ok_or_else(stale)?;
    tx.commit().await.map_err(crate::error::database)?;
    updated.archive_id = storage::settle_submission(
        db, &input.profile_name, Some(actor), input.delivery_id, resolution,
    ).await;
    Ok(updated)
}

/// Check configuration independently of activation so disabled channels can be tested.
pub(super) fn ready(channel: &Channel) -> Result<(), Status> {
    if channel.endpoint.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-5b8f2e6d0c39",
            &[("v0", channel.name.clone())],
        ));
    }
    if let Some((header, _)) = channel.headers.iter().find(|(_, value)| value.is_empty()) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-8a3d1f7c6e24",
            &[("v0", header.clone())],
        ));
    }
    for &name in channel.protocol.credentials() {
        if channel.credentials.get(name).is_none_or(String::is_empty) {
            return Err(super::credential_missing(name));
        }
    }
    Ok(())
}

pub(super) async fn load_channel(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
) -> Result<(i64, Channel), Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let channel = storage::load_channel(&mut tx, schema_id, channel).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok((schema_id, channel))
}

/// Signs in to the channel's endpoint; nothing is sent.
pub(crate) async fn test_channel(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
) -> Result<api::TestChannelResponse, Status> {
    let (schema, channel) = load_channel(db, profile, channel).await?;
    postman::test(db, schema, &channel).await
}

/// Keep the provider payload before parsing. Acknowledge it only after
/// its rows or import error and archive entry have committed.
pub(crate) async fn receive_documents(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &xml::Writer,
    request: &api::ReceiveDocumentsRequest,
) -> Result<api::ReceiveDocumentsResponse, Status> {
    let profile = request.profile_name.as_str();
    storage::retry_pending(db, profile).await;
    let (schema_id, channel) = load_channel(db, profile, &request.channel).await?;
    {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        storage::require_current(&mut connection, &channel).await?;
    }
    if channel.participant_id.is_empty() {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-id"));
    }
    let received = postman::inbox::receive(
        db, indexer, writer, profile, schema_id, &channel, postman::inbox::Fetch::Everything,
    ).await;
    // Copying their files is work of its own. The receive neither waits for it nor learns how it ended.
    if received.as_ref().is_ok_and(|received| received.received_count > 0) {
        super::received_files::background::wake();
    }
    // Only a durable feed is also read by itself, so only there somebody has
    // to learn later that nothing arrives any more.
    if !channel.protocol.postman().capabilities().durable_cursor {
        return received;
    }
    let mut response = match received {
        Ok(response) => response,
        Err(error) if error.code() == tonic::Code::Aborted => return Err(error),
        Err(error) => {
            let problem = Work::Receiving.note(db, schema_id, &channel, Some(problem::of_status(&error))).await;
            if Problem::in_status(&error).is_none() {
                return Err(error);
            }
            return Ok(api::ReceiveDocumentsResponse { has_more: true, problem, ..Default::default() });
        }
    };
    let failed = |failure: &api::ReceiveFailure| api::PostmanProblem {
        message: crate::i18n::text_args("server-receipt-failed", &[
            ("id", failure.provider_document_id.clone()), ("detail", failure.error.clone()),
        ]),
        ..Default::default()
    };
    let problem = response.problem.take().or_else(|| response.failures.first().map(failed));
    if problem.is_some() || !response.has_more {
        response.problem = Work::Receiving.note(db, schema_id, &channel, problem).await;
    }
    Ok(response)
}

pub(super) async fn history(
    connection: &mut PgConnection,
    schema: i64,
    name: &str,
) -> Result<storage::History, Status> {
    if name.is_empty() {
        Ok(storage::History::Profile(schema))
    } else {
        Ok(storage::History::Channel(storage::load_channel(connection, schema, name).await?.id))
    }
}

#[cfg(test)]
pub(crate) async fn list_received(
    db: &DatabaseContext,
    request: &api::ListReceivedDocumentsRequest,
) -> Result<api::ListReceivedDocumentsResponse, Status> {
    super::received_list::page(db, "UTC", request).await
}

/// Use the original submission even when there is no archive entry (e.g. sandbox).
pub(super) async fn delivery_xml(
    db: &DatabaseContext,
    request: &api::GetDeliveryXmlRequest,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::load_channel(&mut tx, schema, &request.channel).await?;
    let (xml, digest) = sqlx::query_as::<_, (String, String)>(
        "SELECT xml, document_sha256 FROM einvoicing_deliveries WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    ).bind(schema).bind(channel.id).bind(request.delivery_id)
        .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?.ok_or_else(super::archive::delivery_not_found)?;
    storage::verify_xml(&xml, &digest)?;
    Ok(xml)
}

pub(crate) async fn get_received(
    db: &DatabaseContext,
    request: &api::GetReceivedDocumentRequest,
) -> Result<api::GetReceivedDocumentResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::load_channel(&mut tx, schema_id, &request.channel).await?;
    let found = storage::received_with_xml(&mut tx, &channel, request.id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    found.ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5e2a9c7d1b84"))
}

#[cfg(test)]
pub(crate) async fn list_deliveries(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
    record_id: i64,
) -> Result<Vec<api::Delivery>, Status> {
    delivery_page(db, profile, channel, record_id, None, 50).await
}

/// Why sent invoices are not followed right now, until the next successful look.
pub(super) async fn following_problem(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
) -> Result<Option<api::PostmanProblem>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = require_enabled(&mut tx, profile).await?;
    let scope = history(&mut tx, schema, channel).await?;
    Work::Following.standing(&mut tx, schema, &scope).await
}

pub(super) async fn delivery_page(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
    record_id: i64,
    before: Option<i64>,
    limit: i64,
) -> Result<Vec<api::Delivery>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = require_enabled(&mut tx, profile).await?;
    let scope = history(&mut tx, schema, channel).await?;
    let record = (record_id != 0).then_some(record_id);
    let deliveries = storage::delivery_page(&mut tx, scope, record, before, Some(limit)).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(deliveries)
}
