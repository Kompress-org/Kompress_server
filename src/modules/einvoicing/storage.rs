//! Formats, channels, deliveries and received documents in the database.

use std::collections::BTreeMap;

use common::proto::kompress::document_data::DocumentRevisionRequest;
use common::proto::kompress::einvoicing as api;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use super::format::{Format, Severity};
use super::incoming::State;
use super::incoming_snapshot::Sealed;
use super::protocol::Protocol;
use super::review;
use super::{channel_not_found, format_not_found, invalid_channel};

pub(crate) async fn save_format(
    connection: &mut PgConnection,
    format: &Format,
) -> Result<(), Status> {
    let namespaces = serde_json::to_value(&format.namespaces).map_err(crate::error::internal)?;
    let id: i64 = sqlx::query_scalar!(
        "INSERT INTO einvoicing_formats (name, description, root_element, namespaces, deadline_path, deadline_days)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT ((lower(name))) DO UPDATE SET
             name = EXCLUDED.name, description = EXCLUDED.description,
             root_element = EXCLUDED.root_element, namespaces = EXCLUDED.namespaces,
             deadline_path = EXCLUDED.deadline_path, deadline_days = EXCLUDED.deadline_days,
             updated_at = CURRENT_TIMESTAMP
         RETURNING id",
        &format.name,
        &format.description,
        format.root.to_string(),
        namespaces,
        &format.deadline_path,
        format.deadline_days,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query!("DELETE FROM einvoicing_rules WHERE format_id = $1", id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    for (ordinal, rule) in format.rules.iter().enumerate() {
        sqlx::query!(
            "INSERT INTO einvoicing_rules (format_id, ordinal, path, required, allowed_values, severity, message)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            id,
            ordinal as i32,
            &rule.path,
            rule.required,
            rule.allowed_values.as_slice(),
            rule.severity.as_str(),
            &rule.message,
        )
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(())
}

/// The format and its id.
pub(crate) async fn load_format(
    connection: &mut PgConnection,
    name: &str,
) -> Result<(i64, Format), Status> {
    let row = sqlx::query!(
        "SELECT id, name, description, root_element, namespaces, deadline_path, deadline_days
         FROM einvoicing_formats WHERE lower(name) = lower($1)",
        name.trim(),
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| format_not_found(name))?;
    let id: i64 = row.id;
    let namespaces: Vec<(String, String)> =
        serde_json::from_value(row.namespaces).map_err(crate::error::internal)?;
    let rules = sqlx::query!(
        "SELECT path, required, allowed_values, severity, message
         FROM einvoicing_rules WHERE format_id = $1 ORDER BY ordinal",
        id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|rule| {
        Ok(api::Rule {
            path: rule.path,
            required: rule.required,
            allowed_values: rule.allowed_values,
            severity: Severity::parse(&rule.severity)?.to_proto() as i32,
            message: rule.message,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;
    let format = Format::from_proto(&api::Format {
        name: row.name,
        description: row.description,
        root_element: row.root_element,
        namespaces: namespaces
            .into_iter()
            .map(|(prefix, uri)| api::Namespace { prefix, uri })
            .collect(),
        rules,
        deadline_path: row.deadline_path,
        deadline_days: row.deadline_days,
    })?;
    Ok((id, format))
}

pub(crate) async fn format_names(connection: &mut PgConnection) -> Result<Vec<String>, Status> {
    sqlx::query_scalar!("SELECT name FROM einvoicing_formats ORDER BY lower(name)")
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)
}

pub(crate) async fn delete_format(connection: &mut PgConnection, name: &str) -> Result<(), Status> {
    let deleted = sqlx::query!("DELETE FROM einvoicing_formats WHERE lower(name) = lower($1)", name.trim())
        .execute(&mut *connection)
        .await
        .map_err(|error| match &error {
            sqlx::Error::Database(database) if database.is_foreign_key_violation() => {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-2e7b9c4a1f60")
            }
            _ => crate::error::internal(error),
        })?;
    if deleted.rows_affected() == 0 {
        return Err(format_not_found(name));
    }
    Ok(())
}

#[derive(Clone, PartialEq)]
pub(super) struct CreditMapping {
    pub format: String,
    pub mapping: String,
    pub table_id: i64,
}

/// A channel as stored. Header and credential values are secrets.
#[derive(Clone, PartialEq)]
pub(crate) struct Channel {
    pub id: i64,
    pub name: String,
    pub format: String,
    pub mapping: String,
    pub table_id: i64,
    pub(super) credit: Option<CreditMapping>,
    pub endpoint: String,
    pub headers: BTreeMap<String, String>,
    pub protocol: Protocol,
    pub credentials: BTreeMap<String, String>,
    pub participant_id: String,
    pub disabled: bool,
}

impl Channel {
    /// Keep header placeholders, but only report credentials that have values.
    pub(crate) fn to_proto(&self, profile: &str) -> api::Channel {
        api::Channel {
            profile_name: profile.to_string(),
            name: self.name.clone(),
            format: self.format.clone(),
            mapping: self.mapping.clone(),
            credit_note_format: self.credit.as_ref().map(|c| c.format.clone()).unwrap_or_default(),
            credit_note_mapping: self.credit.as_ref().map(|c| c.mapping.clone()).unwrap_or_default(),
            endpoint: self.endpoint.clone(),
            headers: self.headers.keys().map(|name| (name.clone(), String::new())).collect(),
            protocol: self.protocol.to_proto() as i32,
            credentials: self.credentials.iter()
                .filter(|(_, value)| !value.is_empty())
                .map(|(name, _)| (name.clone(), String::new()))
                .collect(),
            participant_id: self.participant_id.clone(),
            disabled: self.disabled,
        }
    }
}

fn validate_endpoint(endpoint: &str) -> Result<(), Status> {
    if endpoint.is_empty() {
        return Ok(());
    }
    let url = reqwest::Url::parse(endpoint)
        .map_err(|error| invalid_channel(format!("endpoint '{endpoint}': {error}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(invalid_channel("the endpoint must be an http or https URL"));
    }
    Ok(())
}

async fn find_mapping_id(
    connection: &mut PgConnection,
    schema_id: i64,
    mapping: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar!(
        "SELECT id FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2)",
        schema_id,
        mapping.trim(),
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c84d1f7a2b63",
            &[("v0", mapping.to_string())],
        )
    })
}

/// `scheme:value`, as Peppol names a participant (`0245:2020123456`).
fn validate_participant(participant: &str) -> Result<(), Status> {
    if participant.is_empty() {
        return Ok(());
    }
    match participant.split_once(':') {
        Some((scheme, value))
            if scheme.len() == 4
                && scheme.bytes().all(|byte| byte.is_ascii_digit())
                && !value.is_empty()
                && !value.contains(char::is_whitespace) =>
        {
            Ok(())
        }
        _ => Err(invalid_channel(format!(
            "participant id '{participant}' is not scheme:value, e.g. 0245:2020123456"
        ))),
    }
}

/// Creates or replaces a channel. A header or credential sent with an empty
/// value keeps its stored value, so clients never need to read secrets back.
/// A channel always has every credential its protocol needs, set or not.
pub(crate) async fn save_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    channel: &api::Channel,
) -> Result<(), Status> {
    let name = channel.name.trim();
    if name.is_empty() {
        return Err(invalid_channel("the channel has no name"));
    }
    let protocol = Protocol::from_proto(channel.protocol)?;
    let endpoint = super::postman::endpoint(protocol, channel)?;
    validate_endpoint(endpoint)?;
    let participant_id = channel.participant_id.trim();
    validate_participant(participant_id)?;
    let (format_id, _) = load_format(&mut *connection, &channel.format).await?;
    let mapping_id = find_mapping_id(&mut *connection, schema_id, &channel.mapping).await?;
    let (credit_format, credit_mapping) = match (channel.credit_note_format.trim(), channel.credit_note_mapping.trim()) {
        ("", "") => (None, None),
        ("", _) | (_, "") => return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-credit-pair")),
        (format, mapping) => (
            Some(load_format(connection, format).await?.0),
            Some(find_mapping_id(connection, schema_id, mapping).await?),
        ),
    };
    // Serialize even concurrent initial upserts. Receipt persistence takes a
    // shared lock on the same row after the HTTP response has arrived.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(lower($1), $2))")
        .bind(name).bind(schema_id)
        .execute(&mut *connection).await.map_err(crate::error::internal)?;
    let stored = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CHANNEL_SELECT} WHERE channel.schema_id = $1 AND lower(channel.name) = lower($2) FOR UPDATE OF channel"
    )))
    .bind(schema_id).bind(name)
    .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
    .map(self::channel).transpose()?;
    let changed = stored.as_ref().is_some_and(|old| {
        old.protocol != protocol || old.endpoint != endpoint
            || !old.participant_id.eq_ignore_ascii_case(participant_id)
    });
    if changed && let Some(old) = &stored {
        if has_receipts(connection, old.id).await? {
            return Err(invalid_channel("create a new channel for this receiver or endpoint to keep the original inbox"));
        }
        if old.protocol.postman().is_some() && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM einvoicing_deliveries
                            WHERE schema_id = $1 AND channel_id = $2 AND NOT retried
                              AND ($3 OR status IN ('pending', 'failed', 'unconfirmed')))",
        )
        .bind(schema_id).bind(old.id).bind(old.protocol == Protocol::Ipostar)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)? {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-route"));
        }
    }
    // Issued route digests include the original spelling of the participant.
    let participant_id = stored.as_ref()
        .filter(|old| old.participant_id.eq_ignore_ascii_case(participant_id))
        .map(|old| old.participant_id.clone()).unwrap_or_else(|| participant_id.to_string());
    let (stored_headers, stored_credentials) = stored
        .filter(|old| old.protocol == protocol && old.endpoint == endpoint
            && (protocol != Protocol::Ipostar || !changed || (old.disabled && old.participant_id.is_empty())))
        .map(|channel| (channel.headers, channel.credentials))
        .unwrap_or_default();
    let mut headers = BTreeMap::new();
    for (header, value) in &channel.headers {
        let header = header.trim().to_ascii_lowercase();
        reqwest::header::HeaderName::from_bytes(header.as_bytes())
            .map_err(|_| invalid_channel(format!("'{header}' is not a valid header name")))?;
        let value = if value.is_empty() {
            stored_headers.get(&header).cloned().unwrap_or_default()
        } else {
            reqwest::header::HeaderValue::from_str(value).map_err(|_| {
                invalid_channel(format!("the value of header '{header}' is not valid"))
            })?;
            value.clone()
        };
        headers.insert(header, value);
    }
    if let Some(unknown) = channel
        .credentials
        .keys()
        .find(|name| !protocol.credentials().contains(&name.trim()))
    {
        return Err(invalid_channel(format!(
            "the {} protocol has no credential '{unknown}'",
            protocol.as_str()
        )));
    }
    let credentials = protocol
        .credentials()
        .iter()
        .map(|name| {
            let given = channel
                .credentials
                .iter()
                .find(|(given, _)| given.trim() == *name)
                .map(|(_, value)| value.trim())
                .unwrap_or_default();
            let value = if given.is_empty() {
                stored_credentials.get(*name).cloned().unwrap_or_default()
            } else {
                given.to_string()
            };
            (name.to_string(), value)
        })
        .collect::<BTreeMap<_, _>>();
    if protocol == Protocol::Ipostar && !credentials["api_key"].is_empty() {
        digital_postman::Provider::ipostar(&credentials["api_key"]).map_err(super::provider_failed)?;
    }
    sqlx::query(
        "INSERT INTO einvoicing_channels
             (schema_id, name, format_id, mapping_id, endpoint, headers, protocol, credentials, participant_id, disabled,
              credit_note_format_id, credit_note_mapping_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $12, $13)
         ON CONFLICT (schema_id, (lower(name))) DO UPDATE SET
             name = EXCLUDED.name, format_id = EXCLUDED.format_id, mapping_id = EXCLUDED.mapping_id,
             endpoint = EXCLUDED.endpoint, headers = EXCLUDED.headers, protocol = EXCLUDED.protocol,
             credentials = EXCLUDED.credentials, participant_id = EXCLUDED.participant_id,
             credit_note_format_id = EXCLUDED.credit_note_format_id, credit_note_mapping_id = EXCLUDED.credit_note_mapping_id,
             disabled = EXCLUDED.disabled,
             sandbox = CASE WHEN NOT $11 THEN einvoicing_channels.sandbox END,
             inbox_cursor = CASE WHEN NOT $11 THEN einvoicing_channels.inbox_cursor END,
             updated_at = CURRENT_TIMESTAMP",
    )
    .bind(schema_id).bind(name).bind(format_id).bind(mapping_id).bind(endpoint)
    .bind(serde_json::to_value(&headers).map_err(crate::error::internal)?)
    .bind(protocol.as_str())
    .bind(serde_json::to_value(&credentials).map_err(crate::error::internal)?)
    .bind(participant_id).bind(channel.disabled).bind(changed)
    .bind(credit_format).bind(credit_mapping)
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

const CHANNEL_SELECT: &str = "SELECT channel.id, channel.name, format.name AS format, mapping.name AS mapping, mapping.table_id,
            credit_format.name AS credit_format, credit.name AS credit_mapping, credit.table_id AS credit_table,
            channel.endpoint, channel.headers, channel.protocol, channel.credentials, channel.participant_id, channel.disabled
     FROM einvoicing_channels channel
     JOIN einvoicing_formats format ON format.id = channel.format_id
     JOIN xml_mappings mapping ON mapping.id = channel.mapping_id
     LEFT JOIN einvoicing_formats credit_format ON credit_format.id = channel.credit_note_format_id
     LEFT JOIN xml_mappings credit ON credit.id = channel.credit_note_mapping_id";

fn channel(row: sqlx::postgres::PgRow) -> Result<Channel, Status> {
    Ok(Channel {
        id: row.get("id"),
        name: row.get("name"),
        format: row.get("format"),
        mapping: row.get("mapping"),
        credit: row.get::<Option<String>, _>("credit_mapping").map(|mapping| CreditMapping {
            mapping,
            format: row.get("credit_format"),
            table_id: row.get("credit_table"),
        }),
        table_id: row.get("table_id"),
        endpoint: row.get("endpoint"),
        headers: serde_json::from_value(row.get("headers")).map_err(crate::error::internal)?,
        protocol: Protocol::parse(row.get("protocol"))?,
        credentials: serde_json::from_value(row.get("credentials"))
            .map_err(crate::error::internal)?,
        participant_id: row.get("participant_id"),
        disabled: row.get("disabled"),
    })
}

pub(super) async fn find_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<Option<Channel>, Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CHANNEL_SELECT} WHERE channel.schema_id = $1 AND lower(channel.name) = lower($2)"
    )))
    .bind(schema_id)
    .bind(name.trim())
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .map(channel)
    .transpose()
}

pub(crate) async fn load_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<Channel, Status> {
    find_channel(connection, schema_id, name)
        .await?
        .ok_or_else(|| channel_not_found(name))
}

pub(crate) async fn list_channels(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<Channel>, Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CHANNEL_SELECT} WHERE channel.schema_id = $1 ORDER BY lower(channel.name)"
    )))
    .bind(schema_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(channel)
    .collect()
}

async fn has_receipts(connection: &mut PgConnection, channel_id: i64) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM e_inbox WHERE channel_id = $1)")
        .bind(channel_id)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)
}

pub(crate) async fn delete_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<(), Status> {
    // Serialize deletion with the channel FK taken by a pending send.
    // Cascading deletion must not erase the evidence of an issued send.
    let id: i64 = sqlx::query_scalar(
        "SELECT id FROM einvoicing_channels WHERE schema_id = $1 AND lower(name) = lower($2) FOR UPDATE",
    )
    .bind(schema_id).bind(name.trim())
    .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
    .ok_or_else(|| channel_not_found(name))?;
    let used: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM einvoicing_deliveries WHERE channel_id = $1)",
    )
    .bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if used {
        return Err(invalid_channel("this channel has invoice deliveries"));
    }
    if has_receipts(connection, id).await? {
        return Err(invalid_channel("this channel has received documents"));
    }
    let deleted = sqlx::query!(
        "DELETE FROM einvoicing_channels WHERE schema_id = $1 AND lower(name) = lower($2)",
        schema_id,
        name.trim(),
    )
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if deleted.rows_affected() == 0 {
        return Err(channel_not_found(name));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeliveryStatus {
    /// Recorded before the send; what the endpoint answered is not known yet.
    Pending,
    Accepted,
    Rejected,
    Failed,
    /// A success answer that did not confirm the document was taken.
    Unconfirmed,
}

impl DeliveryStatus {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
            Self::Unconfirmed => "unconfirmed",
        }
    }

    pub(super) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "pending" => Ok(Self::Pending),
            "accepted" => Ok(Self::Accepted),
            "rejected" => Ok(Self::Rejected),
            "failed" => Ok(Self::Failed),
            "unconfirmed" => Ok(Self::Unconfirmed),
            other => Err(crate::error::internal(format!(
                "unknown delivery status '{other}'"
            ))),
        }
    }

    fn to_proto(self) -> api::DeliveryStatus {
        match self {
            Self::Pending => api::DeliveryStatus::Pending,
            Self::Accepted => api::DeliveryStatus::Accepted,
            Self::Rejected => api::DeliveryStatus::Rejected,
            Self::Failed => api::DeliveryStatus::Failed,
            Self::Unconfirmed => api::DeliveryStatus::Unconfirmed,
        }
    }
}

/// Released for another send as finally failed, but the provider's latest
/// report says otherwise. It counts as accepted wherever sending is decided.
pub(super) const CONTRADICTED: &str = "delivery.status = 'rejected' AND delivery.previous_status IS NOT DISTINCT FROM 'accepted'
     AND delivery.progress IS DISTINCT FROM 'undelivered'";

/// A provider report is stored under the same row locks. It either comes first
/// and blocks this send, or waits until the send is reserved.
pub(super) async fn lock_deliveries(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    record_id: i64,
) -> Result<(), Status> {
    sqlx::query(
        "SELECT id FROM einvoicing_deliveries WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3
         ORDER BY id FOR UPDATE",
    )
    .bind(schema_id).bind(table_id).bind(record_id)
    .execute(connection).await.map_err(crate::error::internal)?;
    Ok(())
}

/// Finalization takes the same run lock. Read the latest issue after
/// acquiring it, and hold it only until the durable reservation commits.
pub(super) async fn lock_for_send(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
    revision: Option<&DocumentRevisionRequest>,
) -> Result<(), Status> {
    if let Some(revision) = revision {
        sqlx::query("SELECT id FROM doc_runs WHERE schema_id = $1 AND id = $2 FOR UPDATE")
            .bind(schema_id).bind(revision.document_id)
            .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    }
    lock_channel(connection, schema_id, name).await
}

pub(super) async fn lock_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<(), Status> {
    sqlx::query(
        "SELECT channel.id FROM einvoicing_channels channel
         JOIN einvoicing_formats format ON format.id IN (channel.format_id, channel.credit_note_format_id)
         JOIN xml_mappings mapping ON mapping.id IN (channel.mapping_id, channel.credit_note_mapping_id)
         WHERE channel.schema_id = $1 AND lower(channel.name) = lower($2)
         ORDER BY format.id, mapping.id FOR SHARE OF channel, format, mapping",
    )
    .bind(schema_id).bind(name.trim())
    .fetch_all(&mut *connection).await.map_err(crate::error::internal)?
    .first().ok_or_else(|| channel_not_found(name))?;
    Ok(())
}

/// Only one original may match. Count distinct source records and payloads
/// before opening the XML, even if a candidate uses inaccessible tables.
/// Multiple successful submissions of identical bytes are one original.
pub(super) async fn original_invoice(
    connection: &mut PgConnection,
    sources: &review::Sources<'_>,
    number_key: &str,
    date: Option<jiff::civil::Date>,
) -> Result<Option<String>, Status> {
    let rows = sqlx::query_as::<_, (i64, i64, String, Vec<i64>, Option<i64>, Option<i32>, Option<i64>)>(
        "WITH candidates AS (
             SELECT (issued_sources->0->>'table_def_id')::BIGINT AS source_table_id,
                    (issued_sources->0->>'record_id')::BIGINT AS record_id, invoice_xml_sha256 AS digest,
                    ARRAY(SELECT DISTINCT (source->>'table_def_id')::BIGINT
                          FROM jsonb_array_elements(issued_sources) source) AS tables,
                    document_run_id, last_revision, NULL::BIGINT AS delivery_id
             FROM doc_draft_cycles original
             WHERE schema_id = $1 AND invoice_number_key = $2 AND ($3::DATE IS NULL OR invoice_issue_date = $3)
               AND corrects_xml_sha256 IS NULL AND finalized_at IS NOT NULL AND discarded_at IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM doc_draft_cycles newer
                   WHERE newer.schema_id = original.schema_id AND newer.document_run_id = original.document_run_id
                     AND newer.last_revision > original.last_revision
                     AND newer.finalized_at IS NOT NULL AND newer.discarded_at IS NULL
               )
             UNION ALL
             SELECT source_table_id, record_id, document_sha256, source_table_ids,
                    NULL, NULL, id
             FROM einvoicing_deliveries
             WHERE schema_id = $1 AND invoice_number_key = $2 AND ($3::DATE IS NULL OR invoice_issue_date = $3)
               AND corrects_xml_sha256 IS NULL AND document_run_id IS NULL AND status = 'accepted'
         )
         SELECT DISTINCT ON (source_table_id, record_id, digest)
                source_table_id, record_id, digest, tables, document_run_id, last_revision, delivery_id
         FROM candidates
         ORDER BY source_table_id, record_id, digest, document_run_id, last_revision, delivery_id
         LIMIT 2",
    )
    .bind(sources.schema_id).bind(number_key).bind(date.map(|date| date.to_sqlx()))
    .fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let [(table, record, digest, tables, run, revision, delivery)] = rows.as_slice() else {
        return Ok(None);
    };
    if (*table, *record) == (sources.table_id, sources.record_id) || !tables.contains(table) {
        return Ok(None);
    }
    for id in tables {
        if sources.tables.contains(id) { continue }
        let Ok(role) = super::REVIEW_ROLE.try_with(Clone::clone) else { return Ok(None) };
        if let Err(status) = crate::auth::rbac::authorize_catalogue_read_on(connection, &role, *id).await {
            if status.code() == tonic::Code::PermissionDenied {
                return Ok(None);
            }
            return Err(status);
        }
    }
    let xml: Option<String> = match (run, revision, delivery) {
        (Some(run), Some(revision), None) => sqlx::query_scalar(
            "SELECT invoice_xml FROM doc_draft_cycles
             WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
               AND finalized_at IS NOT NULL AND discarded_at IS NULL",
        )
        .bind(sources.schema_id).bind(run).bind(revision)
        .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?,
        (None, None, Some(id)) => sqlx::query_scalar(
            "SELECT xml FROM einvoicing_deliveries WHERE schema_id = $1 AND id = $2 AND status = 'accepted'",
        )
        .bind(sources.schema_id).bind(id)
        .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?,
        _ => return Ok(None),
    };
    Ok(xml.filter(|xml| crate::digest::sha256_hex(xml.as_bytes()) == *digest))
}

/// Serialize number assignment across issuance and standalone sends. Existing
/// invoice reissues retain their own policy, but cannot reuse a correction ID.
pub(super) async fn number_conflicts(
    connection: &mut PgConnection,
    schema_id: i64,
    number_key: &str,
    original_key: Option<&str>,
    kind: review::NumberUse,
) -> Result<bool, Status> {
    use review::NumberUse::{Invoice, NewCorrection};
    let mut keys = [Some(number_key), original_key];
    keys.sort_unstable();
    for key in keys.into_iter().flatten() {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(key).bind(schema_id)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM doc_draft_cycles
                        WHERE schema_id = $1 AND invoice_number_key = $2
                          AND finalized_at IS NOT NULL AND discarded_at IS NULL
                          AND ($3 OR (corrects_xml_sha256 IS NULL) = $4))
             OR EXISTS (SELECT 1 FROM einvoicing_deliveries delivery
                        WHERE schema_id = $1 AND invoice_number_key = $2
                          AND NOT retried AND (status IN ('pending', 'accepted', 'failed', 'unconfirmed') OR ({CONTRADICTED}))
                          AND ($3 OR (corrects_xml_sha256 IS NULL) = $4))",
    )))
    .bind(schema_id).bind(number_key)
    .bind(matches!(kind, NewCorrection)).bind(!matches!(kind, Invoice))
    .fetch_one(connection).await.map_err(crate::error::internal)
}

/// A send about to happen, with the exact document that goes out.
pub(crate) struct BeginDelivery<'a> {
    pub channel: &'a Channel,
    pub schema_id: i64,
    pub table_id: i64,
    pub source_table_ids: &'a [i64],
    pub record_id: i64,
    pub revision: Option<&'a DocumentRevisionRequest>,
    pub xml: &'a str,
    pub document_sha256: &'a str,
    pub request_sha256: &'a str,
    pub(super) evidence: review::Evidence,
    pub archive_requested: bool,
}

pub(crate) struct Reservation {
    pub id: i64,
    pub key: uuid::Uuid,
    pub retry: bool,
}

/// Transfer the unique reservation only for an exact provider replay.
/// The original key's lifetime never restarts. Allow the full send timeout
/// before its expiry, even for an attempt that failed almost immediately.
pub(crate) async fn begin_delivery(
    connection: &mut PgConnection,
    delivery: BeginDelivery<'_>,
) -> Result<Option<Reservation>, Status> {
    let mut tx = sqlx::Connection::begin(connection).await.map_err(crate::error::internal)?;
    super::postman::require_active(delivery.channel)?;
    let replay = delivery.channel.protocol.postman()
        .filter(|kind| delivery.revision.is_some() || *kind == digital_postman::Kind::Ipostar);
    let previous = if replay.is_some() {
        sqlx::query_as::<_, (uuid::Uuid, jiff_sqlx::Timestamp, bool)>(
            "UPDATE einvoicing_deliveries SET retried = TRUE
             WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3 AND channel_id = $4
               AND document_run_id IS NOT DISTINCT FROM $5 AND document_revision IS NOT DISTINCT FROM $6
               AND document_sha256 = $7 AND route->>'protocol' = $9 AND route->>'endpoint' = $10
               AND lower(route->>'participant_id') = lower($11)
               AND request_sha256 = $8 AND status = 'failed' AND NOT retried
               AND retry_until > clock_timestamp() + INTERVAL '10 minutes'
             RETURNING idempotency_key, retry_until, archive_requested",
        )
        .bind(delivery.schema_id).bind(delivery.table_id).bind(delivery.record_id)
        .bind(delivery.channel.id).bind(delivery.revision.map(|revision| revision.document_id))
        .bind(delivery.revision.map(|revision| revision.expected_version_number))
        .bind(delivery.document_sha256).bind(delivery.request_sha256)
        .bind(delivery.channel.protocol.as_str()).bind(&delivery.channel.endpoint)
        .bind(&delivery.channel.participant_id)
        .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
    } else {
        None
    };
    let retry = previous.is_some();
    let (key, deadline, archive) = match previous {
        Some((key, deadline, archive)) => (key, Some(deadline), archive),
        None => (uuid::Uuid::new_v4(), None, false),
    };
    if archive && !delivery.archive_requested {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-archive"));
    }
    let id = sqlx::query_scalar(
        "INSERT INTO einvoicing_deliveries
             (channel_id, record_id, status, xml, document_sha256, archive_requested,
              schema_id, source_table_id, document_run_id, document_revision, idempotency_key, route,
              request_sha256, source_table_ids, retry_until, created_at,
              invoice_number_key, invoice_issue_date, corrects_xml_sha256)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                 COALESCE($16::TIMESTAMPTZ, clock_timestamp() + $15::BIGINT * INTERVAL '1 second'),
                 clock_timestamp(), $17, $18, $19)
         ON CONFLICT DO NOTHING RETURNING id",
    )
    .bind(delivery.channel.id)
    .bind(delivery.record_id)
    .bind(DeliveryStatus::Pending.as_str())
    .bind(delivery.xml)
    .bind(delivery.document_sha256)
    .bind(delivery.archive_requested || archive)
    .bind(delivery.schema_id)
    .bind(delivery.table_id)
    .bind(delivery.revision.map(|revision| revision.document_id))
    .bind(delivery.revision.map(|revision| revision.expected_version_number))
    .bind(key)
    .bind(serde_json::json!({
        "channel": delivery.channel.name,
        "format": delivery.channel.format,
        "mapping": delivery.channel.mapping,
        "endpoint": delivery.channel.endpoint,
        "protocol": delivery.channel.protocol,
        "participant_id": delivery.channel.participant_id,
        "document_revision": delivery.revision,
    }))
    .bind(delivery.request_sha256)
    .bind(delivery.source_table_ids)
    .bind(replay.map(|kind| kind.capabilities().idempotency_window.as_secs()))
    .bind(deadline)
    .bind(delivery.evidence.number_key.as_deref())
    .bind(delivery.evidence.issue_date.map(|date| date.to_sqlx()))
    .bind(delivery.evidence.original_sha256())
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let Some(id) = id else {
        tx.rollback().await.map_err(crate::error::database)?;
        return Ok(None);
    };
    tx.commit().await.map_err(crate::error::database)?;
    Ok(Some(Reservation { id, key, retry }))
}

/// What a pending send came to.
pub(crate) struct FinishDelivery<'a> {
    pub id: i64,
    pub status: DeliveryStatus,
    pub http_status: i32,
    pub response: &'a str,
    pub provider_document_id: &'a str,
}

pub(crate) async fn finish_delivery(
    connection: &mut PgConnection,
    delivery: FinishDelivery<'_>,
) -> Result<(), Status> {
    let updated = sqlx::query(
        "UPDATE einvoicing_deliveries
         SET status = $2, http_status = $3, response = $4, provider_document_id = $5
         WHERE id = $1 AND status = 'pending'",
    )
    .bind(delivery.id)
    .bind(delivery.status.as_str())
    .bind(delivery.http_status)
    .bind(delivery.response)
    .bind(delivery.provider_document_id)
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if updated.rows_affected() == 0 {
        return Err(crate::error::internal("the pending delivery is missing"));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StandaloneDispatch {
    Ready,
    Accepted,
    Unresolved,
}

/// An explicit resend applies only to confirmed acceptance. A standalone
/// iPoštár retry uses the XML itself as the request body. The reservation
/// checks the same route, digests and deadline again before claiming its key.
pub(super) async fn standalone_dispatch(
    connection: &mut PgConnection,
    schema_id: i64,
    channel: &Channel,
    record_id: i64,
    xml: &str,
) -> Result<StandaloneDispatch, Status> {
    let retry_digest = (channel.protocol == Protocol::Ipostar)
        .then(|| crate::digest::sha256_hex(xml.as_bytes()));
    let (accepted, unresolved) = sqlx::query_as::<_, (bool, bool)>(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(bool_or(status = 'accepted' OR ({CONTRADICTED})), FALSE),
                COALESCE(bool_or(status IN ('pending', 'unconfirmed') OR
                    (status = 'failed' AND (
                        document_run_id IS NULL AND document_revision IS NULL
                        AND document_sha256 = $5 AND request_sha256 = $5
                        AND route->>'protocol' = $6 AND route->>'endpoint' = $7
                        AND lower(route->>'participant_id') = lower($8)
                        AND retry_until > clock_timestamp() + INTERVAL '10 minutes'
                    ) IS NOT TRUE)), FALSE)
         FROM einvoicing_deliveries delivery
         WHERE schema_id = $1 AND channel_id = $2 AND source_table_id = $3 AND record_id = $4
           AND NOT retried",
    )))
    .bind(schema_id).bind(channel.id).bind(channel.table_id).bind(record_id)
    .bind(retry_digest).bind(channel.protocol.as_str()).bind(&channel.endpoint).bind(&channel.participant_id)
    .fetch_one(connection).await.map_err(crate::error::internal)?;
    Ok(if unresolved {
        StandaloneDispatch::Unresolved
    } else if accepted {
        StandaloneDispatch::Accepted
    } else {
        StandaloneDispatch::Ready
    })
}

/// Live records are only for standalone XML mappings. A document root
/// must always select the revision the user reviewed.
pub(super) async fn require_standalone(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
) -> Result<(), Status> {
    let managed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM active_templates WHERE schema_id = $1 AND root_table_definition_id = $2)",
    )
    .bind(schema_id).bind(table_id)
    .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if managed {
        return Err(invalid_channel("select the document revision instead of a live record"));
    }
    Ok(())
}

/// A channel can be repointed to different tables. Authorize the sources
/// that actually supplied each archived or listed invoice.
pub(super) async fn delivery_sources(
    pool: &sqlx::PgPool,
    role: &str,
    profile: &str,
    ids: &[i64],
) -> Result<BTreeMap<i64, Option<String>>, Status> {
    let rows = sqlx::query_as::<_, (i64, Vec<i64>, String)>(
        "SELECT delivery.id, delivery.source_table_ids, COALESCE(root.table_name, source.table_name)
         FROM einvoicing_deliveries delivery
         JOIN schemas profile ON profile.id = delivery.schema_id
         JOIN active_table_definitions source ON source.id = delivery.source_table_id AND source.schema_id = profile.id
         LEFT JOIN active_table_definitions root ON root.id = source.root_table_definition_id
         WHERE profile.name = $1 AND delivery.id = ANY($2)",
    )
    .bind(profile).bind(ids)
    .fetch_all(pool).await.map_err(crate::error::internal)?;
    let mut permissions = BTreeMap::new();
    let mut visible = BTreeMap::new();
    for (id, sources, root) in rows {
        let mut allowed = !sources.is_empty();
        for table in sources {
            if let std::collections::btree_map::Entry::Vacant(entry) = permissions.entry(table) {
                entry.insert(crate::auth::rbac::may_read_table_definition(pool, role, table).await?);
            }
            if !permissions[&table] {
                allowed = false;
                break;
            }
        }
        visible.insert(id, allowed.then_some(root));
    }
    Ok(visible)
}

#[derive(sqlx::FromRow)]
struct DeliveryRow {
    tracking: Option<Vec<u8>>,
    id: i64,
    record_id: i64,
    profile_name: String,
    document_run_id: Option<i64>,
    document_revision: Option<i32>,
    status: String,
    http_status: i32,
    response: String,
    document_sha256: String,
    provider_document_id: String,
    archive_id: Option<i64>,
    archive_requested: bool,
    idempotency_key: uuid::Uuid,
    retried: bool,
    can_reconcile: bool,
    contradicted: bool,
    protocol: String,
    endpoint: String,
    previous_status: Option<String>,
    resolution_evidence: Option<String>,
    resolved_by: Option<uuid::Uuid>,
    resolved_at: Option<jiff_sqlx::Timestamp>,
    created_at: jiff_sqlx::Timestamp,
}

pub(crate) async fn deliveries(
    connection: &mut PgConnection,
    channel: &Channel,
    record_id: Option<i64>,
) -> Result<Vec<api::Delivery>, Status> {
    let rows = sqlx::query_as::<_, DeliveryRow>(sqlx::AssertSqlSafe(format!(
        "SELECT delivery.id, record_id, status, http_status, response, document_sha256, provider_document_id,
                archive_id, archive_requested, delivery.created_at, profile.name AS profile_name, document_run_id,
                document_revision, idempotency_key, retried, previous_status, resolution_evidence, resolved_by, resolved_at,
                delivery.route->>'protocol' AS protocol, delivery.route->>'endpoint' AS endpoint,
                (SELECT summary FROM einvoicing_tracking WHERE delivery_id = delivery.id ORDER BY id DESC LIMIT 1) AS tracking,
                NOT retried AND (status IN ('failed', 'unconfirmed') OR (status = 'accepted' AND progress IS NOT DISTINCT FROM 'undelivered')
                    OR (status = 'pending' AND delivery.created_at < clock_timestamp() - INTERVAL '15 minutes')
                    OR ({CONTRADICTED} AND NOT EXISTS (
                        SELECT 1 FROM einvoicing_deliveries other
                        WHERE other.schema_id = delivery.schema_id AND other.source_table_id = delivery.source_table_id
                          AND other.record_id = delivery.record_id AND other.id <> delivery.id AND NOT other.retried
                          AND other.status IN ('pending', 'accepted', 'failed', 'unconfirmed')))) AS can_reconcile,
                {CONTRADICTED} AS contradicted
         FROM einvoicing_deliveries delivery
         JOIN schemas profile ON profile.id = delivery.schema_id
         WHERE channel_id = $1 AND ($2::BIGINT IS NULL OR record_id = $2)
         ORDER BY delivery.id DESC",
    )))
    .bind(channel.id)
    .bind(record_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(api::Delivery {
                id: row.id,
                channel: channel.name.clone(),
                record_id: row.record_id,
                document_revision: row.document_run_id.zip(row.document_revision)
                    .map(|(document_id, expected_version_number)| DocumentRevisionRequest {
                        profile_name: row.profile_name, document_id, expected_version_number,
                    }),
                status: DeliveryStatus::parse(&row.status)?.to_proto() as i32,
                http_status: row.http_status,
                response: row.response,
                document_sha256: row.document_sha256,
                created_at: row.created_at.to_jiff().to_string(),
                provider_document_id: row.provider_document_id,
                archive_id: row.archive_id,
                archive_requested: row.archive_requested,
                retried: row.retried,
                can_reconcile: row.can_reconcile,
                submission_key: row.idempotency_key.to_string(),
                protocol: Protocol::parse(&row.protocol)?.to_proto() as i32,
                tracking: row.tracking.as_deref().map(super::postman::decode).transpose()?,
                submission_origin: reqwest::Url::parse(&row.endpoint)
                    .map(|url| url.origin().ascii_serialization()).unwrap_or_default(),
                reconciliation: match (row.previous_status, row.resolution_evidence, row.resolved_by, row.resolved_at) {
                    (Some(status), Some(evidence), Some(actor), Some(at)) => Some(api::DeliveryReconciliation {
                        previous_status: DeliveryStatus::parse(&status)?.to_proto() as i32,
                        evidence,
                        decided_by: actor.to_string(),
                        decided_at: at.to_jiff().to_string(),
                        contradicted: row.contradicted,
                    }),
                    (None, None, None, None) => None,
                    _ => return Err(crate::error::data_loss("Incomplete delivery reconciliation")),
                },
            })
        })
        .collect()
}

pub(crate) struct NewReceived<'a> {
    pub schema_id: i64,
    pub channel_id: i64,
    pub actor: uuid::Uuid,
    pub receiver: &'a str,
    pub provider_document_id: &'a str,
    pub metadata: &'a serde_json::Value,
    pub xml: &'a str,
    pub archive: bool,
}

/// A reconfiguration while fetching must not attach old XML to a new route.
pub(super) async fn lock_receiver(
    connection: &mut PgConnection,
    schema_id: i64,
    expected: &Channel,
) -> Result<(), Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CHANNEL_SELECT} WHERE channel.schema_id = $1 AND channel.id = $2 AND NOT channel.disabled FOR SHARE OF channel"
    )))
    .bind(schema_id).bind(expected.id)
    .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
    .map(channel).transpose()?.filter(|current| current == expected)
    .ok_or_else(super::postman::changed)?;
    Ok(())
}

/// Keeps a received document unless it is kept already.
pub(crate) async fn keep_received(
    connection: &mut PgConnection,
    received: NewReceived<'_>,
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata, xml, xml_sha256,
                              archive_requested, receiver, received_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (channel_id, provider_document_id) DO NOTHING",
    )
    .bind(received.schema_id)
    .bind(received.channel_id)
    .bind(received.provider_document_id)
    .bind(received.metadata)
    .bind(received.xml)
    .bind(crate::digest::sha256_hex(received.xml.as_bytes()))
    .bind(received.archive)
    .bind(received.receiver)
    .bind(received.actor)
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// How far a listed document got here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    /// Never kept: it has to be fetched.
    New,
    /// Kept, but the review projection or the archiving is still to be done.
    Kept(i64),
    /// Done; only the acknowledgement may be missing.
    Settled,
}

pub(crate) async fn received_progress(
    connection: &mut PgConnection,
    channel_id: i64,
    provider_document_id: &str,
) -> Result<Progress, Status> {
    let row = sqlx::query!(
        r#"SELECT id, settled_at IS NOT NULL AS "settled!" FROM e_inbox WHERE channel_id = $1 AND provider_document_id = $2"#,
        channel_id,
        provider_document_id,
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(match row {
        None => Progress::New,
        Some(row) if row.settled => Progress::Settled,
        Some(row) => Progress::Kept(row.id),
    })
}

/// A kept document a receive took up to finish.
#[derive(sqlx::FromRow)]
pub(crate) struct Claimed {
    pub provider_document_id: String,
    pub metadata: serde_json::Value,
    pub xml: String,
    pub xml_sha256: String,
    pub receiver: String,
    pub archive: bool,
}

/// Locks a kept document that is not settled yet, for the transaction.
/// None: it is settled, or another receive is finishing it right now.
/// `archive` adds to what was asked when it was kept.
pub(crate) async fn claim_received(
    connection: &mut PgConnection,
    schema_id: i64,
    channel_id: i64,
    id: i64,
    archive: bool,
) -> Result<Option<Claimed>, Status> {
    let row = sqlx::query_as::<_, Claimed>(
        "SELECT provider_document_id, metadata, xml, xml_sha256, receiver, archive_requested AS archive FROM e_inbox
         WHERE id = $1 AND schema_id = $2 AND channel_id = $3 AND settled_at IS NULL FOR UPDATE SKIP LOCKED",
    )
    .bind(id).bind(schema_id).bind(channel_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(row.map(|mut row| {
        row.archive |= archive;
        row
    }))
}

/// What happened to a kept document.
pub(super) struct Settled<'a> {
    pub schema_id: i64,
    pub channel_id: i64,
    pub id: i64,
    pub xml_sha256: &'a str,
    pub review: Sealed,
    pub archive_id: Option<i64>,
}

/// The document is settled from now on.
pub(super) async fn settle_received(
    tx: &mut Transaction<'_, Postgres>,
    settled: Settled<'_>,
) -> Result<(), Status> {
    let Sealed { state, validation, evidence } = settled.review;
    let result = sqlx::query(
        "UPDATE e_inbox
         SET invoice_snapshot = $4, invoice_identity = $5, review_status = $6, review_error = $7,
             archive_id = $8, invoice_sha256 = $9, invoice_number = $11, has_vat_rounding = $12,
             has_calculation_warning = $13, settled_at = CURRENT_TIMESTAMP
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3 AND xml_sha256 = $10 AND settled_at IS NULL",
    )
    .bind(settled.schema_id).bind(settled.channel_id).bind(settled.id)
    .bind(evidence.invoice_snapshot).bind(evidence.invoice_identity).bind(state)
    .bind(evidence.review_error).bind(settled.archive_id)
    .bind(evidence.invoice_sha256).bind(settled.xml_sha256).bind(evidence.invoice_number)
    .bind(evidence.has_vat_rounding).bind(evidence.has_calculation_warning)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if result.rows_affected() != 1 {
        return Err(crate::error::internal("Inbox settlement lost its claim"));
    }
    append_history(
        tx, settled.schema_id, settled.channel_id, settled.id,
        api::ReceivedHistoryKind::Received, None, "", None, validation,
    ).await
}

/// Called once after the locked receipt changes, in the same transaction.
/// A re-check that reproduces the same bytes only needs the digest. A later
/// replacement saves those bytes before committing the new snapshot.
pub(super) async fn append_history(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    channel_id: i64,
    id: i64,
    kind: api::ReceivedHistoryKind,
    actor: Option<uuid::Uuid>,
    reason: &str,
    prior_snapshot: Option<&[u8]>,
    validation: api::ReceivedValidation,
) -> Result<(), Status> {
    use api::ReceivedHistoryKind as Kind;
    let result = sqlx::query(
        "INSERT INTO e_inbox_review_history
             (inbox_id, revision, kind, review_status, validation, actor, occurred_at, reason, review_error,
              vat_acknowledged, calculation_acknowledged, payment_change_acknowledged, replaces_payment_correction_id,
              journal_id, source_xml_sha256,
              prior_snapshot, prior_sha256, replacement_sha256)
         SELECT id, review_revision, $4, review_status, $5, CASE WHEN $10 THEN received_by ELSE $6 END,
                CASE WHEN $10 THEN received_at
                     WHEN $11 THEN decided_at
                     WHEN journal_id IS NOT NULL THEN journaled_at
                     ELSE statement_timestamp() END,
                $7, review_error,
                CASE WHEN journal_id IS NULL THEN vat_acknowledged ELSE journal_vat_acknowledged END,
                CASE WHEN journal_id IS NULL THEN calculation_acknowledged ELSE journal_calculation_acknowledged END,
                payment_change_acknowledged, replaces_payment_correction_id,
                journal_id, xml_sha256, CASE WHEN $8 <> invoice_sha256 THEN $9::bytea END, $8, invoice_sha256
         FROM e_inbox WHERE schema_id = $1 AND channel_id = $2 AND id = $3 AND settled_at IS NOT NULL",
    )
    .bind(schema_id).bind(channel_id).bind(id)
    .bind(kind as i32).bind(validation as i32).bind(actor).bind(reason)
    .bind(prior_snapshot.map(crate::digest::sha256_hex)).bind(prior_snapshot)
    .bind(kind == Kind::Received).bind(matches!(kind, Kind::Approved | Kind::Rejected | Kind::CorrectionAccepted))
    .execute(&mut **tx).await.map_err(crate::error::database)?;
    if result.rows_affected() != 1 {
        return Err(crate::error::internal("Inbox review history lost its receipt"));
    }
    Ok(())
}

pub(super) async fn received_history_page(
    connection: &mut PgConnection,
    schema_id: i64,
    channel_id: i64,
    id: i64,
    before: Option<i64>,
    limit: i64,
) -> Result<Vec<api::ReceivedHistoryEvent>, Status> {
    // Keep diagnostics bounded on the timeline. Full evidence stays in storage.
    let rows = sqlx::query(
        "SELECT h.revision, h.kind, h.review_status, h.validation, h.actor, h.occurred_at, h.reason,
                h.replacement_sha256, h.vat_acknowledged, h.calculation_acknowledged, h.journal_id,
                h.payment_change_acknowledged, h.replaces_payment_correction_id,
                LEFT(h.review_error, 4096) AS review_error
         FROM e_inbox i JOIN e_inbox_review_history h ON h.inbox_id = i.id
         WHERE i.schema_id = $1 AND i.channel_id = $2 AND i.id = $3
           AND ($4::BIGINT IS NULL OR h.revision < $4)
         ORDER BY h.revision DESC LIMIT $5",
    )
    .bind(schema_id).bind(channel_id).bind(id).bind(before).bind(limit)
    .fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    if rows.is_empty() {
        sqlx::query("SELECT id FROM e_inbox WHERE schema_id = $1 AND channel_id = $2 AND id = $3")
            .bind(schema_id).bind(channel_id).bind(id)
            .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5e2a9c7d1b84"))?;
    }
    rows.iter().map(history_event).collect()
}

fn history_event(row: &sqlx::postgres::PgRow) -> Result<api::ReceivedHistoryEvent, Status> {
    let kind = api::ReceivedHistoryKind::try_from(row.get::<i32, _>("kind"))
        .map_err(crate::error::data_loss)?;
    let validation = api::ReceivedValidation::try_from(row.get::<i32, _>("validation"))
        .map_err(crate::error::data_loss)?;
    if kind == api::ReceivedHistoryKind::Unspecified || validation == api::ReceivedValidation::Unspecified {
        return Err(crate::error::data_loss("Incomplete inbox review history"));
    }
    let status: State = row.try_get("review_status").map_err(crate::error::data_loss)?;
    let occurred_at: jiff_sqlx::Timestamp = row.get("occurred_at");
    Ok(api::ReceivedHistoryEvent {
        revision: row.get("revision"),
        kind: kind.into(),
        status: status.proto().into(),
        validation: validation.into(),
        actor: row.get::<uuid::Uuid, _>("actor").to_string(),
        occurred_at: occurred_at.to_jiff().to_string(),
        reason: row.get("reason"),
        review_error: row.get("review_error"),
        snapshot_sha256: row.get("replacement_sha256"),
        vat_acknowledged: row.get("vat_acknowledged"),
        calculation_acknowledged: row.get("calculation_acknowledged"),
        payment_change_acknowledged: row.get("payment_change_acknowledged"),
        replaces_payment_correction_id: row.get("replaces_payment_correction_id"),
        journal_id: row.get("journal_id"),
    })
}

const RECEIVED_COLUMNS: &str =
    "id, provider_document_id, provider_approval, provider_updated_at, metadata, invoice_number, xml_sha256, octet_length(xml)::BIGINT AS xml_bytes,
     archive_id, received_at, settled_at IS NOT NULL AS settled,
     review_revision, review_status, review_error, decided_by, decided_at, rejection_reason, journal_id, journaled_by, journaled_at,
     has_vat_rounding, vat_acknowledged, journal_vat_acknowledged,
     has_calculation_warning, calculation_acknowledged, journal_calculation_acknowledged, rechecked_by, rechecked_at";

const RECEIVED_FROM: &str =
    "FROM e_inbox
     LEFT JOIN LATERAL (
         SELECT actor AS rechecked_by, occurred_at AS rechecked_at
         FROM e_inbox_review_history
         WHERE inbox_id = e_inbox.id AND replacement_sha256 = invoice_sha256 AND prior_sha256 IS NOT NULL
         ORDER BY revision DESC LIMIT 1
     ) rechecked ON TRUE";

fn received_document(channel: &Channel, row: &sqlx::postgres::PgRow) -> Result<api::ReceivedDocument, Status> {
    let metadata: serde_json::Value = row.get("metadata");
    let field = |name: &str| metadata[name].as_str().unwrap_or_default().to_string();
    let received_at: jiff_sqlx::Timestamp = row.get("received_at");
    let actor = |name: &str| row.get::<Option<uuid::Uuid>, _>(name)
        .map(|value| value.to_string()).unwrap_or_default();
    let timestamp = |name: &str| row.get::<Option<jiff_sqlx::Timestamp>, _>(name)
        .map(|value| value.to_jiff().to_string()).unwrap_or_default();
    let state: State = row.try_get("review_status").map_err(crate::error::internal)?;
    let settled: bool = row.get("settled");
    let acknowledged = row.get::<bool, _>("vat_acknowledged");
    let calculation_acknowledged = row.get::<bool, _>("calculation_acknowledged");
    Ok(api::ReceivedDocument {
        id: row.get("id"),
        channel: channel.name.clone(),
        provider_document_id: row.get("provider_document_id"),
        provider_approval: row.get::<Option<i32>, _>("provider_approval")
            .map(api::ProviderApproval::try_from).transpose().map_err(crate::error::internal)?
            .unwrap_or(api::ProviderApproval::Unspecified).into(),
        provider_updated_at: timestamp("provider_updated_at"),
        document_id: row.get::<Option<String>, _>("invoice_number").unwrap_or_else(|| field("documentId")),
        document_type_id: field("documentTypeId"),
        process_id: field("processId"),
        sender_participant_id: field("senderParticipantId"),
        receiver_participant_id: field("receiverParticipantId"),
        xml_sha256: row.get("xml_sha256"),
        xml_bytes: row.get("xml_bytes"),
        archive_id: row.get("archive_id"),
        received_at: received_at.to_jiff().to_string(),
        settled,
        review_revision: if settled { row.get("review_revision") } else { 0 },
        accounting: api::ReceivedAccounting::Unspecified.into(),
        status: state.proto().into(),
        review_error: row.get("review_error"),
        snapshot_sha256: String::new(),
        validation: api::ReceivedValidation::Unspecified.into(),
        official_validation: None,
        correction: None,
        correction_original_id: None,
        payment_change_acknowledged: false,
        active_payment_correction_id: None,
        replaces_payment_correction_id: None,
        has_accepted_correction: false,
        active_payment_correction: None,
        has_vat_rounding: row.get("has_vat_rounding"),
        vat_differences: Vec::new(),
        vat_acknowledged_by: if acknowledged { actor("decided_by") } else { String::new() },
        vat_acknowledged_at: if acknowledged { timestamp("decided_at") } else { String::new() },
        has_calculation_warning: row.get("has_calculation_warning"),
        discrepancies: Vec::new(),
        calculation_acknowledged_by: if calculation_acknowledged { actor("decided_by") } else { String::new() },
        calculation_acknowledged_at: if calculation_acknowledged { timestamp("decided_at") } else { String::new() },
        rechecked_by: actor("rechecked_by"),
        rechecked_at: timestamp("rechecked_at"),
        decided_by: actor("decided_by"),
        decided_at: timestamp("decided_at"),
        rejection_reason: row.get("rejection_reason"),
        journal_id: row.get("journal_id"),
        journaled_by: actor("journaled_by"),
        journaled_at: timestamp("journaled_at"),
    })
}

/// Return the same summary on settlement as on a list read. Only a verified
/// detail read can supply the snapshot and comparison for a decision.
pub(super) async fn received_summary(
    connection: &mut PgConnection,
    channel: &Channel,
    id: i64,
) -> Result<api::ReceivedDocument, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RECEIVED_COLUMNS} {RECEIVED_FROM} WHERE channel_id = $1 AND id = $2"
    )))
    .bind(channel.id)
    .bind(id)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    received_document(channel, &row)
}

/// Up to `limit` received documents older than `before_id` (any when None),
/// newest first.
pub(crate) async fn received_page(
    connection: &mut PgConnection,
    channel: &Channel,
    before_id: Option<i64>,
    limit: i64,
) -> Result<Vec<api::ReceivedDocument>, Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RECEIVED_COLUMNS} {RECEIVED_FROM}
         WHERE channel_id = $1 AND ($2::BIGINT IS NULL OR id < $2)
         ORDER BY id DESC LIMIT $3"
    )))
    .bind(channel.id)
    .bind(before_id)
    .bind(limit)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    rows.iter().map(|row| received_document(channel, row)).collect()
}

/// One received document and its XML.
pub(crate) async fn received_with_xml(
    connection: &mut PgConnection,
    channel: &Channel,
    id: i64,
) -> Result<Option<api::GetReceivedDocumentResponse>, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RECEIVED_COLUMNS}, xml, invoice_snapshot, invoice_identity, invoice_sha256,
                decided_snapshot_sha256, journal_request_sha256, schema_id, correction_original_id,
                payment_change_acknowledged, replaces_payment_correction_id
         {RECEIVED_FROM}
         WHERE channel_id = $1 AND id = $2"
    )))
    .bind(channel.id)
    .bind(id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let Some(row) = row else { return Ok(None) };
    let mut document = received_document(channel, &row)?;
    let xml: String = row.get("xml");
    super::incoming::verify_xml(&xml, &document.xml_sha256)?;
    let mut invoice = None;
    if document.settled {
        use super::incoming_snapshot::{Stored, Unreadable};
        use api::ReceivedValidation;
        use sqlx::FromRow;

        let evidence = Stored::from_row(&row).map_err(crate::error::internal)?;
        let state = row.try_get("review_status").map_err(crate::error::internal)?;
        let mut verified = super::incoming::verify_review(&row, &evidence, &document.xml_sha256, state);
        if let Ok(review) = &verified
            && (review.original().is_some() || matches!(state, State::Approved | State::Journaled | State::ClosedWithoutPosting))
            && let Err(error) = super::incoming::apply_context(
                connection, row.get("schema_id"), &mut document, review.original(),
            ).await
        {
            // A damaged payment correction must not hide the original XML or
            // make the original payment instructions appear current.
            verified = Err(match error.code() {
                tonic::Code::DataLoss => Unreadable::Damaged,
                tonic::Code::FailedPrecondition => Unreadable::UnsupportedFormat,
                _ => return Err(error),
            });
        }
        match verified {
            Ok(review) => {
                if state == State::Approved && let Some(invoice) = &review.invoice {
                    document.accounting = super::incoming::accounting(invoice, review.validation).into();
                }
                document.snapshot_sha256 = evidence.invoice_sha256.unwrap_or_default();
                document.validation = review.validation.into();
                if let Some(link) = review.original() {
                    document.correction = Some(link.comparison.to_proto());
                    document.correction_original_id = Some(link.id);
                    document.payment_change_acknowledged = row.get("payment_change_acknowledged");
                    document.replaces_payment_correction_id = row.get("replaces_payment_correction_id");
                }
                document.vat_differences = review.vat_differences;
                document.discrepancies = review.discrepancies;
                invoice = review.invoice;
            }
            Err(error) => {
                // Keep the original and the recorded decision visible. No action
                // can proceed without a verified review, including a retry.
                document.validation = match error {
                    Unreadable::UnsupportedFormat => ReceivedValidation::UnsupportedFormat,
                    Unreadable::Damaged => ReceivedValidation::Damaged,
                }.into();
                document.review_error = crate::i18n::text(error.message_key());
                document.vat_acknowledged_by.clear();
                document.vat_acknowledged_at.clear();
                document.calculation_acknowledged_by.clear();
                document.calculation_acknowledged_at.clear();
            }
        }
    }
    let evidence_json = if channel.protocol == Protocol::Ipostar {
        row.get::<serde_json::Value, _>("metadata").get("evidence")
            .filter(|evidence| evidence.is_object()).map(ToString::to_string).unwrap_or_default()
    } else {
        String::new()
    };
    Ok(Some(api::GetReceivedDocumentResponse { document: Some(document), xml, invoice, evidence_json }))
}
