//! Formats, channels, deliveries and received documents in the database.

use std::collections::BTreeMap;

use common::proto::kompress::einvoicing as api;
use common::proto::kompress::tables_data::RecordDelivery;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::shared::table_source::{self, TableSource};
use crate::db::DatabaseContext;
use crate::tables_data::operations::{row_batch::TransactionScope, row_lifecycle};
use crate::tables_data::row_locks::{self, FreezeState, RowLockLevel, RowLockSpec};
use super::format::{Format, Severity};
use super::protocol::Protocol;
use super::submission::Submission;
use super::{channel_not_found, format_not_found};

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

/// A channel as stored. Header and credential values are secrets.
#[derive(Clone, PartialEq)]
pub(crate) struct Channel {
    pub id: i64,
    pub name: String,
    pub format: String,
    pub mapping: String,
    pub layouts: Vec<api::ChannelLayout>,
    pub table_id: i64,
    pub endpoint: String,
    pub headers: BTreeMap<String, String>,
    pub protocol: Protocol,
    pub credentials: BTreeMap<String, String>,
    pub participant_id: String,
    pub disabled: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Layout {
    pub mapping: String,
    pub format: String,
}

impl Channel {
    pub(super) fn primary_layout(&self) -> Layout {
        Layout { mapping: self.mapping.clone(), format: self.format.clone() }
    }

    /// Keep header placeholders, but only report credentials that have values.
    pub(crate) fn to_proto(&self, profile: &str) -> api::Channel {
        api::Channel {
            profile_name: profile.to_string(),
            name: self.name.clone(),
            format: self.format.clone(),
            mapping: self.mapping.clone(),
            layouts: self.layouts.clone(),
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
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-url"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-url"));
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
        _ => Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-id")),
    }
}

/// Resolve placeholders with the same rules for a proposed connection and a final save.
pub(super) fn proposed_channel(channel: &api::Channel, stored: Option<&Channel>) -> Result<Channel, Status> {
    let name = channel.name.trim();
    if name.is_empty() {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-name-required"));
    }
    let protocol = Protocol::from_proto(channel.protocol)?;
    let endpoint = super::postman::endpoint(protocol, channel)?;
    validate_endpoint(endpoint)?;
    let participant_id = channel.participant_id.trim();
    validate_participant(participant_id)?;
    let retained = stored
        .filter(|old| old.protocol == protocol && old.endpoint == endpoint);
    let mut headers = BTreeMap::new();
    for (header, value) in &channel.headers {
        let header = header.trim().to_ascii_lowercase();
        reqwest::header::HeaderName::from_bytes(header.as_bytes())
            .map_err(|_| crate::i18n::status_args(tonic::Code::InvalidArgument, "server-postman-header-name", &[("name", header.to_string())]))?;
        let value = if value.is_empty() {
            retained.and_then(|old| old.headers.get(&header)).cloned().unwrap_or_default()
        } else {
            reqwest::header::HeaderValue::from_str(value).map_err(|_| {
                crate::i18n::status_args(tonic::Code::InvalidArgument, "server-postman-header-value", &[("name", header.to_string())])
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
        return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-postman-credential", &[("name", unknown.clone())]));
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
                retained.and_then(|old| old.credentials.get(*name)).cloned().unwrap_or_default()
            } else {
                given.to_string()
            };
            (name.to_string(), value)
        })
        .collect::<BTreeMap<_, _>>();
    if protocol == Protocol::Ipostar && !credentials["api_key"].is_empty() {
        digital_postman::Provider::ipostar(&credentials["api_key"]).map_err(|_| super::postman::invalid_key())?;
    }
    Ok(Channel {
        id: stored.map_or(0, |old| old.id),
        table_id: stored.map_or(0, |old| old.table_id),
        name: name.into(),
        protocol,
        endpoint: endpoint.into(),
        headers,
        credentials,
        participant_id: participant_id.into(),
        disabled: channel.disabled,
        format: channel.format.clone(),
        mapping: channel.mapping.clone(),
        layouts: channel.layouts.clone(),
    })
}

#[derive(Clone, Copy)]
pub(super) struct VerifiedChannel<'a> {
    pub previous: Option<&'a Channel>,
    pub environment: api::ProviderEnvironment,
}

/// Creates or replaces a channel. A header or credential sent with an empty
/// value keeps its stored value, so clients never need to read secrets back.
/// A channel always has every credential its protocol needs, set or not.
pub(crate) async fn save_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    channel: &api::Channel,
) -> Result<(), Status> {
    save_channel_if_current(connection, schema_id, channel, None).await
}

pub(super) async fn save_channel_if_current(
    connection: &mut PgConnection,
    schema_id: i64,
    channel: &api::Channel,
    verified: Option<VerifiedChannel<'_>>,
) -> Result<(), Status> {
    let name = channel.name.trim();
    let (format_id, _) = load_format(&mut *connection, &channel.format).await?;
    let mapping_id = find_mapping_id(&mut *connection, schema_id, &channel.mapping).await?;
    lock_accounts(connection).await?;
    let stored = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CHANNEL_SELECT} WHERE channel.schema_id = $1 AND lower(channel.name) = lower($2) FOR UPDATE OF channel"
    )))
    .bind(schema_id).bind(name)
    .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
    .map(self::channel).transpose()?;
    if !channel.disabled && active_ids(connection).await?.iter()
        .any(|id| stored.as_ref().is_none_or(|old| old.id != *id))
    {
        return Err(super::postman::changed());
    }
    if let Some(verified) = verified {
        if stored.as_ref() != verified.previous {
            return Err(super::postman::changed());
        }
        if let Some(old) = &stored && old.protocol == Protocol::Ipostar {
            super::postman::check_environment(connection, schema_id, old.id, verified.environment).await?;
        }
    }
    let Channel { protocol, endpoint, headers, credentials, participant_id, .. } =
        proposed_channel(channel, stored.as_ref())?;
    // A replacement key for the same company can see older documents.
    // Revisit those ids without losing the account pin or outgoing progress.
    let key_changed = protocol == Protocol::Ipostar
        && stored.as_ref().is_some_and(|old| old.credentials != credentials);
    let changed = stored.as_ref().is_some_and(|old| {
        old.protocol != protocol || old.endpoint != endpoint
            || !old.participant_id.eq_ignore_ascii_case(&participant_id)
    });
    if changed && let Some(old) = &stored {
        if has_receipts(connection, old.id).await? {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-route"));
        }
        if sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM einvoicing_deliveries
                            WHERE schema_id = $1 AND channel_id = $2 AND NOT retried
                              AND ($3 OR status IN ('pending', 'failed', 'unconfirmed')))
                 OR EXISTS (SELECT 1 FROM einvoicing_channels WHERE schema_id = $1 AND id = $2 AND sandbox IS NOT NULL)",
        )
        .bind(schema_id).bind(old.id).bind(old.protocol == Protocol::Ipostar)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)? {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-route"));
        }
    }
    let participant_id = stored.as_ref()
        .filter(|old| old.participant_id.eq_ignore_ascii_case(&participant_id))
        .map(|old| old.participant_id.clone()).unwrap_or(participant_id);
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO einvoicing_channels
             (schema_id, name, format_id, mapping_id, endpoint, headers, protocol, credentials, participant_id, disabled)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         ON CONFLICT (schema_id, (lower(name))) DO UPDATE SET
             name = EXCLUDED.name, format_id = EXCLUDED.format_id, mapping_id = EXCLUDED.mapping_id,
             endpoint = EXCLUDED.endpoint, headers = EXCLUDED.headers, protocol = EXCLUDED.protocol,
             credentials = EXCLUDED.credentials, participant_id = EXCLUDED.participant_id,
             disabled = EXCLUDED.disabled,
             sandbox = CASE WHEN NOT $11 THEN einvoicing_channels.sandbox END,
             inbox_cursor = CASE WHEN NOT $12 THEN einvoicing_channels.inbox_cursor END,
             outgoing_cursor = CASE WHEN NOT $11 THEN einvoicing_channels.outgoing_cursor END,
             receiving_problem = NULL, following_problem = NULL,
             updated_at = CURRENT_TIMESTAMP RETURNING id",
    )
    .bind(schema_id).bind(name).bind(format_id).bind(mapping_id).bind(endpoint)
    .bind(serde_json::to_value(&headers).map_err(crate::error::internal)?)
    .bind(protocol.as_str())
    .bind(serde_json::to_value(&credentials).map_err(crate::error::internal)?)
    .bind(participant_id).bind(channel.disabled).bind(changed).bind(changed || key_changed)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if key_changed {
        super::received_files::ask_again(connection, id).await?;
        super::checklist::telling::ask_again(connection, id).await?;
    }
    if let Some(verified) = verified && protocol == Protocol::Ipostar {
        super::postman::pin_environment(connection, schema_id, id, verified.environment).await?;
    }
    sqlx::query("DELETE FROM einvoicing_channel_layouts WHERE channel_id = $1")
        .bind(id).execute(&mut *connection).await.map_err(crate::error::database)?;
    if !channel.layouts.is_empty() {
        let (_, base) = crate::modules::xml::service::mapping_on(connection, schema_id, &channel.mapping).await?;
        let source = type_column(&base)?;
        let mut codes = std::collections::BTreeSet::new();
        for (ordinal, layout) in channel.layouts.iter().enumerate() {
            if layout.type_codes.is_empty() || layout.type_codes.iter().any(|code| {
                code.is_empty() || code.trim() != code || !codes.insert(code)
            }) {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-layout-types"));
            }
            let (_, template) = crate::modules::xml::service::mapping_on(connection, schema_id, &layout.mapping).await?;
            if base.scopes[0].table_id != template.scopes[0].table_id || type_column(&template)? != source {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-layout-source"));
            }
            let mapping = find_mapping_id(connection, schema_id, &layout.mapping).await?;
            let (format, _) = load_format(connection, &layout.format).await?;
            sqlx::query("INSERT INTO einvoicing_channel_layouts (channel_id, ordinal, type_codes, format_id, mapping_id)
                         VALUES ($1, $2, $3, $4, $5)")
                .bind(id).bind(ordinal as i32).bind(&layout.type_codes).bind(format).bind(mapping)
                .execute(&mut *connection).await.map_err(crate::error::database)?;
        }
    }
    Ok(())
}

pub(super) fn type_column(template: &crate::modules::xml::service::Template) -> Result<&str, Status> {
    header_column(template, "InvoiceTypeCode").or_else(|| header_column(template, "CreditNoteTypeCode"))
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-layout-header"))
}

/// The record's own column a field directly below the document's root is written from.
pub(super) fn header_column<'t>(template: &'t crate::modules::xml::service::Template, local: &str) -> Option<&'t str> {
    use crate::modules::xml::service::Value;
    let field = template.root.children.iter().find(|field| field.matches(Some(super::received::CBC), local))?;
    match field.text.export.as_ref() {
        Some(Value::Column { physical, .. }) => Some(physical),
        _ => None,
    }
}

const CHANNEL_SELECT: &str = "SELECT channel.id, channel.name, channel.sandbox, channel.activated, channel.continued_by, channel.updated_at,
            format.name AS format, mapping.name AS mapping, mapping.table_id,
            channel.endpoint, channel.headers, channel.protocol, channel.credentials, channel.participant_id, channel.disabled,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('type_codes', l.type_codes, 'format', f.name, 'mapping', m.name) ORDER BY l.ordinal)
                      FROM einvoicing_channel_layouts l
                      JOIN einvoicing_formats f ON f.id = l.format_id
                      JOIN xml_mappings m ON m.id = l.mapping_id
                      WHERE l.channel_id = channel.id), '[]'::jsonb) AS layouts
     FROM einvoicing_channels channel
     JOIN einvoicing_formats format ON format.id = channel.format_id
     JOIN xml_mappings mapping ON mapping.id = channel.mapping_id";

fn channel(row: sqlx::postgres::PgRow) -> Result<Channel, Status> {
    Ok(Channel {
        id: row.get("id"),
        name: row.get("name"),
        format: row.get("format"),
        mapping: row.get("mapping"),
        layouts: serde_json::from_value(row.get("layouts")).map_err(crate::error::internal)?,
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

/// The name under which an activated sandbox account is connected for real
/// sending. Only that connection can still ask iPoštár anything.
pub(super) async fn real_connection(connection: &mut PgConnection, sandbox: i64) -> Result<Option<String>, Status> {
    sqlx::query_scalar(
        "SELECT live.name FROM einvoicing_channels tried JOIN einvoicing_channels live ON live.id = tried.continued_by
         WHERE tried.id = $1",
    ).bind(sandbox).fetch_optional(connection).await.map_err(crate::error::database)
}

/// A new connection for real sending goes on where the activated sandbox ones
/// of the same account ended. `target` is the one the person chose, if any.
pub(super) async fn continue_sandboxes(connection: &mut PgConnection, saved: i64, target: i64) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar(
        "UPDATE einvoicing_channels tried SET activated = TRUE, continued_by = live.id
         FROM einvoicing_channels live
         WHERE live.id = $1 AND live.sandbox = FALSE AND tried.schema_id = live.schema_id AND tried.sandbox
           AND (tried.activated OR tried.id = $2) AND tried.continued_by IS NULL
           AND tried.protocol = live.protocol AND tried.endpoint = live.endpoint
           AND lower(tried.participant_id) = lower(live.participant_id)
         RETURNING tried.id",
    ).bind(saved).bind(target).fetch_all(connection).await.map_err(crate::error::database)
}

/// The connected account, or else the setup that an account will use. Both name
/// the tables and the layouts of the invoices.
pub(super) async fn setup(connection: &mut PgConnection, schema_id: i64) -> Result<Channel, Status> {
    let mut channels = list_channels(connection, schema_id).await?;
    let position = channels.iter().position(|channel| !channel.disabled && !channel.endpoint.is_empty())
        .or_else(|| channels.iter().position(|channel| channel.endpoint.is_empty()));
    if channels.is_empty() {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-printed-setup"));
    }
    Ok(channels.swap_remove(position.unwrap_or_default()))
}

async fn channel_rows(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<sqlx::postgres::PgRow>, Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT account.*,
                CASE WHEN account.disabled AND account.endpoint = '' THEN
                    EXISTS (SELECT 1 FROM einvoicing_deliveries WHERE channel_id = account.id)
                    OR EXISTS (SELECT 1 FROM e_inbox WHERE channel_id = account.id)
                ELSE account.disabled END AS previous
         FROM ({CHANNEL_SELECT} WHERE channel.schema_id = $1) account
         ORDER BY lower(account.name)"
    )))
    .bind(schema_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) async fn list_channels(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<Channel>, Status> {
    channel_rows(connection, schema_id).await?.into_iter().map(channel).collect()
}

pub(super) async fn accounts(
    connection: &mut PgConnection,
    schema: i64,
    history: bool,
) -> Result<Vec<(Channel, api::ChannelAccount)>, Status> {
    let rows = channel_rows(connection, schema).await?;
    let mut summaries = BTreeMap::new();
    if history {
        let ids = rows.iter().filter(|row| row.get::<bool, _>("previous"))
            .map(|row| row.get::<i64, _>("id")).collect::<Vec<_>>();
        // There is no activation date. Report the first documented use, and
        // count only when a person opens the previous accounts.
        let totals = sqlx::query(
            "SELECT channel_id, MIN(first_use) AS first_document, SUM(sent)::bigint AS sent, SUM(received)::bigint AS received
             FROM (
                 SELECT channel_id, MIN(created_at) AS first_use,
                        COUNT(*) FILTER (WHERE NOT retried AND status IN ('accepted', 'tested', 'submitted')) AS sent,
                        0 AS received
                 FROM einvoicing_deliveries WHERE channel_id = ANY($1) GROUP BY channel_id
                 UNION ALL
                 SELECT channel_id, MIN(received_at), 0, COUNT(*)
                 FROM e_inbox WHERE channel_id = ANY($1) GROUP BY channel_id
             ) history GROUP BY channel_id",
        ).bind(&ids).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        for row in totals {
            summaries.insert(row.get::<i64, _>("channel_id"), row);
        }
    }
    rows.into_iter().map(|row| {
        let id = row.get::<i64, _>("id");
        let previous = row.get::<bool, _>("previous");
        let summary = summaries.get(&id);
        let account = api::ChannelAccount {
            id,
            environment: super::postman::environment(row.get("sandbox")).into(),
            may_lookup_participant: false,
            may_read_account: false,
            first_document: summary.map(|row| row.get::<jiff_sqlx::Timestamp, _>("first_document").to_jiff().to_string()).unwrap_or_default(),
            until: if previous { row.get::<jiff_sqlx::Timestamp, _>("updated_at").to_jiff().to_string() } else { String::new() },
            sent: (history && previous).then(|| summary.map(|row| row.get("sent")).unwrap_or(0)),
            received: (history && previous).then(|| summary.map(|row| row.get("received")).unwrap_or(0)),
            activated: row.get::<bool, _>("activated") && row.get::<Option<i64>, _>("continued_by").is_none(),
        };
        Ok((channel(row)?, account))
    }).collect()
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
    lock_accounts(connection).await?;
    // Serialize deletion with the channel FK taken by a pending send.
    // Cascading deletion must not erase the evidence of a send.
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
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-has-documents"));
    }
    if has_receipts(connection, id).await? {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-has-documents"));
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
    Submitted,
    Tested,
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
            Self::Submitted => "submitted",
            Self::Tested => "tested",
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
            Self::Unconfirmed => "unconfirmed",
        }
    }

    pub(super) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "pending" => Ok(Self::Pending),
            "submitted" => Ok(Self::Submitted),
            "tested" => Ok(Self::Tested),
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
            Self::Submitted => api::DeliveryStatus::Submitted,
            Self::Tested => api::DeliveryStatus::Tested,
            Self::Accepted => api::DeliveryStatus::Accepted,
            Self::Rejected => api::DeliveryStatus::Rejected,
            Self::Failed => api::DeliveryStatus::Failed,
            Self::Unconfirmed => api::DeliveryStatus::Unconfirmed,
        }
    }
}

/// A legacy database with more than one live account must choose explicitly.
pub(super) async fn require_current(connection: &mut PgConnection, channel: &Channel) -> Result<(), Status> {
    super::postman::require_active(channel)?;
    let ids = active_ids(connection).await?;
    if ids.len() > 1 {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-choose"));
    }
    if ids != [channel.id] {
        return Err(super::postman::changed());
    }
    Ok(())
}

pub(super) async fn active_ids(connection: &mut PgConnection) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar("SELECT id FROM einvoicing_channels WHERE NOT disabled AND endpoint <> '' ORDER BY id")
        .fetch_all(connection).await.map_err(crate::error::internal)
}

// One company database, including the first connection when there is no row to lock.
pub(super) async fn lock_accounts(connection: &mut PgConnection) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('einvoicing_channels', 0))")
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn lock_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<(), Status> {
    sqlx::query(
        "SELECT channel.id FROM einvoicing_channels channel
         JOIN einvoicing_formats format ON format.id = channel.format_id
         JOIN xml_mappings mapping ON mapping.id = channel.mapping_id
         WHERE channel.schema_id = $1 AND lower(channel.name) = lower($2)
         FOR SHARE OF channel, format, mapping",
    )
    .bind(schema_id).bind(name.trim())
    .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
    .ok_or_else(|| channel_not_found(name))?;
    sqlx::query(
        "SELECT l.ordinal FROM einvoicing_channel_layouts l
         JOIN einvoicing_channels c ON c.id = l.channel_id
         JOIN einvoicing_formats f ON f.id = l.format_id
         JOIN xml_mappings m ON m.id = l.mapping_id
         WHERE c.schema_id = $1 AND lower(c.name) = lower($2)
         ORDER BY l.ordinal FOR SHARE OF l, f, m",
    )
    .bind(schema_id).bind(name.trim())
    .fetch_all(connection).await.map_err(crate::error::database)?;
    Ok(())
}

/// A send about to happen, with the exact document that goes out.
pub(crate) struct BeginDelivery<'a> {
    pub follows: bool,
    pub sandbox: bool,
    pub channel: &'a Channel,
    pub layout: Layout,
    pub schema_id: i64,
    pub table_id: i64,
    pub source_table_ids: &'a [i64],
    pub record_id: i64,
    pub number: &'a str,
    pub xml: &'a str,
    pub document_sha256: &'a str,
    pub request_sha256: &'a str,
}

pub(crate) struct Reservation {
    pub id: i64,
    pub key: uuid::Uuid,
    pub retry: bool,
    /// Held for as long as this server works on the submission.
    pub sending: super::sending::Guard,
}

pub(super) async fn lock_source(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    record_id: i64,
    follows: bool,
) -> Result<(TableSource, FreezeState), Status> {
    let source = table_source::load(&mut **tx, table_id).await?;
    let Some((false, _)) = row_locks::lock_physical_row(tx, &source, record_id).await? else {
        return Err(crate::i18n::status(tonic::Code::NotFound, "server-row-lock-row-missing"));
    };
    let state = row_lifecycle::invoice_state(tx, &source, record_id).await?;
    if !follows && state == FreezeState::Open {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-invoice-check-first"));
    }
    Ok((source, state))
}

pub(crate) enum DeliveryHold {
    Waiting,
    Accepted,
    Rejected,
}

pub(crate) async fn delivery_hold(
    connection: &mut PgConnection,
    lock: &row_locks::RowLockRecord,
) -> Result<DeliveryHold, Status> {
    let key: uuid::Uuid = lock.owner_ref.parse().map_err(crate::error::internal)?;
    let status: String = sqlx::query_scalar(
        "SELECT status FROM einvoicing_deliveries
         WHERE schema_id = $1 AND idempotency_key = $2 AND NOT retried",
    )
    .bind(lock.schema_id).bind(key)
    .fetch_one(connection).await.map_err(crate::error::database)?;
    Ok(match DeliveryStatus::parse(&status)? {
        DeliveryStatus::Accepted => DeliveryHold::Accepted,
        DeliveryStatus::Rejected | DeliveryStatus::Tested => DeliveryHold::Rejected,
        _ => DeliveryHold::Waiting,
    })
}

#[derive(Default)]
pub(crate) struct RecordAttempt {
    pub state: RecordDelivery,
    pub document_sha256: String,
    id: i64,
    reason: String,
}

impl RecordAttempt {
    pub(crate) async fn reason_for(self, db: &DatabaseContext, role: &str, profile: &str) -> Result<String, Status> {
        if self.reason.is_empty() || delivery_sources(db, role, profile, &[self.id]).await?
            .remove(&self.id).flatten().is_none()
        {
            return Ok(String::new());
        }
        Ok(self.reason)
    }
}

#[derive(sqlx::FromRow)]
struct Attempt {
    document_sha256: String,
    status: String,
    repeatable: bool,
    protocol: String,
    http_status: i32,
    provider_document_id: String,
    response: String,
    summary: Option<Vec<u8>>,
    submission: Option<sqlx::types::Json<Submission>>,
}

impl Attempt {
    /// What the person can do about a stored state. The database keeps only
    /// the state itself, because the time of the key runs out on its own.
    fn next_step(&self, state: RecordDelivery) -> RecordDelivery {
        match state {
            RecordDelivery::Unknown if self.repeatable => RecordDelivery::SendAgain,
            RecordDelivery::Refused if self.submission.as_ref().is_some_and(|sent| sent.outside_invoice()) =>
                RecordDelivery::NotSent,
            state => state,
        }
    }

    fn outcome(self) -> Result<(RecordDelivery, String), Status> {
        let status = DeliveryStatus::parse(&self.status)?;
        let protocol = Protocol::parse(&self.protocol)?;
        let tracking = self.summary.as_deref().map(super::postman::decode).transpose()?.unwrap_or_default();
        let advice = submission_advice(self.submission.as_deref(), status, self.repeatable);
        let empty = String::new();
        let (state, reason) = match status {
            DeliveryStatus::Pending | DeliveryStatus::Submitted => (RecordDelivery::Waiting, empty),
            DeliveryStatus::Unconfirmed | DeliveryStatus::Failed =>
                (RecordDelivery::Unknown, if advice.is_empty() { self.response } else { advice }),
            DeliveryStatus::Rejected => {
                let reason = if !advice.is_empty() {
                    advice
                } else if tracking.failure.is_empty() {
                    delivery_response(status, protocol, self.http_status, &self.provider_document_id, self.response)
                } else {
                    tracking.failure
                };
                (RecordDelivery::Refused, reason)
            }
            DeliveryStatus::Tested => (RecordDelivery::Tested, if !advice.is_empty() {
                advice
            } else if tracking.failure.is_empty() {
                tracking.mls_reason
            } else {
                tracking.failure
            }),
            DeliveryStatus::Accepted if tracking.transfer() == api::TransferStatus::Failed =>
                (RecordDelivery::Undelivered, tracking.failure),
            DeliveryStatus::Accepted if tracking.mls() == api::MlsStatus::Rejected =>
                (RecordDelivery::ReceiverRefused, tracking.mls_reason),
            DeliveryStatus::Accepted if tracking.transfer() == api::TransferStatus::Sent =>
                (RecordDelivery::Delivered, empty),
            DeliveryStatus::Accepted => (RecordDelivery::Accepted, empty),
        };
        Ok((state, reason))
    }
}

/// SQL condition on a delivery: its key can still be used again. Only a provider
/// with a safe repeat gives a key a lifetime. A send may take 10 minutes, and all
/// of them have to fit before the key ends.
pub(super) const KEY_USABLE: &str = "COALESCE(retry_until > clock_timestamp() + INTERVAL '10 minutes', FALSE)";

/// Only the connection it left through can repeat it, so not after a change of the postman.
fn repeatable() -> String {
    format!("status = 'failed' AND NOT retried AND {KEY_USABLE}
    AND EXISTS (SELECT 1 FROM einvoicing_channels c WHERE c.id = channel_id AND NOT c.disabled AND NOT c.activated) AS repeatable")
}

const ATTEMPT: &str = "SELECT d.document_sha256, d.status, d.route->>'protocol' AS protocol,
    d.http_status, d.provider_document_id, d.response, d.route->'submission' AS submission,
    (SELECT summary FROM einvoicing_tracking WHERE delivery_id = d.id ORDER BY id DESC LIMIT 1) AS summary";

pub(crate) async fn record_delivery(
    connection: &mut PgConnection,
    schema: i64,
    table: i64,
    record: i64,
    include_sandbox: bool,
) -> Result<RecordAttempt, Status> {
    let Some((id, state)) = sqlx::query_as::<_, (i64, i32)>(
        "SELECT id, effective_delivery FROM einvoicing_current_delivery
         WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3
           AND ($4 OR NOT sandbox)
         ORDER BY id DESC LIMIT 1",
    ).bind(schema).bind(table).bind(record).bind(include_sandbox).fetch_optional(&mut *connection).await.map_err(crate::error::database)? else {
        return Ok(RecordAttempt::default());
    };
    let state = RecordDelivery::try_from(state).map_err(crate::error::internal)?;
    let row = sqlx::query_as::<_, Attempt>(sqlx::AssertSqlSafe(format!(
        "{ATTEMPT}, {} FROM einvoicing_deliveries d WHERE d.id = $1", repeatable()
    )))
        .bind(id).fetch_one(connection).await.map_err(crate::error::database)?;
    let document_sha256 = row.document_sha256.clone();
    let state = row.next_step(state);
    let reason = if state == RecordDelivery::None { String::new() } else { row.outcome()?.1 };
    Ok(RecordAttempt { id, state, reason, document_sha256 })
}

fn submission_lock(key: uuid::Uuid, level: RowLockLevel) -> RowLockSpec {
    RowLockSpec {
        owner_module: super::ID.into(),
        owner_ref: key.to_string(),
        lock_level: level,
        locked_columns: Vec::new(),
        locked_by: None,
        reason: String::new(),
    }
}

pub(super) async fn notify_delivery(connection: &mut PgConnection, id: i64) -> Result<(), Status> {
    let attempt = sqlx::query_as::<_, Attempt>(sqlx::AssertSqlSafe(format!(
        "{ATTEMPT}, {} FROM einvoicing_deliveries d WHERE d.id = $1", repeatable()
    )))
        .bind(id).fetch_one(&mut *connection).await.map_err(crate::error::database)?;
    let (state, _) = attempt.outcome()?;
    sqlx::query("UPDATE einvoicing_deliveries SET record_delivery = $2 WHERE id = $1 AND record_delivery <> $2")
        .bind(id).bind(state as i32).execute(&mut *connection).await.map_err(crate::error::database)?;
    sqlx::query("SELECT public.notify_record_change(source_table_id, record_id) FROM einvoicing_deliveries WHERE id = $1")
        .bind(id).execute(connection).await.map_err(crate::error::database)?;
    Ok(())
}

/// Transfer the unique reservation only for an exact provider replay.
/// The original key's lifetime never restarts. Allow the full send timeout
/// before its expiry, even for an attempt that failed almost immediately.
pub(crate) async fn begin_delivery(
    connection: &mut PgConnection,
    delivery: BeginDelivery<'_>,
) -> Result<Option<Reservation>, Status> {
    let mut tx = sqlx::Connection::begin(connection).await.map_err(crate::error::internal)?;
    require_current(&mut tx, delivery.channel).await?;
    // Always lock the source before claiming a delivery or its retry key.
    let (source, state) = lock_source(&mut tx, delivery.table_id, delivery.record_id, delivery.follows).await?;
    if !delivery.follows && state != FreezeState::Sealed {
        row_lifecycle::ensure_manual_lock(&mut tx, &source, delivery.table_id, delivery.record_id).await?;
    }
    let replay = (delivery.channel.protocol == Protocol::Ipostar).then_some(digital_postman::Kind::Ipostar);
    let previous = if replay.is_some() {
        sqlx::query_as::<_, (uuid::Uuid, jiff_sqlx::Timestamp)>(sqlx::AssertSqlSafe(format!(
            "UPDATE einvoicing_deliveries SET retried = TRUE
             WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3 AND channel_id = $4
               AND document_sha256 = $5 AND route->>'protocol' = $7 AND route->>'endpoint' = $8
               AND lower(route->>'participant_id') = lower($9)
               AND request_sha256 = $6 AND status = 'failed' AND NOT retried
               AND {KEY_USABLE}
             RETURNING idempotency_key, retry_until",
        )))
        .bind(delivery.schema_id).bind(delivery.table_id).bind(delivery.record_id)
        .bind(delivery.channel.id)
        .bind(delivery.document_sha256).bind(delivery.request_sha256)
        .bind(delivery.channel.protocol.as_str()).bind(&delivery.channel.endpoint)
        .bind(&delivery.channel.participant_id)
        .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
    } else {
        None
    };
    let retry = previous.is_some();
    let (key, deadline) = match previous {
        Some((key, deadline)) => (key, Some(deadline)),
        None => (uuid::Uuid::new_v4(), None),
    };
    // Keep the available actions with the submission. Listing deliveries
    // must not read and parse every archived attachment.
    let draft_kinds = if delivery.table_id == delivery.channel.table_id {
        crate::modules::xml::parse(delivery.xml).ok().map(|document| {
            super::service::draft::choices(&document).into_iter().map(|(kind, _)| kind).collect::<Vec<_>>()
        }).unwrap_or_default()
    } else {
        Vec::new()
    };
    let id = sqlx::query_scalar(
        "INSERT INTO einvoicing_deliveries
             (channel_id, record_id, status, xml, document_sha256,
              schema_id, source_table_id, idempotency_key, route,
              request_sha256, source_table_ids, retry_until, created_at, sandbox)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                 COALESCE($13::TIMESTAMPTZ, clock_timestamp() + $12::BIGINT * INTERVAL '1 second'),
                 clock_timestamp(), $14)
         ON CONFLICT DO NOTHING RETURNING id",
    )
    .bind(delivery.channel.id)
    .bind(delivery.record_id)
    .bind(DeliveryStatus::Pending.as_str())
    .bind(delivery.xml)
    .bind(delivery.document_sha256)
    .bind(delivery.schema_id)
    .bind(delivery.table_id)
    .bind(key)
    .bind(serde_json::json!({
        "channel": delivery.channel.name,
        "number": delivery.number,
        "format": delivery.layout.format,
        "mapping": delivery.layout.mapping,
        "draft_kinds": draft_kinds,
        "endpoint": delivery.channel.endpoint,
        "protocol": delivery.channel.protocol,
        "participant_id": delivery.channel.participant_id,
    }))
    .bind(delivery.request_sha256)
    .bind(delivery.source_table_ids)
    .bind(replay.map(|kind| kind.capabilities().idempotency_window.as_secs()))
    .bind(deadline)
    .bind(delivery.sandbox)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let Some(id) = id else {
        tx.rollback().await.map_err(crate::error::database)?;
        return Ok(None);
    };
    if !retry {
        row_locks::acquire_row_lock(
            &mut tx, &source, delivery.schema_id, delivery.table_id, delivery.record_id,
            submission_lock(key, RowLockLevel::Frozen),
        ).await?;
    }
    notify_delivery(&mut tx, id).await?;
    // Before anybody else can see the reservation.
    let sending = super::sending::Guard::start(key);
    tx.commit().await.map_err(crate::error::database)?;
    Ok(Some(Reservation { id, key, retry, sending }))
}

/// What a pending send came to.
pub(crate) struct FinishDelivery<'a> {
    pub billing: Option<&'a digital_postman::SubmissionBilling>,
    pub submission: Option<&'a Submission>,
    pub id: i64,
    pub status: DeliveryStatus,
    pub http_status: i32,
    pub response: &'a str,
    pub provider_document_id: &'a str,
}

pub(crate) async fn finish_delivery(
    db: &DatabaseContext,
    profile: &str,
    actor: Option<uuid::Uuid>,
    delivery: FinishDelivery<'_>,
) -> Result<(), Status> {
    // A duplicate reference is the only iPoštár conflict carrying a document ID.
    // Identify it in the write that saves the original provider answer.
    let duplicate = delivery.status == DeliveryStatus::Unconfirmed
        && delivery.http_status == 409 && !delivery.provider_document_id.is_empty();
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let status: String = sqlx::query_scalar(
        "UPDATE einvoicing_deliveries d
         SET status = CASE WHEN $6 AND d.route->>'protocol' = $7 AND EXISTS (
                 SELECT 1 FROM einvoicing_deliveries old
                 WHERE old.schema_id = d.schema_id AND old.source_table_id = d.source_table_id
                   AND old.record_id = d.record_id AND old.id < d.id AND old.provider_document_id = $5
                   AND old.channel_id = d.channel_id AND old.route->>'protocol' = $7
                   AND EXISTS (SELECT 1 FROM einvoicing_tracking WHERE delivery_id = old.id)
                   AND lower(old.route->>'participant_id') = lower(d.route->>'participant_id')
                   AND old.status IN ('rejected', 'tested')
             ) THEN 'rejected' ELSE $2 END,
             route = d.route || jsonb_strip_nulls(jsonb_build_object('billing', $8::jsonb, 'submission', $9::jsonb)),
             http_status = $3, response = $4, provider_document_id = $5
         WHERE d.id = $1 AND d.status = 'pending' RETURNING status",
    )
    .bind(delivery.id)
    .bind(delivery.status.as_str())
    .bind(delivery.http_status)
    .bind(delivery.response)
    .bind(delivery.provider_document_id)
    .bind(duplicate).bind(Protocol::Ipostar.as_str())
    .bind(delivery.billing.map(sqlx::types::Json)).bind(delivery.submission.map(sqlx::types::Json))
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    notify_delivery(&mut tx, delivery.id).await?;
    tx.commit().await.map_err(crate::error::database)?;
    settle_submission(db, profile, actor, delivery.id, DeliveryStatus::parse(&status)?).await;
    Ok(())
}

/// A closed server or a broken request leaves a submission nobody works on. If
/// the provider can safely be sent the same again, its answer counts as lost.
/// The invoice comes back to the list and waits there for a person's click.
pub(super) async fn release_abandoned(db: &DatabaseContext, profile: &str) {
    let pending = sqlx::query_as::<_, (i64, uuid::Uuid)>(
        "SELECT id, idempotency_key FROM einvoicing_deliveries
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)
           AND NOT retried AND status = 'pending' AND route->>'protocol' = $2",
    ).bind(profile).bind(Protocol::Ipostar.as_str()).fetch_all(db).await;
    let pending = match pending {
        Ok(rows) => rows,
        Err(error) => return tracing::warn!(?error, "Could not list interrupted invoice submissions"),
    };
    for (id, _) in pending.into_iter().filter(|(_, key)| !super::sending::active(*key)) {
        let released = async {
            let mut tx = db.begin().await.map_err(crate::error::database)?;
            let updated = sqlx::query("UPDATE einvoicing_deliveries SET status = $2 WHERE id = $1 AND status = 'pending'")
                .bind(id).bind(DeliveryStatus::Failed.as_str())
                .execute(&mut *tx).await.map_err(crate::error::database)?;
            if updated.rows_affected() == 1 {
                notify_delivery(&mut tx, id).await?;
            }
            tx.commit().await.map_err(crate::error::database)?;
            Ok::<_, Status>(())
        };
        if let Err(error) = released.await {
            tracing::warn!(id, ?error, "Could not release an interrupted invoice submission");
        }
    }
}

/// The sandbox account sends for real now, so nothing can finish its tries any
/// more. A try iPoštár confirmed as one never issued anything, its invoice and
/// order are free again. Any other submission may have gone out for real while
/// the account was activated. It stays uncertain, and a person decides.
pub(super) async fn let_go(db: &DatabaseContext, schema: i64, channel: i64) {
    let open = sqlx::query_as::<_, (i64, uuid::Uuid, String, bool)>(
        "SELECT d.id, d.idempotency_key, s.name, EXISTS (SELECT 1 FROM einvoicing_tracking WHERE delivery_id = d.id)
         FROM einvoicing_deliveries d JOIN schemas s ON s.id = d.schema_id
         WHERE d.schema_id = $1 AND d.channel_id = $2 AND d.sandbox AND NOT d.retried AND d.status = 'submitted'",
    ).bind(schema).bind(channel).fetch_all(db).await;
    let open = match open {
        Ok(rows) => rows,
        Err(error) => return tracing::warn!(?error, "Could not list the open sandbox submissions"),
    };
    for (id, _, profile, confirmed) in open.into_iter().filter(|(_, key, ..)| !super::sending::active(*key)) {
        let status = if confirmed { DeliveryStatus::Tested } else { DeliveryStatus::Unconfirmed };
        let released = async {
            let mut tx = db.begin().await.map_err(crate::error::database)?;
            let updated = sqlx::query(
                "UPDATE einvoicing_deliveries SET status = $2, route = route || jsonb_build_object('submission', $3::jsonb)
                 WHERE id = $1 AND status = 'submitted' AND NOT retried",
            ).bind(id).bind(status.as_str())
                .bind(sqlx::types::Json(Submission { let_go: confirmed, ..Default::default() }))
                .execute(&mut *tx).await.map_err(crate::error::database)?;
            if updated.rows_affected() == 1 {
                notify_delivery(&mut tx, id).await?;
            }
            tx.commit().await.map_err(crate::error::database)?;
            Ok::<_, Status>(confirmed && updated.rows_affected() == 1)
        };
        match released.await {
            Ok(true) => { settle_submission(db, &profile, None, id, status).await; }
            Ok(false) => {}
            Err(error) => tracing::warn!(id, ?error, "Could not let go of a sandbox submission"),
        }
    }
}

/// A provider answer can outlive the process that saved it. The system finishes
/// it, not the user whose request happens to run next.
pub(super) async fn retry_pending(db: &DatabaseContext, profile: &str) {
    release_abandoned(db, profile).await;
    let pending = sqlx::query_as::<_, (i64, String)>(
        "SELECT d.id, d.status FROM einvoicing_deliveries d
         LEFT JOIN table_row_locks l ON l.schema_id = d.schema_id AND l.table_definition_id = d.source_table_id
              AND l.row_id = d.record_id AND l.owner_module = $2 AND l.owner_ref = d.idempotency_key::text
         WHERE d.schema_id = (SELECT id FROM schemas WHERE name = $1)
           AND NOT d.retried AND d.status IN ('accepted', 'rejected', 'tested')
           AND (l.lock_level = 'frozen' OR (d.status = 'accepted' AND (d.archive_id IS NULL OR d.seal_pending)))
         ORDER BY d.id",
    ).bind(profile).bind(super::ID).fetch_all(db).await;
    match pending {
        Ok(rows) => for (id, status) in rows {
            match DeliveryStatus::parse(&status) {
                Ok(status) => { settle_submission(db, profile, None, id, status).await; }
                Err(error) => tracing::warn!(id, ?error, "Invalid invoice delivery status"),
            }
        },
        Err(error) => tracing::warn!(?error, "Could not list unsettled invoice deliveries"),
    }
}

/// The outcome is already durable. Never hold a delivery row lock while
/// waiting for the source, or lose acceptance if the seal cannot be applied.
pub(super) async fn settle_submission(
    db: &DatabaseContext,
    profile: &str,
    actor: Option<uuid::Uuid>,
    id: i64,
    status: DeliveryStatus,
) -> Option<i64> {
    if !matches!(status, DeliveryStatus::Accepted | DeliveryStatus::Rejected | DeliveryStatus::Tested) {
        return None;
    }
    if let Err(error) = crate::tables_data::write_transaction::retry(|| async {
        let mut tx = crate::tables_data::write_transaction::begin(db).await?;
        let (schema, table, record, key, sandbox) = sqlx::query_as::<_, (i64, i64, i64, uuid::Uuid, bool)>(
            "SELECT schema_id, source_table_id, record_id, idempotency_key, sandbox
             FROM einvoicing_deliveries WHERE id = $1 AND status = $2 AND NOT retried",
        ).bind(id).bind(status.as_str()).fetch_one(&mut *tx).await.map_err(crate::error::database)?;
        let source = table_source::load(&mut *tx, table).await?;
        row_locks::lock_physical_row(&mut tx, &source, record).await?;
        let locks = row_locks::list_row_locks(&mut tx, schema, table, record).await?;
        let Some(lock) = locks.iter().find(|lock| lock.owner_module == super::ID && lock.owner_ref == key.to_string()) else {
            if status != DeliveryStatus::Accepted {
                return Ok(());
            }
            return Err(crate::error::internal("missing invoice submission lock"));
        };
        if status == DeliveryStatus::Accepted && !sandbox {
            let at = if lock.lock_level == RowLockLevel::Sealed {
                lock.locked_at
            } else {
                let seal = row_locks::acquire_row_lock(
                    &mut tx, &source, schema, table, record, submission_lock(key, RowLockLevel::Sealed),
                ).await?;
                row_lifecycle::record_seal(&mut tx, &source, table, record).await?;
                seal.locked_at
            };
            let mut savepoint = sqlx::Acquire::begin(&mut tx).await.map_err(crate::error::database)?;
            let event = crate::capabilities::contracts::RecordEvent::Sealed {
                pool: db.pool(), at, by: crate::capabilities::contracts::SealedBy::Delivery,
            };
            let posted = crate::capabilities::registry()
                .record_event(&mut TransactionScope::Borrowed(&mut savepoint), table, record, event).await;
            let pending = match posted {
                Ok(()) => {
                    savepoint.commit().await.map_err(crate::error::database)?;
                    false
                }
                Err(error) if crate::tables_data::retry::is_retryable_transaction_failure(&error) => return Err(error),
                Err(error) => {
                    tracing::error!(id, ?error, "Could not post the sealed document to its source");
                    savepoint.rollback().await.map_err(crate::error::database)?;
                    true
                }
            };
            sqlx::query("UPDATE einvoicing_deliveries SET seal_pending = $2 WHERE id = $1 AND seal_pending <> $2")
                .bind(id).bind(pending).execute(&mut *tx).await.map_err(crate::error::database)?;
        } else if lock.lock_level == RowLockLevel::Sealed {
            return Ok(());
        } else {
            row_locks::release_row_lock(&mut tx, &source, schema, table, record, super::ID, &lock.owner_ref, None).await?;
        }
        notify_delivery(&mut tx, id).await?;
        crate::tables_data::write_transaction::commit(tx, None).await
    }).await {
        tracing::error!(id, ?status, ?error, "Could not settle invoice submission lock");
    }
    if status == DeliveryStatus::Accepted {
        // Until it is archived, `retry_pending` tries both again.
        if !super::printed::after_acceptance(db, id).await {
            return None;
        }
        return super::archive::archive_accepted(db, profile, id, actor).await;
    }
    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StandaloneDispatch {
    Ready,
    Accepted,
    /// The sandbox already has this invoice under the same number.
    Tested,
    Unresolved,
}

pub(super) async fn accepted(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    record_id: Option<i64>,
    channel: &Channel,
) -> Result<bool, Status> {
    let Some(record_id) = record_id else { return Ok(false) };
    if crate::documents::attached::closed_by_document(connection, schema_id, table_id, record_id).await?.is_some() {
        return Ok(true);
    }
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM einvoicing_deliveries
                        WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3
                          AND NOT retried AND (status = 'accepted' OR (status = 'tested' AND
                              EXISTS (SELECT 1 FROM einvoicing_channels WHERE schema_id = $1 AND id = $4 AND sandbox))))",
    ).bind(schema_id).bind(table_id).bind(record_id).bind(channel.id)
    .fetch_one(connection).await.map_err(crate::error::database)
}

/// iPoštár retry uses the XML itself as the request body. The reservation
/// checks the same route, digests and deadline again before claiming its key.
/// Everything else that was handed over, accepted or is uncertain keeps the
/// invoice from a second key. Only a clear refusal frees it.
pub(super) async fn standalone_dispatch(
    connection: &mut PgConnection,
    schema_id: i64,
    channel: &Channel,
    record_id: i64,
    number: &str,
    xml: &str,
) -> Result<StandaloneDispatch, Status> {
    let retry_digest = (channel.protocol == Protocol::Ipostar)
        .then(|| crate::digest::sha256_hex(xml.as_bytes()));
    let (accepted, tested, unresolved) = sqlx::query_as::<_, (bool, bool, bool)>(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(bool_or(status = 'accepted'), FALSE),
                COALESCE(bool_or(status = 'tested' AND (route->>'number' = $9) IS NOT FALSE
                    AND (SELECT sandbox FROM einvoicing_channels WHERE id = $2)), FALSE),
                COALESCE(bool_or(status IN ('pending', 'submitted', 'unconfirmed') OR
                    (status = 'failed' AND (
                        channel_id = $2 AND document_sha256 = $5 AND request_sha256 = $5
                        AND route->>'protocol' = $6 AND route->>'endpoint' = $7
                        AND lower(route->>'participant_id') = lower($8)
                        AND {KEY_USABLE}
                        AND NOT (SELECT activated FROM einvoicing_channels WHERE id = $2)
                    ) IS NOT TRUE)), FALSE)
         FROM einvoicing_deliveries
         WHERE schema_id = $1 AND source_table_id = $3 AND record_id = $4
           AND NOT retried",
    )))
    .bind(schema_id).bind(channel.id).bind(channel.table_id).bind(record_id)
    .bind(retry_digest).bind(channel.protocol.as_str()).bind(&channel.endpoint).bind(&channel.participant_id)
    .bind(number)
    .fetch_one(connection).await.map_err(crate::error::internal)?;
    Ok(if unresolved {
        StandaloneDispatch::Unresolved
    } else if accepted {
        StandaloneDispatch::Accepted
    } else if tested {
        StandaloneDispatch::Tested
    } else {
        StandaloneDispatch::Ready
    })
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
    repeatable: bool,
    billing: Option<serde_json::Value>,
    submission: Option<sqlx::types::Json<Submission>>,
    channel_name: String,
    channel_table: i64,
    schema_id: i64,
    source_table_id: i64,
    mapping: String,
    draft_kinds: sqlx::types::Json<Vec<api::DraftKind>>,
    sandbox: bool,
    tracking: Option<Vec<u8>>,
    id: i64,
    record_id: i64,
    number: Option<String>,
    status: String,
    http_status: i32,
    response: String,
    document_sha256: String,
    provider_document_id: String,
    archive_id: Option<i64>,
    idempotency_key: uuid::Uuid,
    retried: bool,
    can_reconcile: bool,
    protocol: String,
    endpoint: String,
    previous_status: Option<String>,
    resolution_evidence: Option<String>,
    resolved_by: Option<uuid::Uuid>,
    resolved_at: Option<jiff_sqlx::Timestamp>,
    created_at: jiff_sqlx::Timestamp,
}

/// A lost answer names no reason, and neither does a submission nobody could finish.
fn submission_advice(submission: Option<&Submission>, status: DeliveryStatus, repeatable: bool) -> String {
    let now = jiff::Timestamp::now();
    if status != DeliveryStatus::Failed {
        return submission.map(|submission| submission.advice(status, now)).unwrap_or_default();
    }
    if !repeatable {
        // The key is too old. Only a person can find out now.
        return String::new();
    }
    match submission.filter(|submission| submission.issue.is_some()) {
        Some(submission) => submission.advice(status, now),
        None => Submission { issue: Some(digital_postman::SubmissionIssue::LostAnswer), ..Default::default() }.advice(status, now),
    }
}

fn delivery_response(status: DeliveryStatus, protocol: Protocol, http: i32, provider_id: &str, response: String) -> String {
    if protocol.postman().capabilities().credit && matches!(http, 402 | 403) {
        // Only explain the saved diagnostic. It never determines the delivery state.
        let code = response.strip_prefix("HTTP 403: ").unwrap_or(&response).split_whitespace().next();
        let advice = match (http, code) {
            (402, _) => "server-postman-no-credit",
            (403, Some("NO_SEND_PLAN")) => "server-postman-plan",
            (403, Some("NOT_AUTHORIZED_PARTICIPANT")) => "server-postman-participant",
            _ => "server-postman-send-denied",
        };
        let detail = if response.is_empty() { format!("HTTP {http}") } else { response };
        return crate::i18n::text_args(advice, &[("detail", detail)]);
    }
    if status == DeliveryStatus::Rejected && protocol == Protocol::Ipostar && http == 409 && !provider_id.is_empty() {
        crate::i18n::text("server-postman-number-taken")
    } else {
        response
    }
}

#[test]
fn credit_guidance_retains_the_original_refusal_and_delay() {
    let explain = |protocol, status, message: &str| {
        delivery_response(DeliveryStatus::Rejected, protocol, status, "", message.into())
    };
    for (http, reason, advice) in [
        (402, "HTTP 402 Payment Required", "Top up"),
        (403, "HTTP 403: NO_SEND_PLAN", "enable"),
        (403, "HTTP 403: NOT_AUTHORIZED_PARTICIPANT", "Peppol ID"),
        (403, "HTTP 403 Forbidden", "permissions"),
    ] {
        let saved = super::retry_message(reason.into(), Some(30));
        let shown = explain(Protocol::Ipostar, http, &saved);
        assert!(shown.contains(advice) && shown.contains(&saved), "{shown}");
        assert_eq!(explain(Protocol::SapiSk, http, &saved), saved);
    }
}

#[derive(Clone, Copy)]
pub(super) enum History {
    Profile(i64),
    Channel(i64),
}

impl History {
    pub(super) fn filter(self, query: &mut sqlx::QueryBuilder<Postgres>) {
        match self {
            Self::Profile(id) => query.push("schema_id = ").push_bind(id),
            Self::Channel(id) => query.push("channel_id = ").push_bind(id),
        };
    }
}

pub(crate) async fn deliveries(
    connection: &mut PgConnection,
    channel: &Channel,
    record_id: Option<i64>,
) -> Result<Vec<api::Delivery>, Status> {
    delivery_page(connection, History::Channel(channel.id), record_id, None, None).await
}

pub(super) async fn delivery_page(
    connection: &mut PgConnection,
    history: History,
    record_id: Option<i64>,
    before: Option<i64>,
    limit: Option<i64>,
) -> Result<Vec<api::Delivery>, Status> {
    let mut query = sqlx::QueryBuilder::<Postgres>::new(format!(
        "SELECT {}, channel.name AS channel_name, mapping.table_id AS channel_table,
                delivery.id, delivery.schema_id, delivery.source_table_id, delivery.route->>'mapping' AS mapping,
                record_id, delivery.route->>'number' AS number, status, http_status, response, document_sha256, provider_document_id,
                COALESCE(delivery.route->'draft_kinds', '[]'::jsonb) AS draft_kinds, delivery.sandbox,
                delivery.route->'billing' AS billing, delivery.route->'submission' AS submission, archive_id, delivery.created_at,
                idempotency_key, retried, previous_status, resolution_evidence, resolved_by, resolved_at,
                delivery.route->>'protocol' AS protocol, delivery.route->>'endpoint' AS endpoint,
                (SELECT summary FROM einvoicing_tracking WHERE delivery_id = delivery.id ORDER BY id DESC LIMIT 1) AS tracking,
                NOT retried AND (status IN ('failed', 'unconfirmed')
                    OR (status = 'pending' AND delivery.created_at < clock_timestamp() - INTERVAL '15 minutes')) AS can_reconcile
         FROM einvoicing_deliveries delivery
         JOIN einvoicing_channels channel ON channel.id = delivery.channel_id
         JOIN xml_mappings mapping ON mapping.id = channel.mapping_id
         WHERE delivery.", repeatable()
    ));
    history.filter(&mut query);
    if let Some(record) = record_id {
        query.push(" AND delivery.record_id = ").push_bind(record);
    }
    if let Some(id) = before {
        query.push(" AND delivery.id < ").push_bind(id);
    }
    query.push(" ORDER BY delivery.id DESC");
    if let Some(limit) = limit {
        query.push(" LIMIT ").push_bind(limit);
    }
    let rows = query.build_query_as::<DeliveryRow>().fetch_all(&mut *connection)
        .await.map_err(crate::error::internal)?;
    // A channel or a mapping may have been edited since the original was sent.
    // Resolve each distinct layout once for this list, using its current columns.
    let mut supported = BTreeMap::new();
    for row in &rows {
        let layout = (row.mapping.clone(), row.source_table_id);
        if row.source_table_id != row.channel_table || row.draft_kinds.0.is_empty()
            || row.sandbox || row.retried || DeliveryStatus::parse(&row.status)? != DeliveryStatus::Accepted
            || supported.contains_key(&layout)
        {
            continue;
        }
        let available = match crate::modules::xml::service::mapping_on(connection, row.schema_id, &row.mapping).await {
            Ok((_, template)) => template.scopes[0].table_id == row.source_table_id
                && super::service::draft::binding(connection, &template).await?.is_some(),
            Err(error) if matches!(error.code(), tonic::Code::NotFound | tonic::Code::InvalidArgument) => false,
            Err(error) => return Err(error),
        };
        supported.insert(layout, available);
    }
    rows.into_iter()
        .map(|row| {
            let status = DeliveryStatus::parse(&row.status)?;
            let protocol = Protocol::parse(&row.protocol)?;
            let response = delivery_response(status, protocol, row.http_status, &row.provider_document_id, row.response);
            let submission = row.submission.as_deref();
            Ok(api::Delivery {
                receiver_not_in_peppol: submission.is_some_and(|submission| submission.receiver_not_in_peppol),
                submission_advice: if row.retried && status == DeliveryStatus::Failed {
                    crate::i18n::text("server-postman-repeated")
                } else {
                    submission_advice(submission, status, row.repeatable)
                },
                number: row.number.unwrap_or_default(),
                billing: row.billing.and_then(super::postman::account::submission),
                draft_kinds: if status == DeliveryStatus::Accepted && !row.sandbox && !row.retried
                    && row.source_table_id == row.channel_table && supported.get(&(row.mapping, row.source_table_id)) == Some(&true) {
                    row.draft_kinds.0.into_iter().map(i32::from).collect()
                } else { Vec::new() },
                id: row.id,
                channel: row.channel_name,
                record_id: row.record_id,
                status: status.to_proto() as i32,
                http_status: row.http_status,
                response,
                document_sha256: row.document_sha256,
                created_at: row.created_at.to_jiff().to_string(),
                provider_document_id: row.provider_document_id,
                archive_id: row.archive_id,
                retried: row.retried,
                can_reconcile: row.can_reconcile,
                submission_key: row.idempotency_key.to_string(),
                protocol: protocol.to_proto() as i32,
                tracking: row.tracking.as_deref().map(super::postman::decode).transpose()?,
                submission_origin: reqwest::Url::parse(&row.endpoint)
                    .map(|url| url.origin().ascii_serialization()).unwrap_or_default(),
                reconciliation: match (row.previous_status, row.resolution_evidence, row.resolved_by, row.resolved_at) {
                    (Some(status), Some(evidence), Some(actor), Some(at)) => Some(api::DeliveryReconciliation {
                        previous_status: DeliveryStatus::parse(&status)?.to_proto() as i32,
                        evidence,
                        decided_by: actor.to_string(),
                        decided_at: at.to_jiff().to_string(),
                    }),
                    (None, None, None, None) => None,
                    _ => return Err(crate::error::data_loss("Incomplete delivery reconciliation")),
                },
                printed: None,
                templates: Vec::new(),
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
}

/// A reconfiguration while fetching must not attach old XML to a new route.
pub(super) async fn lock_receiver(
    connection: &mut PgConnection,
    schema_id: i64,
    expected: &Channel,
) -> Result<(), Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CHANNEL_SELECT} WHERE channel.schema_id = $1 AND channel.id = $2 FOR SHARE OF channel"
    )))
    .bind(schema_id).bind(expected.id)
    .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
    .map(channel).transpose()?.filter(|current| current == expected)
    .ok_or_else(super::postman::changed)?;
    Ok(())
}

/// Keeps a received document unless it is kept already. A document that could
/// not be fetched before is complete from now on.
pub(crate) async fn keep_received(
    connection: &mut PgConnection,
    received: NewReceived<'_>,
) -> Result<(), Status> {
    let header = super::received::header(received.xml);
    let kept = sqlx::query_as::<_, (i64, serde_json::Value)>(
        "INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata, xml, xml_sha256,
                              receiver, received_by, invoice_number, supplier_name, invoice_total, invoice_currency, xml_bytes)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
         ON CONFLICT (channel_id, provider_document_id) DO UPDATE
         SET metadata = e_inbox.metadata || EXCLUDED.metadata, xml = EXCLUDED.xml, xml_sha256 = EXCLUDED.xml_sha256,
             receiver = EXCLUDED.receiver, invoice_number = EXCLUDED.invoice_number, supplier_name = EXCLUDED.supplier_name,
             invoice_total = EXCLUDED.invoice_total, invoice_currency = EXCLUDED.invoice_currency, xml_bytes = EXCLUDED.xml_bytes,
             import_error = '', settled_at = NULL, fetched = TRUE
         WHERE NOT e_inbox.fetched
         RETURNING id, metadata",
    )
    .bind(received.schema_id)
    .bind(received.channel_id)
    .bind(received.provider_document_id)
    .bind(received.metadata)
    .bind(received.xml)
    .bind(crate::digest::sha256_hex(received.xml.as_bytes()))
    .bind(received.receiver)
    .bind(received.actor)
    .bind(&header.number)
    .bind(&header.supplier)
    .bind(header.total.as_ref().map(|money| *money.amount()))
    .bind(header.total.as_ref().map(|money| money.currency().iso_alpha_code))
    .bind(received.xml.len() as i64)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if let Some((id, metadata)) = kept {
        super::received_list::details::keep(connection, id, received.xml, &header, &metadata).await?;
    }
    Ok(())
}

/// Keeps what is known about a document that can not be fetched, and why.
/// Nothing is left to finish, so the postman's next documents can follow.
/// None: another receive has fetched it meanwhile.
pub(super) async fn keep_unfetched(
    connection: &mut PgConnection,
    received: NewReceived<'_>,
    reason: &str,
) -> Result<Option<i64>, Status> {
    let kept = sqlx::query_as::<_, (i64, serde_json::Value)>(
        "INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata, xml, xml_sha256,
                              receiver, received_by, import_error, settled_at, fetched)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CURRENT_TIMESTAMP, FALSE)
         ON CONFLICT (channel_id, provider_document_id) DO UPDATE
         SET metadata = e_inbox.metadata || EXCLUDED.metadata, import_error = EXCLUDED.import_error
         WHERE NOT e_inbox.fetched
         RETURNING id, metadata",
    )
    .bind(received.schema_id).bind(received.channel_id).bind(received.provider_document_id)
    .bind(received.metadata).bind(received.xml).bind(crate::digest::sha256_hex(received.xml.as_bytes()))
    .bind(received.receiver).bind(received.actor).bind(reason)
    .fetch_optional(&mut *connection).await.map_err(crate::error::database)?;
    let Some((id, metadata)) = kept else { return Ok(None) };
    super::received_list::details::keep(connection, id, received.xml, &Default::default(), &metadata).await?;
    Ok(Some(id))
}

/// Keeps what the postman warns about now beside what it said before. It
/// tells an empty list until its own check is over, so a known warning stays.
pub(super) async fn add_warnings(
    connection: &mut PgConnection,
    channel_id: i64,
    provider_document_id: &str,
    told: &[digital_postman::InvoiceWarning],
) -> Result<(), Status> {
    sqlx::query(
        "UPDATE e_inbox SET metadata = jsonb_set(metadata, '{invoiceWarnings}', COALESCE((
             SELECT jsonb_agg(known) FROM jsonb_array_elements(metadata->'invoiceWarnings') known
             WHERE NOT EXISTS (SELECT 1 FROM jsonb_array_elements($3) told WHERE told->>'code' = known->>'code')
         ), '[]') || $3)
         WHERE channel_id = $1 AND provider_document_id = $2
           AND (metadata->'invoiceWarnings' @> $3) IS NOT TRUE",
    )
    .bind(channel_id).bind(provider_document_id).bind(serde_json::json!(told))
    .execute(connection).await.map_err(crate::error::database)?;
    Ok(())
}

/// The postman's number of a listed document that could not be fetched yet.
pub(super) async fn unfetched(
    connection: &mut PgConnection,
    channel_id: i64,
    id: i64,
) -> Result<Option<String>, Status> {
    sqlx::query_scalar("SELECT provider_document_id FROM e_inbox WHERE channel_id = $1 AND id = $2 AND NOT fetched")
        .bind(channel_id).bind(id)
        .fetch_optional(&mut *connection).await.map_err(crate::error::database)
}

/// How far a listed document got here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    /// Never kept, or kept without its original: it has to be fetched.
    New,
    /// Kept, but the import or the archiving is still to be done.
    Kept(i64),
    /// Done; only the acknowledgement may be missing.
    Settled,
}

pub(crate) async fn received_progress(
    connection: &mut PgConnection,
    channel_id: i64,
    provider_document_id: &str,
) -> Result<Progress, Status> {
    let row = sqlx::query_as::<_, (i64, bool, bool)>(
        "SELECT id, settled_at IS NOT NULL, fetched FROM e_inbox WHERE channel_id = $1 AND provider_document_id = $2",
    )
    .bind(channel_id)
    .bind(provider_document_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(match row {
        None | Some((_, _, false)) => Progress::New,
        Some((_, true, true)) => Progress::Settled,
        Some((id, false, true)) => Progress::Kept(id),
    })
}

/// A kept document a receive took up to finish.
#[derive(sqlx::FromRow)]
pub(crate) struct Claimed {
    pub provider_document_id: String,
    pub invoice_number: Option<String>,
    pub metadata: serde_json::Value,
    pub xml: String,
    pub xml_sha256: String,
    pub receiver: String,
}

/// Locks a kept document that is not settled yet, for the transaction.
/// None: it is settled, or another receive is finishing it right now.
pub(crate) async fn claim_received(
    connection: &mut PgConnection,
    schema_id: i64,
    channel_id: i64,
    id: i64,
) -> Result<Option<Claimed>, Status> {
    sqlx::query_as::<_, Claimed>(
        "SELECT provider_document_id, invoice_number, metadata, xml, xml_sha256, receiver FROM e_inbox
         WHERE id = $1 AND schema_id = $2 AND channel_id = $3 AND settled_at IS NULL FOR UPDATE SKIP LOCKED",
    )
    .bind(id).bind(schema_id).bind(channel_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

pub(super) async fn claim_again(
    connection: &mut PgConnection,
    schema: i64,
    channel: &Channel,
    id: i64,
) -> Result<Claimed, Status> {
    let claimed = sqlx::query_as::<_, Claimed>(
        "SELECT provider_document_id, invoice_number, metadata, xml, xml_sha256, receiver FROM e_inbox
         WHERE id = $1 AND schema_id = $2 AND channel_id = $3 AND settled_at IS NOT NULL FOR UPDATE",
    ).bind(id).bind(schema).bind(channel.id)
        .fetch_optional(&mut *connection).await.map_err(crate::error::database)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5e2a9c7d1b84"))?;
    if received_summary(connection, channel, id).await?.record_id.is_some() {
        return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-receipt-imported"));
    }
    Ok(claimed)
}

pub(super) async fn replace_import(
    connection: &mut PgConnection,
    id: i64,
    import_id: i64,
    error: &str,
) -> Result<(), Status> {
    sqlx::query("UPDATE e_inbox SET import_id = $2, import_error = $3 WHERE id = $1")
        .bind(id).bind(import_id).bind(error)
        .execute(connection).await.map_err(crate::error::database)?;
    Ok(())
}

/// What happened to a kept document.
pub(super) struct Settled<'a> {
    pub schema_id: i64,
    pub channel_id: i64,
    pub id: i64,
    pub import_id: Option<i64>,
    pub import_error: &'a str,
    pub archive_id: i64,
}

/// The document is settled from now on.
pub(super) async fn settle_received(
    tx: &mut Transaction<'_, Postgres>,
    settled: Settled<'_>,
) -> Result<(), Status> {
    let result = sqlx::query(
        "UPDATE e_inbox SET import_id = $4, import_error = $5, archive_id = $6, settled_at = CURRENT_TIMESTAMP
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3 AND settled_at IS NULL",
    )
    .bind(settled.schema_id).bind(settled.channel_id).bind(settled.id)
    .bind(settled.import_id).bind(settled.import_error).bind(settled.archive_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if result.rows_affected() != 1 {
        return Err(crate::error::internal("Inbox settlement lost its claim"));
    }
    Ok(())
}

/// The kept XML is still exactly what was received.
pub(super) fn verify_xml(xml: &str, digest: &str) -> Result<(), Status> {
    if crate::digest::sha256_hex(xml.as_bytes()) != digest {
        return Err(crate::error::data_loss("Invoice XML digest mismatch"));
    }
    Ok(())
}

const RECEIVED_COLUMNS: &str =
    "id, (SELECT name FROM einvoicing_channels WHERE id = e_inbox.channel_id) AS channel_name,
     provider_document_id, provider_approval, provider_updated_at, metadata, invoice_number, xml_sha256, xml_bytes,
     supplier_name, invoice_total, invoice_currency,
     (SELECT record_id FROM xml_imports WHERE xml_imports.id = import_id) AS record_id,
     (SELECT table_id FROM xml_imports WHERE xml_imports.id = import_id) AS imported_table,
     (SELECT protocol FROM einvoicing_channels WHERE id = e_inbox.channel_id) AS answer_protocol,
     (SELECT sandbox FROM einvoicing_channels WHERE id = e_inbox.channel_id) AS answer_sandbox,
     (SELECT journal FROM einvoicing_invoice_answers WHERE inbox_id = e_inbox.id) AS journal,
     import_error, fetched,
     archive_id, received_at, settled_at IS NOT NULL AS settled";

fn received_document(row: &sqlx::postgres::PgRow) -> Result<api::ReceivedDocument, Status> {
    let metadata: serde_json::Value = row.get("metadata");
    let field = |name: &str| metadata[name].as_str().unwrap_or_default().to_string();
    let received_at: jiff_sqlx::Timestamp = row.get("received_at");
    let receipt = super::received::receipt_time(&metadata);
    let provider_updated_at: Option<jiff_sqlx::Timestamp> = row.get("provider_updated_at");
    Ok(api::ReceivedDocument {
        supplier_name: row.get::<Option<String>, _>("supplier_name").unwrap_or_default(),
        total: super::received::stored_total(row.get("invoice_total"), row.get("invoice_currency")),
        id: row.get("id"),
        channel: row.get("channel_name"),
        provider_document_id: row.get("provider_document_id"),
        provider_approval: super::answers::approval(row)?.into(),
        provider_updated_at: provider_updated_at.map(|at| at.to_jiff().to_string()).unwrap_or_default(),
        document_id: row.get::<Option<String>, _>("invoice_number").unwrap_or_default(),
        document_type_id: field("documentTypeId"),
        process_id: field("processId"),
        sender_participant_id: field("senderParticipantId"),
        receiver_participant_id: field("receiverParticipantId"),
        xml_sha256: row.get("xml_sha256"),
        xml_bytes: row.get::<Option<i64>, _>("xml_bytes").unwrap_or_default(),
        archive_id: row.get("archive_id"),
        received_at: receipt.unwrap_or_else(|| received_at.to_jiff()).to_string(),
        answer_summary: super::answers::summary(row, receipt)?,
        settled: row.get("settled"),
        record_id: row.get("record_id"),
        import_error: row.get("import_error"),
        unfilled_links: Vec::new(),
        warnings: super::received::provider_warnings(&metadata),
        not_fetched: !row.get::<bool, _>("fetched"),
        // Kept beside the row, see received_list::complete.
        kind: Default::default(),
        issue_date: String::new(),
        due_date: String::new(),
        ibans: Vec::new(),
        copies: Vec::new(),
        checklist: None,
    })
}

/// An open list and an open checklist read again without Refresh.
pub(super) async fn announce_received(connection: &mut PgConnection, schema: i64) -> Result<(), Status> {
    let table = crate::catalog::repo::tables::id_in_schema(&mut *connection, schema, super::RECEIVED_TABLE)
        .await.map_err(crate::error::database)?;
    sqlx::query("SELECT public.notify_record_change($1, 0) WHERE $1 IS NOT NULL")
        .bind(table).execute(connection).await.map_err(crate::error::database)?;
    Ok(())
}

// A deleted invoice keeps its import history. Check all ids for a table
// together, even on a full page of receipts.
async fn current_documents(
    connection: &mut PgConnection,
    rows: &[sqlx::postgres::PgRow],
) -> Result<Vec<api::ReceivedDocument>, Status> {
    let mut documents = Vec::with_capacity(rows.len());
    let mut groups = BTreeMap::<i64, Vec<(usize, i64)>>::new();
    for row in rows {
        let document = received_document(row)?;
        if let Some(record) = document.record_id {
            groups.entry(row.get("imported_table")).or_default().push((documents.len(), record));
        }
        documents.push(document);
    }
    for (table, group) in groups {
        let source = table_source::load(&mut *connection, table).await?;
        let ids = group.iter().map(|(_, id)| *id).collect::<Vec<_>>();
        let live = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE id = ANY($1) AND NOT deleted AND {}",
            source.physical_relation(), source.scope_predicate(),
        ))).bind(ids).fetch_all(&mut *connection).await.map_err(crate::error::database)?;
        for (index, record) in group {
            if !live.contains(&record) {
                documents[index].record_id = None;
                documents[index].unfilled_links.clear();
            }
        }
    }
    super::received_list::complete(connection, &mut documents).await?;
    Ok(documents)
}

/// Only disclose missing links and related records the current reader can see.
pub(super) async fn report_links(
    db: &DatabaseContext,
    role: &str,
    documents: &mut [api::ReceivedDocument],
) -> Result<(), Status> {
    use crate::modules::xml;
    let ids = documents.iter().filter(|doc| doc.record_id.is_some()).map(|doc| doc.id).collect::<Vec<_>>();
    if ids.is_empty() {
        return Ok(());
    }
    type Report = (i64, i64, i64, sqlx::types::Json<Vec<xml::UnfilledLink>>, bool);
    let mut reports = sqlx::query_as::<_, Report>(
        "SELECT inbox.id, kept.table_id, kept.record_id, kept.unfilled_links, inbox.supplier_name IS NULL
         FROM e_inbox inbox JOIN xml_imports kept ON kept.id = inbox.import_id
         WHERE inbox.id = ANY($1) AND kept.record_id IS NOT NULL",
    ).bind(ids).fetch_all(db.pool()).await.map_err(crate::error::database)?;
    xml::restrict_links(db.pool(), role, reports.iter_mut().map(|(_, _, _, links, _)| &mut links.0).collect()).await?;
    let mut groups = BTreeMap::<i64, Vec<(usize, i64, bool)>>::new();
    for (id, table, record, links, needs_header) in reports {
        if let Some((index, document)) = documents.iter_mut().enumerate()
            .find(|(_, doc)| doc.id == id && doc.record_id == Some(record))
        {
            document.unfilled_links = links.0.into_iter().map(xml::UnfilledLink::into_proto).collect();
            groups.entry(table).or_default().push((index, record, needs_header));
        }
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    for (table, group) in groups {
        let older = group.iter().filter_map(|&(_, record, needs_header)| needs_header.then_some(record)).collect::<Vec<_>>();
        let headers = super::received::imported_headers(&mut tx, role, table, &older).await?;
        let ids = group.iter().map(|(_, id, _)| *id).collect::<Vec<_>>();
        let modules = crate::capabilities::for_table_on(&mut tx, table).await?;
        let mut warnings = modules.record_warnings(&mut tx, role, table, &ids).await?;
        for (index, record, needs_header) in group {
            if needs_header && let Some((name, total)) = headers.get(&record) {
                // The name read from the original is already right.
                if documents[index].supplier_name.is_empty() {
                    documents[index].supplier_name.clone_from(name);
                }
                documents[index].total.clone_from(total);
            }
            for warning in warnings.remove(&record).unwrap_or_default() {
                if !documents[index].warnings.contains(&warning) {
                    documents[index].warnings.push(warning);
                }
            }
        }
    }
    tx.rollback().await.map_err(crate::error::database)
}

/// The same summary on settlement as on a list read.
pub(super) async fn received_summary(
    connection: &mut PgConnection,
    channel: &Channel,
    id: i64,
) -> Result<api::ReceivedDocument, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RECEIVED_COLUMNS} FROM e_inbox WHERE channel_id = $1 AND id = $2"
    )))
    .bind(channel.id)
    .bind(id)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(current_documents(connection, &[row]).await?.remove(0))
}

/// The chosen documents, newest first.
pub(super) async fn received_documents(
    connection: &mut PgConnection,
    ids: &[i64],
) -> Result<Vec<api::ReceivedDocument>, Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RECEIVED_COLUMNS} FROM e_inbox WHERE id = ANY($1) ORDER BY id DESC"
    )))
    .bind(ids).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    current_documents(connection, &rows).await
}

/// One received document and its XML.
pub(crate) async fn received_with_xml(
    connection: &mut PgConnection,
    channel: &Channel,
    id: i64,
) -> Result<Option<api::GetReceivedDocumentResponse>, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RECEIVED_COLUMNS}, xml FROM e_inbox WHERE channel_id = $1 AND id = $2"
    )))
    .bind(channel.id)
    .bind(id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let Some(row) = row else { return Ok(None) };
    let document = current_documents(connection, std::slice::from_ref(&row)).await?.remove(0);
    let xml: String = row.get("xml");
    verify_xml(&xml, &document.xml_sha256)?;
    let evidence_json = if channel.protocol == Protocol::Ipostar {
        row.get::<serde_json::Value, _>("metadata").get("evidence")
            .filter(|evidence| evidence.is_object()).map(ToString::to_string).unwrap_or_default()
    } else {
        String::new()
    };
    Ok(Some(api::GetReceivedDocumentResponse { document: Some(document), xml, evidence_json }))
}
