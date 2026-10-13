//! Formats, channels and deliveries in the database.

use std::collections::BTreeMap;

use common::proto::komp_ac::einvoicing as api;
use sqlx::{PgConnection, Row};
use tonic::Status;

use super::format::{Format, Severity};
use super::{channel_not_found, format_not_found, invalid_channel};

pub(crate) async fn save_format(
    connection: &mut PgConnection,
    format: &Format,
) -> Result<(), Status> {
    let namespaces = serde_json::to_value(&format.namespaces).map_err(crate::error::internal)?;
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO einvoicing_formats (name, description, root_element, namespaces, deadline_path, deadline_days)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT ((lower(name))) DO UPDATE SET
             name = EXCLUDED.name, description = EXCLUDED.description,
             root_element = EXCLUDED.root_element, namespaces = EXCLUDED.namespaces,
             deadline_path = EXCLUDED.deadline_path, deadline_days = EXCLUDED.deadline_days,
             updated_at = CURRENT_TIMESTAMP
         RETURNING id",
    )
    .bind(&format.name)
    .bind(&format.description)
    .bind(format.root.to_string())
    .bind(namespaces)
    .bind(&format.deadline_path)
    .bind(format.deadline_days)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM einvoicing_rules WHERE format_id = $1")
        .bind(id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    for (ordinal, rule) in format.rules.iter().enumerate() {
        sqlx::query(
            "INSERT INTO einvoicing_rules (format_id, ordinal, path, required, allowed_values, severity, message)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(id)
        .bind(ordinal as i32)
        .bind(&rule.path)
        .bind(rule.required)
        .bind(&rule.allowed_values)
        .bind(rule.severity.as_str())
        .bind(&rule.message)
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
    let row = sqlx::query(
        "SELECT id, name, description, root_element, namespaces, deadline_path, deadline_days
         FROM einvoicing_formats WHERE lower(name) = lower($1)",
    )
    .bind(name.trim())
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| format_not_found(name))?;
    let id: i64 = row.get("id");
    let namespaces: Vec<(String, String)> =
        serde_json::from_value(row.get("namespaces")).map_err(crate::error::internal)?;
    let rules = sqlx::query(
        "SELECT path, required, allowed_values, severity, message
         FROM einvoicing_rules WHERE format_id = $1 ORDER BY ordinal",
    )
    .bind(id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|rule| {
        Ok(api::Rule {
            path: rule.get("path"),
            required: rule.get("required"),
            allowed_values: rule.get("allowed_values"),
            severity: Severity::parse(rule.get("severity"))?.to_proto() as i32,
            message: rule.get("message"),
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;
    let format = Format::from_proto(&api::Format {
        name: row.get("name"),
        description: row.get("description"),
        root_element: row.get("root_element"),
        namespaces: namespaces
            .into_iter()
            .map(|(prefix, uri)| api::Namespace { prefix, uri })
            .collect(),
        rules,
        deadline_path: row.get("deadline_path"),
        deadline_days: row.get("deadline_days"),
    })?;
    Ok((id, format))
}

pub(crate) async fn format_names(connection: &mut PgConnection) -> Result<Vec<String>, Status> {
    sqlx::query_scalar("SELECT name FROM einvoicing_formats ORDER BY lower(name)")
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)
}

pub(crate) async fn delete_format(connection: &mut PgConnection, name: &str) -> Result<(), Status> {
    let deleted = sqlx::query("DELETE FROM einvoicing_formats WHERE lower(name) = lower($1)")
        .bind(name.trim())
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

/// A channel as stored. Header values are secrets.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Channel {
    pub id: i64,
    pub name: String,
    pub format: String,
    pub mapping: String,
    pub endpoint: String,
    pub headers: BTreeMap<String, String>,
}

impl Channel {
    /// Header values are left out; clients only see which headers are set.
    pub(crate) fn to_proto(&self, profile: &str) -> api::Channel {
        api::Channel {
            profile_name: profile.to_string(),
            name: self.name.clone(),
            format: self.format.clone(),
            mapping: self.mapping.clone(),
            endpoint: self.endpoint.clone(),
            headers: self
                .headers
                .keys()
                .map(|name| (name.clone(), String::new()))
                .collect(),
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

/// Creates or replaces a channel. A header sent with an empty value keeps
/// its stored value, so clients never need to read secrets back.
pub(crate) async fn save_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    channel: &api::Channel,
) -> Result<(), Status> {
    let name = channel.name.trim();
    if name.is_empty() {
        return Err(invalid_channel("the channel has no name"));
    }
    let endpoint = channel.endpoint.trim();
    validate_endpoint(endpoint)?;
    let (format_id, _) = load_format(&mut *connection, &channel.format).await?;
    let mapping_id: i64 = sqlx::query_scalar(
        "SELECT id FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2)",
    )
    .bind(schema_id)
    .bind(channel.mapping.trim())
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c84d1f7a2b63",
            &[("v0", channel.mapping.clone())],
        )
    })?;
    let stored = find_channel(&mut *connection, schema_id, name)
        .await?
        .map(|channel| channel.headers)
        .unwrap_or_default();
    let mut headers = BTreeMap::new();
    for (header, value) in &channel.headers {
        let header = header.trim().to_ascii_lowercase();
        reqwest::header::HeaderName::from_bytes(header.as_bytes())
            .map_err(|_| invalid_channel(format!("'{header}' is not a valid header name")))?;
        let value = if value.is_empty() {
            stored.get(&header).cloned().unwrap_or_default()
        } else {
            reqwest::header::HeaderValue::from_str(value).map_err(|_| {
                invalid_channel(format!("the value of header '{header}' is not valid"))
            })?;
            value.clone()
        };
        headers.insert(header, value);
    }
    sqlx::query(
        "INSERT INTO einvoicing_channels (schema_id, name, format_id, mapping_id, endpoint, headers)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (schema_id, (lower(name))) DO UPDATE SET
             name = EXCLUDED.name, format_id = EXCLUDED.format_id, mapping_id = EXCLUDED.mapping_id,
             endpoint = EXCLUDED.endpoint, headers = EXCLUDED.headers, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(schema_id)
    .bind(name)
    .bind(format_id)
    .bind(mapping_id)
    .bind(endpoint)
    .bind(serde_json::to_value(&headers).map_err(crate::error::internal)?)
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

const CHANNEL_SELECT: &str = "SELECT channel.id, channel.name, format.name AS format, mapping.name AS mapping,
            channel.endpoint, channel.headers
     FROM einvoicing_channels channel
     JOIN einvoicing_formats format ON format.id = channel.format_id
     JOIN xml_mappings mapping ON mapping.id = channel.mapping_id";

fn channel(row: sqlx::postgres::PgRow) -> Result<Channel, Status> {
    Ok(Channel {
        id: row.get("id"),
        name: row.get("name"),
        format: row.get("format"),
        mapping: row.get("mapping"),
        endpoint: row.get("endpoint"),
        headers: serde_json::from_value(row.get("headers")).map_err(crate::error::internal)?,
    })
}

async fn find_channel(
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

pub(crate) async fn delete_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<(), Status> {
    let deleted = sqlx::query(
        "DELETE FROM einvoicing_channels WHERE schema_id = $1 AND lower(name) = lower($2)",
    )
    .bind(schema_id)
    .bind(name.trim())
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
    Accepted,
    Rejected,
    Failed,
}

impl DeliveryStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
        }
    }

    fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "accepted" => Ok(Self::Accepted),
            "rejected" => Ok(Self::Rejected),
            "failed" => Ok(Self::Failed),
            other => Err(crate::error::internal(format!("unknown delivery status '{other}'"))),
        }
    }

    fn to_proto(self) -> api::DeliveryStatus {
        match self {
            Self::Accepted => api::DeliveryStatus::Accepted,
            Self::Rejected => api::DeliveryStatus::Rejected,
            Self::Failed => api::DeliveryStatus::Failed,
        }
    }
}

pub(crate) struct NewDelivery<'a> {
    pub channel_id: i64,
    pub record_id: i64,
    pub status: DeliveryStatus,
    pub http_status: i32,
    pub response: &'a str,
    pub document_sha256: &'a str,
}

pub(crate) async fn record_delivery(
    connection: &mut PgConnection,
    delivery: NewDelivery<'_>,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "INSERT INTO einvoicing_deliveries (channel_id, record_id, status, http_status, response, document_sha256)
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
    )
    .bind(delivery.channel_id)
    .bind(delivery.record_id)
    .bind(delivery.status.as_str())
    .bind(delivery.http_status)
    .bind(delivery.response)
    .bind(delivery.document_sha256)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) async fn already_sent(
    connection: &mut PgConnection,
    channel_id: i64,
    record_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM einvoicing_deliveries WHERE channel_id = $1 AND record_id = $2 AND status = 'accepted')",
    )
    .bind(channel_id)
    .bind(record_id)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) async fn deliveries(
    connection: &mut PgConnection,
    channel: &Channel,
    record_id: Option<i64>,
) -> Result<Vec<api::Delivery>, Status> {
    let rows = sqlx::query(
        "SELECT id, record_id, status, http_status, response, document_sha256, created_at
         FROM einvoicing_deliveries
         WHERE channel_id = $1 AND ($2::BIGINT IS NULL OR record_id = $2)
         ORDER BY id DESC",
    )
    .bind(channel.id)
    .bind(record_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            let created_at: jiff_sqlx::Timestamp = row.get("created_at");
            Ok(api::Delivery {
                id: row.get("id"),
                channel: channel.name.clone(),
                record_id: row.get("record_id"),
                status: DeliveryStatus::parse(row.get("status"))?.to_proto() as i32,
                http_status: row.get("http_status"),
                response: row.get("response"),
                document_sha256: row.get("document_sha256"),
                created_at: created_at.to_jiff().to_string(),
            })
        })
        .collect()
}
