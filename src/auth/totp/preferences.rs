use super::crypto;
use crate::connection_management::sessions;
use common::proto::komp_ac::{
    auth::{SecuritySettings, SetSecuritySettingsRequest},
    connection_management::ClientInfo,
};
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

pub struct Limits {
    pub idle: u32,
    pub session: u32,
    pub remember: u32,
}
impl Limits {
    pub fn load() -> Result<Self, Status> {
        fn limit(name: &str, default: u32, low: u32, high: u32) -> Result<u32, Status> {
            let value = std::env::var(name)
                .ok()
                .map(|v| v.parse::<u32>())
                .transpose()
                .map_err(|_| Status::failed_precondition("Invalid server security policy"))?
                .unwrap_or(default);
            if !(low..=high).contains(&value) {
                return Err(Status::failed_precondition(
                    "Invalid server security policy",
                ));
            }
            Ok(value)
        }
        Ok(Self {
            idle: limit("ERP_SECURITY_MAX_IDLE_SECS", 3600, 300, 86400)?,
            session: limit("ERP_SECURITY_MAX_SESSION_SECS", 86400, 3600, 86400)?,
            remember: limit("ERP_SECURITY_MAX_REMEMBER_SECS", 2592000, 0, 2592000)?,
        })
    }
    pub fn validate(&self, request: &SetSecuritySettingsRequest) -> Result<(), Status> {
        if !(300..=self.idle).contains(&request.idle_timeout_seconds)
            || !(3600..=self.session).contains(&request.session_duration_seconds)
            || request.idle_timeout_seconds > request.session_duration_seconds
            || request.remember_device_seconds > self.remember
        {
            return Err(Status::invalid_argument(
                "Security durations exceed the allowed limits; idle timeout must be at least five minutes and session duration at least one hour",
            ));
        }
        Ok(())
    }
}
pub async fn get(connection: &mut PgConnection, user: Uuid) -> Result<SecuritySettings, Status> {
    let limits = Limits::load()?;
    let values: Option<(i32, i32, i32)> = sqlx::query_as("SELECT idle_seconds, session_seconds, remember_seconds FROM auth_security_preferences WHERE user_id = $1")
        .bind(user).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(user)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let max_remember = match crate::auth::rbac::kind_of(&role) {
        crate::auth::rbac::RoleKind::Structural => limits.remember.min(43200),
        crate::auth::rbac::RoleKind::Data => limits.remember,
    };
    let max_remember = if crate::connection_management::policy::Policy::from_env()?.allow_remember {
        max_remember
    } else {
        0
    };
    let (idle, session, remember) = values.unwrap_or((1800, 43200, 604800));
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM auth_trusted_devices d
         JOIN users u ON u.id = d.user_id AND u.token_epoch = d.epoch
         JOIN server_identity i ON i.singleton AND i.instance_id = d.server_id
         WHERE d.user_id = $1 AND d.expires_at > $2 AND d.created_at + $3 > $2")
        .bind(user).bind(sessions::now()).bind(i64::from((remember.max(0) as u32).min(max_remember))).fetch_one(connection).await.map_err(crate::error::internal)?;
    let session = (session.max(3600) as u32).min(limits.session);
    Ok(SecuritySettings {
        idle_timeout_seconds: (idle.max(300) as u32).min(limits.idle).min(session),
        session_duration_seconds: session,
        remember_device_seconds: (remember.max(0) as u32).min(max_remember),
        max_idle_timeout_seconds: limits.idle,
        max_session_duration_seconds: limits.session,
        max_remember_device_seconds: max_remember,
        trusted_devices: count as u32,
    })
}
pub async fn trusted(
    connection: &mut PgConnection,
    user: Uuid,
    epoch: i32,
    client: Option<&ClientInfo>,
) -> Result<bool, Status> {
    let Some(client) = client else {
        return Ok(false);
    };
    if !client.remember || client.trusted_device_token.is_empty() {
        return Ok(false);
    }
    let Ok(hash) = crypto::token_hash(&client.trusted_device_token) else {
        return Ok(false);
    };
    let installation = sessions::validate_client(client)?;
    let settings = get(connection, user).await?;
    if settings.remember_device_seconds == 0 {
        return Ok(false);
    }
    let valid: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM auth_trusted_devices d
             JOIN server_identity i ON i.singleton AND d.server_id = i.instance_id
             WHERE d.token_hash = $1 AND d.user_id = $2 AND d.epoch = $3
                 AND d.installation_id = $4 AND d.expires_at > $5 AND d.created_at + $6 > $5)")
        .bind(hash).bind(user).bind(epoch).bind(installation).bind(sessions::now()).bind(i64::from(settings.remember_device_seconds)).fetch_one(connection).await.map_err(crate::error::internal)?;
    Ok(valid)
}
pub async fn issue_trust(
    connection: &mut PgConnection,
    user: Uuid,
    epoch: i32,
    client: Option<&ClientInfo>,
) -> Result<Option<(String, i64)>, Status> {
    let Some(client) = client.filter(|c| c.remember) else {
        return Ok(None);
    };
    let settings = get(connection, user).await?;
    if settings.remember_device_seconds == 0 {
        return Ok(None);
    }
    let installation = sessions::validate_client(client)?;
    let server: Uuid =
        sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton")
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM auth_trusted_devices WHERE user_id = $1 AND (installation_id = $2 OR expires_at <= $3)").bind(user).bind(installation).bind(sessions::now()).execute(&mut *connection).await.map_err(crate::error::internal)?;
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM auth_trusted_devices WHERE user_id = $1")
            .bind(user)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    if count >= 20 {
        return Err(Status::resource_exhausted(
            "Too many remembered devices; forget devices in Security settings",
        ));
    }
    let token = crypto::token()?;
    let expires = sessions::now() + i64::from(settings.remember_device_seconds);
    sqlx::query(
        "INSERT INTO auth_trusted_devices
         (token_hash, user_id, server_id, epoch, installation_id, device_label, created_at, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
        .bind(crypto::token_hash(&token)?).bind(user).bind(server).bind(epoch).bind(installation).bind(&client.device_label).bind(sessions::now()).bind(expires).execute(connection).await.map_err(crate::error::internal)?;
    Ok(Some((token, expires)))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn durations_must_be_finite_and_fit_the_server_policy() {
        let limits = Limits {
            idle: 3600,
            session: 86400,
            remember: 604800,
        };
        let mut request = SetSecuritySettingsRequest {
            idle_timeout_seconds: 1800,
            session_duration_seconds: 43200,
            remember_device_seconds: 604800,
            ..Default::default()
        };
        assert!(limits.validate(&request).is_ok());
        request.remember_device_seconds += 1;
        assert!(limits.validate(&request).is_err());
        request.remember_device_seconds = 0;
        assert!(limits.validate(&request).is_ok());
        request.idle_timeout_seconds = 0;
        assert!(limits.validate(&request).is_err());
    }
}
