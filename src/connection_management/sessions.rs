use common::proto::komp_ac::connection_management::{ClientInfo, ClientKind, SessionCredentials};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

use crate::auth::{audit::{self, AuthEvent, AuthEventRecord}, jwt};
use super::policy::Policy;

pub fn now() -> i64 { time::OffsetDateTime::now_utc().unix_timestamp() }
fn internal(error: impl std::fmt::Display) -> Status { crate::error::internal(error) }

pub async fn server_id(pool: &PgPool) -> Result<Uuid, Status> {
    sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton")
        .fetch_one(pool).await.map_err(internal)
}

pub fn token_hash(token: &str) -> Result<Vec<u8>, Status> {
    if token.len() != 64 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(Status::unauthenticated("Session credential is invalid"));
    }
    Ok(Sha256::digest(token.as_bytes()).to_vec())
}

fn secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

pub fn validate_client(client: &ClientInfo) -> Result<Uuid, Status> {
    let installation = Uuid::parse_str(&client.installation_id)
        .map_err(|_| Status::invalid_argument("Invalid client installation identity"))?;
    if installation.is_nil() || client.device_label.trim().is_empty() || client.device_label.len() > 120
        || client.device_label.chars().any(char::is_control) || client.version.len() > 64
        || !matches!(ClientKind::try_from(client.kind), Ok(ClientKind::Desktop | ClientKind::Tui | ClientKind::Web)) {
        return Err(Status::invalid_argument("Invalid client session details"));
    }
    Ok(installation)
}

pub async fn issue(pool: &PgPool, user: Uuid, epoch: i32, client: Option<ClientInfo>) -> Result<SessionCredentials, Status> {
    let mut connection = pool.acquire().await.map_err(internal)?;
    issue_on(&mut connection, user, epoch, client).await
}

pub(crate) async fn issue_on(connection: &mut sqlx::PgConnection, user: Uuid, epoch: i32, client: Option<ClientInfo>) -> Result<SessionCredentials, Status> {
    let policy = Policy::from_env()?;
    let client = client.unwrap_or(ClientInfo {
        installation_id: Uuid::new_v4().to_string(), device_label: "Web session".into(),
        kind: ClientKind::Web as i32, version: String::new(), remember: false, trusted_device_token: String::new(),
    });
    let installation = validate_client(&client)?;
    if client.remember && !policy.allow_remember {
        return Err(Status::permission_denied("This server does not allow remembered devices; turn off Remember verification"));
    }
    let server: Uuid = sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton")
        .fetch_one(&mut *connection).await.map_err(internal)?;
    let id = Uuid::new_v4();
    let refresh = secret();
    let created = now();
    let security = crate::auth::totp::preferences::get(connection, user).await?;
    let expires = created + i64::from(security.session_duration_seconds).min(policy.session_seconds);
    let idle = i64::from(security.idle_timeout_seconds).min(policy.idle_seconds);
    let mut credentials = credentials(user, epoch, id, server, refresh.clone(), expires, policy.access_seconds)?;
    credentials.idle_timeout_seconds = idle as u32;
    credentials.idle_expires_at_unix_seconds = created + idle;
    let inserted = sqlx::query(
        "INSERT INTO connection_sessions
         (id, user_id, server_id, epoch, installation_id, device_label, client_kind, client_version,
          refresh_hash, created_at, last_activity_at, expires_at, idle_seconds)
         SELECT $1, id, $3, token_epoch, $5, $6, $7, $8, $9, $10, $10, $11, $12
         FROM users WHERE id = $2 AND token_epoch = $4")
        .bind(id).bind(user).bind(server).bind(epoch).bind(installation).bind(client.device_label.trim())
        .bind(client.kind).bind(&client.version).bind(token_hash(&refresh)?).bind(created).bind(expires)
        .bind(idle).execute(connection).await.map_err(internal)?;
    if inserted.rows_affected() != 1 { return Err(Status::unauthenticated("Account changed; sign in again")); }
    Ok(credentials)
}

fn credentials(user: Uuid, epoch: i32, id: Uuid, server: Uuid, refresh: String, expires: i64, access_seconds: i64) -> Result<SessionCredentials, Status> {
    let access_expires = (now() + access_seconds).min(expires);
    let access_token = jwt::generate_token(user, epoch, id, server, access_expires).map_err(internal)?;
    Ok(SessionCredentials {
        session_id: id.to_string(), server_id: server.to_string(), access_token, refresh_token: refresh,
        access_expires_at_unix_seconds: access_expires, session_expires_at_unix_seconds: expires,
        ..Default::default()
    })
}

pub async fn ensure_live(pool: &PgPool, claims: &jwt::SessionClaims) -> Result<(), Status> {
    let live: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM connection_sessions s JOIN server_identity i ON i.singleton
         WHERE s.id = $1 AND s.user_id = $2 AND s.server_id = i.instance_id AND s.server_id = $3
           AND s.epoch = $5 AND s.revoked_at IS NULL AND s.expires_at > $4 AND s.last_activity_at + s.idle_seconds > $4)")
        .bind(claims.sid).bind(claims.claims.sub).bind(claims.aud).bind(now()).bind(claims.claims.epoch)
        .fetch_one(pool).await.map_err(internal)?;
    if !live { return Err(Status::unauthenticated("Session expired or revoked; sign in again")); }
    Ok(())
}

pub async fn refresh(pool: &PgPool, id: Uuid, server: Uuid, token: &str) -> Result<SessionCredentials, Status> {
    let hash = token_hash(token)?;
    if server != server_id(pool).await? { return Err(Status::unauthenticated("Server identity changed")); }
    let mut tx = pool.begin().await.map_err(internal)?;
    let row = sqlx::query_as::<_, (Uuid, i32, Vec<u8>, i64, i64, i64, Option<i64>, Uuid)>(
        "SELECT user_id, epoch, refresh_hash, expires_at, last_activity_at, idle_seconds, revoked_at, server_id
         FROM connection_sessions WHERE id = $1 FOR UPDATE")
        .bind(id).fetch_optional(&mut *tx).await.map_err(internal)?
        .ok_or_else(|| Status::unauthenticated("Session expired or revoked; sign in again"))?;
    let (user, epoch, current, expires, activity, idle, revoked, stored_server) = row;
    if current != hash {
        let consumed: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM connection_refresh_history WHERE session_id = $1 AND token_hash = $2)")
            .bind(id).bind(&hash).fetch_one(&mut *tx).await.map_err(internal)?;
        if consumed {
            sqlx::query("UPDATE connection_sessions SET revoked_at = $2 WHERE id = $1")
                .bind(id).bind(now()).execute(&mut *tx).await.map_err(internal)?;
            tx.commit().await.map_err(internal)?;
            audit::record(pool, AuthEvent::SessionRefreshRejected, false,
                AuthEventRecord::new().subject_user(user, "").detail("Consumed refresh credential reused; session revoked")).await;
        }
        return Err(Status::unauthenticated("Session credential is invalid; sign in again"));
    }
    let current_epoch: Option<i32> = sqlx::query_scalar("SELECT token_epoch FROM users WHERE id = $1")
        .bind(user).fetch_optional(&mut *tx).await.map_err(internal)?;
    if revoked.is_some() || expires <= now() || activity + idle <= now() || stored_server != server || current_epoch != Some(epoch) {
        return Err(Status::unauthenticated("Session expired or revoked; sign in again"));
    }
    let next = secret();
    let mut response = credentials(user, epoch, id, server, next.clone(), expires, Policy::from_env()?.access_seconds)?;
    response.idle_timeout_seconds = idle as u32;
    response.idle_expires_at_unix_seconds = activity + idle;
    sqlx::query("INSERT INTO connection_refresh_history (token_hash, session_id) VALUES ($1, $2)")
        .bind(hash).bind(id).execute(&mut *tx).await.map_err(internal)?;
    sqlx::query("UPDATE connection_sessions SET refresh_hash = $2 WHERE id = $1")
        .bind(id).bind(token_hash(&next)?).execute(&mut *tx).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(response)
}

pub async fn revoke(pool: &PgPool, id: Uuid, user: Uuid) -> Result<(), Status> {
    sqlx::query("UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $3) WHERE id = $1 AND user_id = $2")
        .bind(id).bind(user).bind(now()).execute(pool).await.map_err(internal)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refresh_secrets_are_bounded_and_not_stored_verbatim() {
        let value = secret();
        let hash = token_hash(&value).unwrap();
        assert_eq!(hash.len(), 32);
        assert_ne!(hash, value.as_bytes());
        for invalid in ["", "secret", &"x".repeat(64), &"a".repeat(65)] {
            assert!(token_hash(invalid).is_err());
        }
    }
    #[test]
    fn session_device_metadata_is_validated_at_the_boundary() {
        let mut client = ClientInfo { installation_id: Uuid::new_v4().to_string(), device_label: "Laptop".into(), kind: ClientKind::Desktop as i32, version: "1".into(), remember: true, ..Default::default() };
        assert!(validate_client(&client).is_ok());
        client.kind = 99;
        assert!(validate_client(&client).is_err());
        client.kind = ClientKind::Desktop as i32;
        client.device_label = "secret\\nforged".replace("\\n", "\n");
        assert!(validate_client(&client).is_err());
    }
}
