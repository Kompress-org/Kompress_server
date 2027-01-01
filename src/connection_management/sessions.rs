use common::proto::kompress::connection_management::{ClientInfo, ClientKind, SessionCredentials};
use jiff_sqlx::ToSqlx;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

use super::policy::{ACCESS_SECONDS, Policy};
use crate::auth::{
    audit::{self, AuthEvent, AuthEventRecord},
    jwt,
};

pub fn now() -> jiff::Timestamp {
    jiff::Timestamp::now()
}

pub(crate) fn after(seconds: i64) -> Result<jiff::Timestamp, Status> {
    now()
        .checked_add(jiff::SignedDuration::from_secs(seconds))
        .map_err(internal)
}
fn internal(error: impl std::fmt::Display) -> Status {
    crate::error::internal(error)
}

pub async fn server_id(pool: &PgPool) -> Result<Uuid, Status> {
    sqlx::query_scalar!("SELECT instance_id FROM server_identity WHERE singleton")
        .fetch_one(pool)
        .await
        .map_err(internal)
}

pub fn token_hash(token: &str) -> Result<Vec<u8>, Status> {
    if token.len() != 64 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-ce411ebb5607",
        ));
    }
    Ok(Sha256::digest(token.as_bytes()).to_vec())
}

fn secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

pub fn validate_client(client: &ClientInfo) -> Result<Uuid, Status> {
    let installation = Uuid::parse_str(&client.installation_id)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-d6ed3801d592"))?;
    if installation.is_nil()
        || client.device_label.trim().is_empty()
        || client.device_label.len() > 120
        || client.device_label.chars().any(char::is_control)
        || client.version.len() > 64
        || !matches!(
            ClientKind::try_from(client.kind),
            Ok(ClientKind::Desktop | ClientKind::Tui | ClientKind::Web)
        )
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-1532012fdcf8",
        ));
    }
    Ok(installation)
}

pub async fn issue(
    pool: &PgPool,
    user: Uuid,
    epoch: i32,
    client: Option<ClientInfo>,
) -> Result<SessionCredentials, Status> {
    let mut connection = pool.acquire().await.map_err(internal)?;
    issue_on(&mut connection, user, epoch, client).await
}

pub(crate) async fn issue_on(
    connection: &mut sqlx::PgConnection,
    user: Uuid,
    epoch: i32,
    client: Option<ClientInfo>,
) -> Result<SessionCredentials, Status> {
    let policy = Policy::load_for(connection, user).await?;
    let client = client.unwrap_or(ClientInfo {
        installation_id: Uuid::new_v4().to_string(),
        device_label: "Web session".into(),
        kind: ClientKind::Web as i32,
        version: String::new(),
        remember: false,
    });
    let installation = validate_client(&client)?;
    if client.remember && !policy.allow_persistent {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-55ee5bb3e766",
        ));
    }
    let server: Uuid =
        sqlx::query_scalar!("SELECT instance_id FROM server_identity WHERE singleton")
            .fetch_one(&mut *connection)
            .await
            .map_err(internal)?;
    let id = Uuid::new_v4();
    let refresh = secret();
    let created = now();
    let expires = policy.deadline(created, created)?;
    let idle = policy.idle.map(i64::from);
    let mut credentials = credentials(
        user,
        epoch,
        id,
        server,
        refresh.clone(),
        expires,
        ACCESS_SECONDS,
    )?;
    credentials.idle_timeout_seconds = policy.idle;
    credentials.idle_expires_at = policy.idle_deadline(created)?.map(|time| time.to_string());
    credentials.persistent = client.remember;
    credentials.requires_security_setup = true;
    let inserted = sqlx::query!(
        "INSERT INTO connection_sessions
         (id, user_id, server_id, epoch, installation_id, device_label, client_kind, client_version,
          refresh_hash, created_at, last_activity_at, expires_at, idle_seconds, last_refresh_at, persistent)
         SELECT $1, id, $3, token_epoch, $5, $6, $7, $8, $9, $10, $10, $11, $12, $10, $13
         FROM users WHERE id = $2 AND token_epoch = $4",
        id, user, server, epoch, installation, client.device_label.trim(),
        client.kind, &client.version, token_hash(&refresh)?, created.to_sqlx() as _, expires.to_sqlx() as _,
        idle, client.remember).execute(connection).await.map_err(internal)?;
    if inserted.rows_affected() != 1 {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-47aac78f78ca",
        ));
    }
    Ok(credentials)
}

fn credentials(
    user: Uuid,
    epoch: i32,
    id: Uuid,
    server: Uuid,
    refresh: String,
    expires: jiff::Timestamp,
    access_seconds: i64,
) -> Result<SessionCredentials, Status> {
    let access_expires = after(access_seconds)?.min(expires);
    let access_token = jwt::generate_token(user, epoch, id, server, access_expires.as_second())
        .map_err(internal)?;
    Ok(SessionCredentials {
        session_id: id.to_string(),
        server_id: server.to_string(),
        access_token,
        refresh_token: refresh,
        access_expires_at: access_expires.to_string(),
        session_expires_at: expires.to_string(),
        ..Default::default()
    })
}

struct Session {
    user_id: Uuid,
    epoch: i32,
    refresh_hash: Vec<u8>,
    created_at: jiff_sqlx::Timestamp,
    last_refresh_at: jiff_sqlx::Timestamp,
    last_activity_at: jiff_sqlx::Timestamp,
    expires_at: jiff_sqlx::Timestamp,
    revoked_at: Option<jiff_sqlx::Timestamp>,
    server_id: Uuid,
    persistent: bool,
}
impl Session {
    fn live(&self, policy: Policy) -> Result<bool, Status> {
        Ok(self.revoked_at.is_none()
            && self.expires_at.to_jiff() > now()
            && policy.deadline(self.created_at.to_jiff(), self.last_refresh_at.to_jiff())? > now()
            && policy
                .idle_deadline(self.last_activity_at.to_jiff())?
                .is_none_or(|deadline| deadline > now())
            && (!self.persistent || policy.allow_persistent))
    }
}

pub async fn requires_security_setup(
    connection: &mut sqlx::PgConnection,
    user: Uuid,
    session: Uuid,
    epoch: i32,
) -> Result<bool, Status> {
    let settings = crate::auth::security_policy::settings_on(
        connection,
        Some(crate::ssh_auth::flows::Binding {
            user,
            session,
            epoch,
        }),
        false,
    )
    .await?;
    Ok(!settings.login_satisfied)
}

pub(crate) async fn authenticated_on(
    connection: &mut sqlx::PgConnection,
    user: Uuid,
    epoch: i32,
    credentials: &mut SessionCredentials,
    ssh_key: Option<Uuid>,
) -> Result<(), Status> {
    let id = Uuid::parse_str(&credentials.session_id).map_err(internal)?;
    sqlx::query!("UPDATE connection_sessions SET password_verified_at = CASE WHEN $2::uuid IS NULL AND EXISTS (SELECT 1 FROM users WHERE id = $4 AND password_hash IS NOT NULL) THEN $3::timestamptz ELSE NULL END,
        ssh_verified_at = CASE WHEN $2::uuid IS NOT NULL THEN $3::timestamptz ELSE NULL END, verified_ssh_key_id = $2 WHERE id = $1",
        id, ssh_key, now().to_sqlx() as _, user).execute(&mut *connection).await.map_err(internal)?;
    credentials.requires_security_setup =
        requires_security_setup(connection, user, id, epoch).await?;
    Ok(())
}

/// A token's user row and, when one matches the token, its session.
struct Current {
    token_epoch: i32,
    role: String,
    session: Option<Session>,
}

/// Rejects a token whose user is gone, whose epoch a revocation has left behind,
/// or whose session is no longer live, and returns the user's current role.
///
/// Every authenticated request runs this, so the user's row and the session are
/// read in one round trip.
pub async fn ensure_live(
    pool: &PgPool,
    claims: &jwt::SessionClaims,
) -> Result<String, Status> {
    let mut connection = pool.acquire().await.map_err(internal)?;
    ensure_live_on(&mut connection, claims).await
}

pub(crate) async fn ensure_live_on(
    connection: &mut sqlx::PgConnection,
    claims: &jwt::SessionClaims,
) -> Result<String, Status> {
    let current: Option<Current> = sqlx::query!(
        r#"SELECT u.token_epoch, u.role, s.user_id AS "user_id?", s.epoch AS "epoch?", s.refresh_hash AS "refresh_hash?",
             s.created_at AS "created_at?: jiff_sqlx::Timestamp", s.last_refresh_at AS "last_refresh_at?: jiff_sqlx::Timestamp",
             s.last_activity_at AS "last_activity_at?: jiff_sqlx::Timestamp", s.expires_at AS "expires_at?: jiff_sqlx::Timestamp",
             s.revoked_at AS "revoked_at?: jiff_sqlx::Timestamp", s.server_id AS "server_id?", s.persistent AS "persistent?"
         FROM users u
         LEFT JOIN (connection_sessions s JOIN server_identity i ON i.singleton AND s.server_id = i.instance_id)
             ON s.id = $1 AND s.user_id = u.id AND s.server_id = $3 AND s.epoch = $4
         WHERE u.id = $2"#,
        claims.sid, claims.claims.sub, claims.aud, claims.claims.epoch)
        .fetch_optional(&mut *connection).await.map_err(internal)?
        .map(|row| Current {
            token_epoch: row.token_epoch,
            role: row.role,
            // The session columns come from a LEFT JOIN and are NOT NULL on a
            // stored session, so NULL there means no session matched the token.
            session: match (
                row.user_id,
                row.epoch,
                row.refresh_hash,
                row.created_at,
                row.last_refresh_at,
                row.last_activity_at,
                row.expires_at,
                row.server_id,
                row.persistent,
            ) {
                (
                    Some(user_id),
                    Some(epoch),
                    Some(refresh_hash),
                    Some(created_at),
                    Some(last_refresh_at),
                    Some(last_activity_at),
                    Some(expires_at),
                    Some(server_id),
                    Some(persistent),
                ) => Some(Session {
                    user_id,
                    epoch,
                    refresh_hash,
                    created_at,
                    last_refresh_at,
                    last_activity_at,
                    expires_at,
                    revoked_at: row.revoked_at,
                    server_id,
                    persistent,
                }),
                _ => None,
            },
        });
    let current = current
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-bb0bb8377cf2"))?;
    if current.token_epoch != claims.claims.epoch {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-7a0eb9e34707",
        ));
    }
    let policy = Policy::load_for(connection, claims.claims.sub).await?;
    if !current
        .session
        .map(|session| session.live(policy))
        .transpose()?
        .unwrap_or(false)
    {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-51db2eb9009e",
        ));
    }
    Ok(current.role)
}

pub async fn refresh(
    pool: &PgPool,
    id: Uuid,
    server: Uuid,
    token: &str,
) -> Result<SessionCredentials, Status> {
    let hash = token_hash(token)?;
    if server != server_id(pool).await? {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-4c7b713ed02c",
        ));
    }
    let mut tx = pool.begin().await.map_err(internal)?;
    let row: Session = sqlx::query_as!(
        Session,
        r#"SELECT user_id, epoch, refresh_hash, created_at AS "created_at: jiff_sqlx::Timestamp", last_refresh_at AS "last_refresh_at: jiff_sqlx::Timestamp", last_activity_at AS "last_activity_at: jiff_sqlx::Timestamp",
             expires_at AS "expires_at: jiff_sqlx::Timestamp", revoked_at AS "revoked_at: jiff_sqlx::Timestamp", server_id, persistent
         FROM connection_sessions WHERE id = $1 FOR UPDATE"#,
        id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-51db2eb9009e"))?;
    let (user, epoch) = (row.user_id, row.epoch);
    let policy = Policy::load_for(&mut tx, user).await?;
    if row.refresh_hash != hash {
        let consumed: bool = sqlx::query_scalar!(r#"SELECT EXISTS(SELECT 1 FROM connection_refresh_history WHERE session_id = $1 AND token_hash = $2) AS "exists!""#, id, &hash)
            .fetch_one(&mut *tx).await.map_err(internal)?;
        if consumed {
            sqlx::query!(
                "UPDATE connection_sessions SET revoked_at = $2 WHERE id = $1",
                id,
                now().to_sqlx() as _,
            )
            .execute(&mut *tx)
            .await
            .map_err(internal)?;
            tx.commit().await.map_err(internal)?;
            audit::record(
                pool,
                AuthEvent::SessionRefreshRejected,
                false,
                AuthEventRecord::new()
                    .subject_user(user, "")
                    .detail("Consumed refresh credential reused; session revoked"),
            )
            .await;
        }
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-cc65f1434cd5",
        ));
    }
    let current_epoch: Option<i32> =
        sqlx::query_scalar!("SELECT token_epoch FROM users WHERE id = $1", user)
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal)?;
    if !row.live(policy)? || row.server_id != server || current_epoch != Some(epoch) {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-51db2eb9009e",
        ));
    }
    let next = secret();
    let refreshed = now();
    let expires = policy.deadline(row.created_at.to_jiff(), refreshed)?;
    let mut response = credentials(
        user,
        epoch,
        id,
        server,
        next.clone(),
        expires,
        ACCESS_SECONDS,
    )?;
    response.idle_timeout_seconds = policy.idle;
    response.idle_expires_at = policy
        .idle_deadline(row.last_activity_at.to_jiff())?
        .map(|time| time.to_string());
    response.persistent = row.persistent;
    response.requires_security_setup = requires_security_setup(&mut tx, user, id, epoch).await?;
    sqlx::query!("INSERT INTO connection_refresh_history (token_hash, session_id) VALUES ($1, $2)", hash, id)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    sqlx::query!("UPDATE connection_sessions SET refresh_hash = $2, last_refresh_at = $3, expires_at = $4, idle_seconds = $5 WHERE id = $1",
        id, token_hash(&next)?, refreshed.to_sqlx() as _, expires.to_sqlx() as _, policy.idle.map(i64::from)).execute(&mut *tx).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(response)
}

pub async fn revoke(pool: &PgPool, id: Uuid, user: Uuid) -> Result<(), Status> {
    sqlx::query!("UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $3) WHERE id = $1 AND user_id = $2",
        id, user, now().to_sqlx() as _).execute(pool).await.map_err(internal)?;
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
    fn stored_token_hashes_keep_their_value() {
        assert_eq!(
            data_encoding::HEXLOWER.encode(&token_hash(&"0123456789abcdef".repeat(4)).unwrap()),
            "a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e"
        );
    }
    #[test]
    fn session_device_metadata_is_validated_at_the_boundary() {
        let mut client = ClientInfo {
            installation_id: Uuid::new_v4().to_string(),
            device_label: "Laptop".into(),
            kind: ClientKind::Desktop as i32,
            version: "1".into(),
            remember: true,
            ..Default::default()
        };
        assert!(validate_client(&client).is_ok());
        client.kind = 99;
        assert!(validate_client(&client).is_err());
        client.kind = ClientKind::Desktop as i32;
        client.device_label = "secret\\nforged".replace("\\n", "\n");
        assert!(validate_client(&client).is_err());
    }
}
