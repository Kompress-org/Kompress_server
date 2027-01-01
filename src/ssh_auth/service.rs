use super::flows::{Binding, Flow, Flows, Intent, rejected};
use crate::{
    auth::{
        audit::{self, AuthEvent, AuthEventRecord},
        rbac,
    },
    connection_management::{SessionId, sessions},
};
use common::{proto::kompress::ssh_auth::*, ssh_auth};
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool};
use std::sync::{Arc, Mutex};
use tonic::{Request, Status};
use uuid::Uuid;

pub struct SshAuth {
    pub pool: PgPool,
    flows: Mutex<Flows>,
}
impl SshAuth {
    pub fn new(pool: PgPool) -> Arc<Self> {
        Arc::new(Self {
            pool,
            flows: Mutex::new(Flows::default()),
        })
    }
    fn insert(&self, flow: Flow) -> Result<Challenge, Status> {
        self.flows
            .lock()
            .map_err(|error| crate::error::internal(error.to_string()))?
            .insert(flow)
    }
    pub fn cancel(&self, id: &str, binding: Option<Binding>) -> Result<(), Status> {
        self.flows
            .lock()
            .map_err(|error| crate::error::internal(error.to_string()))?
            .take(id, binding)?;
        Ok(())
    }
    pub async fn begin_login(&self, request: BeginLoginRequest) -> Result<Challenge, Status> {
        if request.identifier.is_empty()
            || request.identifier.len() > 320
            || request.fingerprint.len() != 50
        {
            return Err(rejected());
        }
        let client = request.client.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-e74b536387cd")
        })?;
        sessions::validate_client(&client)?;
        let users: Vec<(Uuid, i32)> =
            sqlx::query!("SELECT id, token_epoch FROM users WHERE username = $1 OR email = $1", request.identifier)
                .fetch_all(&self.pool)
                .await
                .map(|rows| rows.into_iter().map(|row| (row.id, row.token_epoch)).collect())
                .map_err(crate::error::internal)?;
        if users.len() != 1 {
            return Err(rejected());
        }
        let (user, epoch) = users[0];
        let (key_id, text): (Uuid, String) = sqlx::query!(
            "SELECT id, public_key FROM auth_ssh_keys WHERE user_id = $1 AND fingerprint = $2",
            user,
            &request.fingerprint,
        )
        .fetch_optional(&self.pool)
        .await
        .map(|row| row.map(|row| (row.id, row.public_key)))
        .map_err(crate::error::internal)?
        .ok_or_else(rejected)?;
        let key = ssh_auth::public_key(&text).map_err(crate::error::internal)?;
        if ssh_auth::fingerprint(&key) != request.fingerprint {
            return Err(rejected());
        }
        self.insert(Flow::new(
            sessions::server_id(&self.pool).await?,
            user,
            epoch,
            key,
            Intent::Login { key_id, client },
        ))
    }
    pub async fn begin_registration(
        &self,
        request: Request<BeginRegistrationRequest>,
    ) -> Result<Challenge, Status> {
        let binding = binding(&request)?;
        crate::auth::security_policy::authorize(
            &self.pool,
            &request,
            &request.get_ref().current_password,
            true,
        )
        .await?;
        let body = request.into_inner();
        let label = body.label.trim();
        if label.is_empty() || label.len() > 120 || label.chars().any(char::is_control) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-3f4d38582cb5",
            ));
        }
        let key = ssh_auth::public_key(&body.public_key).map_err(Status::invalid_argument)?;
        let epoch: i32 = sqlx::query_scalar!("SELECT token_epoch FROM users WHERE id = $1", binding.user)
            .fetch_one(&self.pool)
            .await
            .map_err(crate::error::internal)?;
        if epoch != binding.epoch {
            return Err(rejected());
        }
        self.insert(Flow::new(
            sessions::server_id(&self.pool).await?,
            binding.user,
            epoch,
            key,
            Intent::Register {
                label: label.into(),
                binding,
            },
        ))
    }
    pub async fn begin_verification(
        &self,
        request: Request<BeginLoginRequest>,
    ) -> Result<Challenge, Status> {
        let actor = binding(&request)?;
        let (key_id, text): (Uuid, String) = sqlx::query!(
            "SELECT id, public_key FROM auth_ssh_keys WHERE user_id = $1 AND fingerprint = $2",
            actor.user,
            &request.get_ref().fingerprint,
        )
        .fetch_optional(&self.pool)
        .await
        .map(|row| row.map(|row| (row.id, row.public_key)))
        .map_err(crate::error::internal)?
        .ok_or_else(rejected)?;
        let key = ssh_auth::public_key(&text).map_err(crate::error::internal)?;
        self.insert(Flow::new(
            sessions::server_id(&self.pool).await?,
            actor.user,
            actor.epoch,
            key,
            Intent::Verify {
                key_id,
                binding: actor,
            },
        ))
    }
    pub async fn finish(
        &self,
        request: FinishRequest,
        binding: Option<Binding>,
    ) -> Result<FinishResponse, Status> {
        // Even a malformed or rejected signature consumes this challenge.
        let flow = self
            .flows
            .lock()
            .map_err(|error| crate::error::internal(error.to_string()))?
            .take(&request.id, binding)?;
        let user = flow.user;
        let event = match &flow.intent {
            Intent::Login { .. } => AuthEvent::SshKeyLogin,
            Intent::Register { .. } => AuthEvent::SshKeyRegistered,
            Intent::Verify { .. } => AuthEvent::SensitiveActionVerified,
        };
        let result = self.finish_flow(flow, &request.signature).await;
        let event = if result
            .as_ref()
            .is_ok_and(|response| response.second_factor.is_some())
        {
            AuthEvent::SshPrimaryVerified
        } else {
            event
        };
        audit::record(
            &self.pool,
            event,
            result.is_ok(),
            AuthEventRecord::new().subject_user(user, ""),
        )
        .await;
        result
    }
    async fn finish_flow(&self, flow: Flow, signature: &str) -> Result<FinishResponse, Status> {
        ssh_auth::verify(&flow.key, &flow.challenge, signature).map_err(|_| rejected())?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        let server: Uuid =
            sqlx::query_scalar!("SELECT instance_id FROM server_identity WHERE singleton FOR SHARE")
                .fetch_one(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        if server.to_string() != flow.challenge.server_id {
            return Err(rejected());
        }
        let account: (i32, String, String, String, String) = sqlx::query!(
            "SELECT token_epoch, username, role, timezone, phone_country FROM users WHERE id = $1 FOR UPDATE", flow.user)
            .fetch_optional(&mut *tx).await.map(|row| row.map(|row| (row.token_epoch, row.username, row.role, row.timezone, row.phone_country))).map_err(crate::error::internal)?.ok_or_else(rejected)?;
        if account.0 != flow.epoch {
            return Err(rejected());
        }
        let mut response = FinishResponse::default();
        match flow.intent {
            Intent::Register { label, binding } => {
                ensure_live(&mut tx, binding, server).await?;
                crate::auth::security_policy::require_on(
                    &mut tx,
                    binding,
                    crate::auth::security_policy::Access::Sensitive,
                    true,
                )
                .await?;
                let count: i64 =
                    sqlx::query_scalar!(r#"SELECT count(*) AS "count!" FROM auth_ssh_keys WHERE user_id = $1"#, flow.user)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(crate::error::internal)?;
                if count >= 20 {
                    return Err(crate::i18n::status(
                        tonic::Code::ResourceExhausted,
                        "server-535ebbf33b11",
                    ));
                }
                let inserted = sqlx::query!("INSERT INTO auth_ssh_keys (id, user_id, public_key, fingerprint, label, created_at) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (user_id, fingerprint) DO NOTHING",
                    Uuid::new_v4(), flow.user, flow.key.to_openssh().map_err(crate::error::internal)?,
                    flow.challenge.fingerprint, label, sessions::now().to_sqlx() as _).execute(&mut *tx).await.map_err(crate::error::internal)?;
                if inserted.rows_affected() != 1 {
                    return Err(crate::i18n::status(
                        tonic::Code::AlreadyExists,
                        "server-be306302fc19",
                    ));
                }
            }
            Intent::Verify { key_id, binding } => {
                ensure_live(&mut tx, binding, server).await?;
                let current: Option<String> = sqlx::query_scalar!("SELECT public_key FROM auth_ssh_keys WHERE id = $1 AND user_id = $2 FOR UPDATE", key_id, flow.user)
                    .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
                let expected = flow.key.to_openssh().map_err(crate::error::internal)?;
                if current.as_deref() != Some(expected.as_str()) {
                    return Err(rejected());
                }
                sqlx::query!("UPDATE connection_sessions SET ssh_verified_at = $2, verified_ssh_key_id = $3 WHERE id = $1",
                    binding.session, sessions::now().to_sqlx() as _, key_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
            }
            Intent::Login { key_id, client } => {
                let text: String = sqlx::query_scalar!("SELECT public_key FROM auth_ssh_keys WHERE id = $1 AND user_id = $2 FOR UPDATE", key_id, flow.user)
                    .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?.ok_or_else(rejected)?;
                let current = ssh_auth::public_key(&text).map_err(crate::error::internal)?;
                if current.key_data() != flow.key.key_data() {
                    return Err(rejected());
                }
                if let Some(second_factor) = crate::auth::totp::begin_login_on(
                    &mut tx,
                    flow.user,
                    flow.epoch,
                    Some(client.clone()),
                    Some(key_id),
                )
                .await?
                {
                    tx.commit().await.map_err(crate::error::internal)?;
                    return Ok(FinishResponse {
                        user_id: flow.user.to_string(),
                        second_factor: Some(second_factor),
                        ..Default::default()
                    });
                }
                let mut session =
                    sessions::issue_on(&mut tx, flow.user, flow.epoch, Some(client)).await?;
                sqlx::query!(
                    "INSERT INTO auth_ssh_key_sessions (session_id, key_id) VALUES ($1, $2)",
                    Uuid::parse_str(&session.session_id).map_err(crate::error::internal)?,
                    key_id,
                )
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
                sqlx::query!(
                    "UPDATE auth_ssh_keys SET last_used_at = $2 WHERE id = $1",
                    key_id,
                    sessions::now().to_sqlx() as _,
                )
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
                sessions::authenticated_on(
                    &mut tx,
                    flow.user,
                    flow.epoch,
                    &mut session,
                    Some(key_id),
                )
                .await?;
                response = FinishResponse {
                    session: Some(session),
                    user_id: flow.user.to_string(),
                    username: account.1,
                    role: account.2,
                    timezone: account.3,
                    phone_country: account.4,
                    second_factor: None,
                };
            }
        }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(response)
    }
    async fn target<T>(
        &self,
        request: &Request<T>,
        requested: &str,
    ) -> Result<(Uuid, String, String), Status> {
        let actor = binding(request)?.user;
        let target = if requested.is_empty() {
            actor
        } else {
            Uuid::parse_str(requested).map_err(|_| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-d443b8d06e43")
            })?
        };
        let actor_role = rbac::role_of(&self.pool, request).await?;
        let target_role: String = sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", target)
            .fetch_optional(&self.pool)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-4a1793e9900c"))?;
        if target != actor {
            crate::auth::security_policy::require(&self.pool, request).await?;
            rbac::authorize_area(&self.pool, request, rbac::area::USER).await?;
            if !rbac::outranks(&actor_role, &target_role) {
                return Err(crate::i18n::status(
                    tonic::Code::PermissionDenied,
                    "server-9fafc5181cef",
                ));
            }
        }
        Ok((target, actor_role, target_role))
    }
    pub async fn list(&self, request: Request<ListKeysRequest>) -> Result<KeyList, Status> {
        let (target, _, _) = self.target(&request, &request.get_ref().user_id).await?;
        let rows: Vec<(Uuid, String, String, jiff_sqlx::Timestamp, Option<jiff_sqlx::Timestamp>)> = sqlx::query!(r#"SELECT id, label, fingerprint, created_at AS "created_at: jiff_sqlx::Timestamp", last_used_at AS "last_used_at: jiff_sqlx::Timestamp" FROM auth_ssh_keys WHERE user_id = $1 ORDER BY created_at, id"#, target)
            .fetch_all(&self.pool).await.map(|rows| rows.into_iter().map(|row| (row.id, row.label, row.fingerprint, row.created_at, row.last_used_at)).collect()).map_err(crate::error::internal)?;
        Ok(KeyList {
            keys: rows
                .into_iter()
                .map(
                    |(id, label, fingerprint, created_at, last_used_at)| KeyInfo {
                        id: id.to_string(),
                        label,
                        fingerprint,
                        created_at: created_at.to_jiff().to_string(),
                        last_used_at: last_used_at.map(|time| time.to_jiff().to_string()),
                    },
                )
                .collect(),
        })
    }
    pub async fn remove(
        &self,
        request: Request<RemoveKeyRequest>,
    ) -> Result<RemoveKeyResponse, Status> {
        let actor = binding(&request)?;
        let (target, actor_role, target_role) =
            self.target(&request, &request.get_ref().user_id).await?;
        crate::auth::security_policy::authorize(
            &self.pool,
            &request,
            &request.get_ref().current_password,
            false,
        )
        .await?;
        let id = Uuid::parse_str(&request.get_ref().id).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7f1deb105690")
        })?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        let server: Uuid =
            sqlx::query_scalar!("SELECT instance_id FROM server_identity WHERE singleton FOR SHARE")
                .fetch_one(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        let users: Vec<(Uuid, i32, String)> = sqlx::query!("SELECT id, token_epoch, role FROM users WHERE id = $1 OR id = $2 ORDER BY id FOR UPDATE", actor.user, target)
            .fetch_all(&mut *tx).await.map(|rows| rows.into_iter().map(|row| (row.id, row.token_epoch, row.role)).collect()).map_err(crate::error::internal)?;
        if !users.iter().any(|(id, epoch, role)| {
            *id == actor.user && *epoch == actor.epoch && role == &actor_role
        }) || !users
            .iter()
            .any(|(id, _, role)| *id == target && role == &target_role)
        {
            return Err(rejected());
        }
        ensure_live(&mut tx, actor, server).await?;
        crate::auth::security_policy::require_on(
            &mut tx,
            actor,
            crate::auth::security_policy::Access::Sensitive,
            false,
        )
        .await?;
        if target == actor.user {
            let other_keys: bool = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM auth_ssh_keys WHERE user_id = $1 AND id <> $2) AS "exists!""#,
                target,
                id,
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
            if !other_keys {
                crate::auth::security_policy::ensure_removal(
                    &mut tx,
                    target,
                    common::proto::kompress::auth::AuthenticationMethod::Ssh,
                )
                .await?;
            }
        }
        let current_session_revoked: bool = sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM auth_ssh_key_sessions WHERE session_id = $1 AND key_id = $2) OR EXISTS (SELECT 1 FROM connection_sessions WHERE id = $1 AND verified_ssh_key_id = $2) AS "revoked!""#,
            actor.session, id).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
        sqlx::query!("UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $3) WHERE user_id = $2 AND (id IN (SELECT session_id FROM auth_ssh_key_sessions WHERE key_id = $1) OR verified_ssh_key_id = $1)",
            id, target, sessions::now().to_sqlx() as _).execute(&mut *tx).await.map_err(crate::error::internal)?;
        let deleted = sqlx::query!("DELETE FROM auth_ssh_keys WHERE id = $1 AND user_id = $2", id, target)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        if deleted.rows_affected() != 1 {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-fc8fee6d1fa0",
            ));
        }
        tx.commit().await.map_err(crate::error::internal)?;
        audit::succeeded(
            &self.pool,
            AuthEvent::SshKeyRemoved,
            AuthEventRecord::new()
                .actor(actor.user, actor_role)
                .subject_user(target, "")
                .detail(id.to_string()),
        )
        .await;
        Ok(RemoveKeyResponse {
            current_session_revoked,
        })
    }
}
pub fn binding<T>(request: &Request<T>) -> Result<Binding, Status> {
    let claims = rbac::claims(request)?;
    let session = request
        .extensions()
        .get::<SessionId>()
        .ok_or_else(rejected)?
        .0;
    Ok(Binding {
        user: claims.sub,
        epoch: claims.epoch,
        session,
    })
}
async fn ensure_live(
    connection: &mut PgConnection,
    binding: Binding,
    server: Uuid,
) -> Result<(), Status> {
    let live: Option<Uuid> = sqlx::query_scalar!("SELECT id FROM connection_sessions WHERE id = $1 AND user_id = $2 AND epoch = $3 AND server_id = $4 AND revoked_at IS NULL AND expires_at > $5 AND (idle_seconds IS NULL OR last_activity_at + make_interval(secs => idle_seconds::DOUBLE PRECISION) > $5) FOR SHARE",
        binding.session, binding.user, binding.epoch, server, sessions::now().to_sqlx() as _)
        .fetch_optional(connection).await.map_err(crate::error::internal)?;
    if live.is_none() {
        return Err(rejected());
    }
    Ok(())
}
