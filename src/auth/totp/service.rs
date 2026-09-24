use super::crypto;
use crate::{
    auth::{
        audit::{self, AuthEvent, AuthEventRecord},
        identity::{rate_limit, verify_password},
        middleware::authenticate_for_setup as authenticate,
    },
    connection_management::sessions,
    ssh_auth::{flows::Binding, service::binding},
};
use common::proto::komp_ac::{
    auth::{second_factor_proof::Value, two_factor_auth_server::TwoFactorAuth, *},
    connection_management::ClientInfo,
};
use sqlx::{PgConnection, PgPool};
use crate::connection_management::policy::Policy;
use subtle::ConstantTimeEq;
use tonic::{Request, Response, Status};
use uuid::Uuid;

const SETUP_SECONDS: i64 = 600;
const CHALLENGE_SECONDS: i64 = 300;
const MAX_FAILURES: i32 = 5;

pub struct TwoFactorService {
    pub pool: PgPool,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Management {
    Disable,
    ReplaceCodes,
}

#[derive(sqlx::FromRow)]
struct Factor {
    secret: Option<Vec<u8>>,
    pending_secret: Option<Vec<u8>>,
    pending_expires: Option<i64>,
    pending_session: Option<Uuid>,
    pending_epoch: Option<i32>,
    last_step: i64,
    recovery_hashes: Vec<Vec<u8>>,
    failed_attempts: i32,
    blocked_until: i64,
}
async fn factor(connection: &mut PgConnection, user: Uuid) -> Result<Factor, Status> {
    sqlx::query("INSERT INTO auth_totp (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING")
        .bind(user)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query_as("SELECT secret, pending_secret, pending_expires, pending_session, pending_epoch, last_step, recovery_hashes, failed_attempts, blocked_until FROM auth_totp WHERE user_id = $1 FOR UPDATE")
        .bind(user).fetch_one(connection).await.map_err(crate::error::internal)
}
fn rejected() -> Status {
    Status::unauthenticated("Verification expired or invalid; sign in again")
}

async fn account(
    connection: &mut PgConnection,
    actor: Binding,
) -> Result<(String, Option<String>), Status> {
    let (username, password, epoch): (String, Option<String>, i32) = sqlx::query_as(
        "SELECT username, password_hash, token_epoch FROM users WHERE id = $1 FOR UPDATE",
    )
    .bind(actor.user)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(rejected)?;
    if epoch != actor.epoch {
        return Err(rejected());
    }
    let live: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM connection_sessions s
             JOIN server_identity i ON i.singleton AND s.server_id = i.instance_id
             WHERE s.id = $1 AND s.user_id = $2 AND s.epoch = $3 AND s.revoked_at IS NULL
                 AND s.expires_at > $4 AND (s.idle_seconds IS NULL OR s.last_activity_at + s.idle_seconds > $4))")
        .bind(actor.session).bind(actor.user).bind(actor.epoch).bind(sessions::now()).fetch_one(connection).await.map_err(crate::error::internal)?;
    if !live {
        return Err(rejected());
    }
    Ok((username, password))
}
async fn password(supplied: &str, stored: Option<&str>) -> Result<(), Status> {
    let stored = stored.ok_or_else(|| {
        Status::failed_precondition(
            "Set an account password before managing authenticator protection",
        )
    })?;
    if supplied.is_empty()
        || supplied.len() > 1024
        || !verify_password(supplied, stored)
            .await
            .map_err(crate::error::internal)?
    {
        return Err(Status::permission_denied("Current password is incorrect"));
    }
    Ok(())
}
fn available(state: &Factor) -> Result<(), Status> {
    if state.blocked_until > sessions::now() {
        return Err(Status::resource_exhausted(
            "Too many verification attempts; wait five minutes",
        ));
    }
    Ok(())
}
async fn failure(connection: &mut PgConnection, user: Uuid, state: &Factor) -> Result<(), Status> {
    let attempts = if state.failed_attempts >= MAX_FAILURES {
        1
    } else {
        state.failed_attempts + 1
    };
    let until = if attempts >= MAX_FAILURES {
        sessions::now() + 300
    } else {
        0
    };
    sqlx::query("UPDATE auth_totp SET failed_attempts = $2, blocked_until = $3 WHERE user_id = $1")
        .bind(user)
        .bind(attempts)
        .bind(until)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Err(Status::permission_denied(
        "Authenticator or recovery code is incorrect, expired, or already used",
    ))
}
async fn verify(
    connection: &mut PgConnection,
    user: Uuid,
    state: &Factor,
    proof: Option<SecondFactorProof>,
) -> Result<bool, Status> {
    available(state)?;
    let encrypted = state
        .secret
        .as_deref()
        .ok_or_else(|| Status::failed_precondition("Authenticator protection is not enabled"))?;
    let recovery = match proof.and_then(|proof| proof.value) {
        Some(Value::AuthenticatorCode(code)) => {
            let secret = crypto::open(&crypto::encryption_key()?, user, encrypted)?;
            let Some(step) = crypto::verify(&secret, &code, sessions::now(), state.last_step)?
            else {
                failure(connection, user, state).await?;
                unreachable!()
            };
            sqlx::query("UPDATE auth_totp SET last_step = $2 WHERE user_id = $1")
                .bind(user)
                .bind(step)
                .execute(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
            false
        }
        Some(Value::RecoveryCode(code)) => {
            let hash = crypto::recovery_hash(&code).unwrap_or_default();
            let index = state
                .recovery_hashes
                .iter()
                .position(|stored| bool::from(stored.ct_eq(&hash)));
            let Some(index) = index else {
                failure(connection, user, state).await?;
                unreachable!()
            };
            let mut remaining = state.recovery_hashes.clone();
            remaining.remove(index);
            sqlx::query("UPDATE auth_totp SET recovery_hashes = $2 WHERE user_id = $1")
                .bind(user)
                .bind(remaining)
                .execute(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
            true
        }
        None => {
            failure(connection, user, state).await?;
            unreachable!()
        }
    };
    sqlx::query("UPDATE auth_totp SET failed_attempts = 0, blocked_until = 0 WHERE user_id = $1")
        .bind(user)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(recovery)
}

// The caller holds the user's row lock until its session or challenge is committed.
pub async fn begin_login_on(
    connection: &mut PgConnection,
    user: Uuid,
    epoch: i32,
    client: Option<ClientInfo>,
    ssh_key: Option<Uuid>,
) -> Result<Option<SecondFactorChallenge>, Status> {
    let enabled: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM auth_totp WHERE user_id = $1 AND secret IS NOT NULL)",
    )
    .bind(user)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if !enabled {
        return Ok(None);
    }
    if let Some(client) = &client {
        sessions::validate_client(client)?;
    }
    let state = factor(connection, user).await?;
    available(&state)?;
    sqlx::query("DELETE FROM auth_totp_challenges WHERE expires_at <= $1")
        .bind(sessions::now())
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM auth_totp_challenges WHERE user_id = $1")
            .bind(user)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    if count >= 5 {
        return Err(Status::resource_exhausted(
            "Too many pending verification requests; wait five minutes",
        ));
    }
    let server: Uuid =
        sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton")
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    let token = crypto::token()?;
    sqlx::query("INSERT INTO auth_totp_challenges (token_hash, user_id, epoch, server_id, client, ssh_key_id, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7)")
        .bind(crypto::token_hash(&token)?).bind(user).bind(epoch).bind(server).bind(client.map(sqlx::types::Json)).bind(ssh_key).bind(sessions::now() + CHALLENGE_SECONDS)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(Some(SecondFactorChallenge {
        token,
        expires_in_seconds: CHALLENGE_SECONDS as u32,
    }))
}

async fn revoke_others(connection: &mut PgConnection, actor: Binding) -> Result<(), Status> {
    sqlx::query("UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $3) WHERE user_id = $1 AND id <> $2")
        .bind(actor.user).bind(actor.session).bind(sessions::now()).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM auth_totp_challenges WHERE user_id = $1")
        .bind(actor.user)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

async fn use_recovery_session(connection: &mut PgConnection, actor: Binding) -> Result<bool, Status> {
    let consumed = sqlx::query("UPDATE connection_sessions SET recovery_code_grant_expires = NULL WHERE id = $1 AND user_id = $2 AND recovery_code_grant_expires > $3")
        .bind(actor.session).bind(actor.user).bind(sessions::now()).execute(connection).await.map_err(crate::error::internal)?;
    if consumed.rows_affected() != 1 { return Err(Status::permission_denied("Recovery sign-in authorization expired or was already used")); }
    Ok(false)
}

impl TwoFactorService {
    async fn manage(
        &self,
        request: Request<ManageTwoFactorRequest>,
        operation: Management,
    ) -> Result<RecoveryCodes, Status> {
        let actor = binding(&request)?;
        let body = request.into_inner();
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        let (_, hash) = account(&mut tx, actor).await?;
        password(&body.current_password, hash.as_deref()).await?;
        let state = factor(&mut tx, actor.user).await?;
        if operation == Management::Disable && Policy::load(&mut tx).await?.totp == TotpRequirement::Required {
            return Err(Status::permission_denied("Authenticator protection is required by the administrator"));
        }
        let result = if body.use_recovery_session {
            if operation != Management::ReplaceCodes || body.proof.is_some() || state.secret.is_none() {
                return Err(Status::invalid_argument("Recovery sign-in can only replace recovery codes"));
            }
            use_recovery_session(&mut tx, actor).await
        } else { verify(&mut tx, actor.user, &state, body.proof).await };
        let used_recovery = result.as_ref().is_ok_and(|value| *value);
        if let Err(error) = result {
            tx.commit().await.map_err(crate::error::internal)?;
            audit::failed(
                &self.pool,
                AuthEvent::SecondFactorFailed,
                AuthEventRecord::new().subject_user(actor.user, ""),
            )
            .await;
            return Err(error);
        }
        let (codes, hashes) = if operation == Management::Disable {
            (Vec::new(), Vec::new())
        } else {
            crypto::recovery_codes()?
        };
        if operation == Management::Disable {
            sqlx::query("UPDATE auth_totp SET secret = NULL, pending_secret = NULL, pending_session = NULL, pending_epoch = NULL, pending_expires = NULL, recovery_hashes = '{}', last_step = -1 WHERE user_id = $1")
                .bind(actor.user).execute(&mut *tx).await.map_err(crate::error::internal)?;
        } else {
            sqlx::query("UPDATE auth_totp SET recovery_hashes = $2 WHERE user_id = $1")
                .bind(actor.user)
                .bind(hashes)
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        }
        sqlx::query("UPDATE connection_sessions SET recovery_code_grant_expires = NULL WHERE id = $1")
            .bind(actor.session).execute(&mut *tx).await.map_err(crate::error::internal)?;
        revoke_others(&mut tx, actor).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        if used_recovery { audit::succeeded(&self.pool, AuthEvent::RecoveryCodeUsed, AuthEventRecord::new().subject_user(actor.user, "")).await; }
        audit::succeeded(
            &self.pool,
            if operation == Management::Disable {
                AuthEvent::TotpDisabled
            } else {
                AuthEvent::RecoveryCodesReplaced
            },
            AuthEventRecord::new().subject_user(actor.user, ""),
        )
        .await;
        Ok(RecoveryCodes { codes })
    }
}

#[tonic::async_trait]
impl TwoFactorAuth for TwoFactorService {
    async fn cancel_setup(&self, mut request: Request<TwoFactorEmpty>) -> Result<Response<TwoFactorEmpty>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        sqlx::query("UPDATE auth_totp SET pending_secret = NULL, pending_session = NULL, pending_epoch = NULL, pending_expires = NULL WHERE user_id = $1 AND pending_session = $2")
            .bind(actor.user).bind(actor.session).execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(TwoFactorEmpty {}))
    }
    async fn get_security_settings(&self, mut request: Request<TwoFactorEmpty>) -> Result<Response<SecuritySettings>, Status> {
        let can_edit = if request.metadata().contains_key("authorization") {
            authenticate(&self.pool, &mut request).await?;
            crate::auth::rbac::role_of(&self.pool, &request).await? == crate::auth::rbac::SUPERADMIN
        } else { false };
        let mut connection = self.pool.acquire().await.map_err(crate::error::internal)?;
        Ok(Response::new(Policy::load(&mut connection).await?.settings(can_edit)))
    }
    async fn set_security_settings(&self, mut request: Request<SetSecuritySettingsRequest>) -> Result<Response<SecuritySettings>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let body = request.into_inner();
        let policy = Policy::parse(body.policy.as_ref().ok_or_else(|| Status::invalid_argument("Security policy is required"))?)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        let (_, hash) = account(&mut tx, actor).await?;
        let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
            .bind(actor.user).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
        if role != crate::auth::rbac::SUPERADMIN {
            return Err(Status::permission_denied("Only superadmin can change the server security policy"));
        }
        password(&body.current_password, hash.as_deref()).await?;
        let state = factor(&mut tx, actor.user).await?;
        if policy.totp == TotpRequirement::Required {
            crypto::encryption_key()?;
            if state.secret.is_none() {
                return Err(Status::failed_precondition("Set up your authenticator before requiring it for everyone"));
            }
        }
        if state.secret.is_some() {
            let recovery = match verify(&mut tx, actor.user, &state, body.proof).await {
                Ok(recovery) => recovery,
                Err(error) => {
                    tx.commit().await.map_err(crate::error::internal)?;
                    audit::failed(&self.pool, AuthEvent::SecondFactorFailed, AuthEventRecord::new().subject_user(actor.user, "")).await;
                    return Err(error);
                }
            };
            sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $2, recovery_code_grant_expires = CASE WHEN $3 THEN $2 + 300 ELSE recovery_code_grant_expires END WHERE id = $1")
                .bind(actor.session).bind(sessions::now()).bind(recovery).execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
        sqlx::query("UPDATE connection_sessions SET last_activity_at = $2 WHERE id = $1")
            .bind(actor.session).bind(sessions::now()).execute(&mut *tx).await.map_err(crate::error::internal)?;
        sqlx::query("UPDATE auth_security_policy SET allow_persistent_sign_in = $1, idle_seconds = $2,
            reauthenticate_seconds = $3, refresh_unused_seconds = $4, totp_requirement = $5 WHERE singleton")
            .bind(policy.allow_persistent).bind(policy.idle.map(i64::from)).bind(policy.reauthenticate.map(i64::from))
            .bind(i64::from(policy.refresh_unused)).bind(policy.totp as i32).execute(&mut *tx).await.map_err(crate::error::internal)?;
        sqlx::query("UPDATE connection_sessions SET idle_seconds = $1,
            expires_at = LEAST(last_refresh_at + $2, COALESCE(created_at + $3, last_refresh_at + $2)),
            revoked_at = CASE WHEN (persistent AND NOT $4 AND id <> $5)
                OR ($6 AND second_factor_verified_at IS NULL AND EXISTS (SELECT 1 FROM auth_totp WHERE user_id = connection_sessions.user_id AND secret IS NOT NULL))
                THEN COALESCE(revoked_at, $7) ELSE revoked_at END,
            persistent = persistent AND $4
            WHERE revoked_at IS NULL AND expires_at > $7 AND (idle_seconds IS NULL OR last_activity_at + idle_seconds > $7)")
            .bind(policy.idle.map(i64::from)).bind(i64::from(policy.refresh_unused)).bind(policy.reauthenticate.map(i64::from))
            .bind(policy.allow_persistent).bind(actor.session).bind(policy.totp == TotpRequirement::Required).bind(sessions::now())
            .execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        audit::succeeded(&self.pool, AuthEvent::SecuritySettingsChanged, AuthEventRecord::new().subject_user(actor.user, "")).await;
        Ok(Response::new(policy.settings(true)))
    }
    async fn revoke_other_sessions(&self, mut request: Request<TwoFactorEmpty>) -> Result<Response<TwoFactorEmpty>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        revoke_others(&mut tx, actor).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        audit::succeeded(&self.pool, AuthEvent::OtherSessionsRevoked, AuthEventRecord::new().subject_user(actor.user, "")).await;
        Ok(Response::new(TwoFactorEmpty {}))
    }
    async fn verify_sensitive_action(&self, mut request: Request<VerifySensitiveActionRequest>) -> Result<Response<TwoFactorEmpty>, Status> {
        rate_limit::check_login(&request)?;
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        let state = factor(&mut tx, actor.user).await?;
        let recovery = match verify(&mut tx, actor.user, &state, request.into_inner().proof).await {
            Ok(recovery) => recovery,
            Err(error) => {
                tx.commit().await.map_err(crate::error::internal)?;
                audit::failed(&self.pool, AuthEvent::SecondFactorFailed, AuthEventRecord::new().subject_user(actor.user, "")).await;
                return Err(error);
            }
        };
        sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $2, recovery_code_grant_expires = $3 WHERE id = $1").bind(actor.session).bind(sessions::now()).bind(recovery.then(|| sessions::now() + 300)).execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        if recovery { audit::succeeded(&self.pool, AuthEvent::RecoveryCodeUsed, AuthEventRecord::new().subject_user(actor.user, "")).await; }
        audit::succeeded(&self.pool, AuthEvent::SensitiveActionVerified, AuthEventRecord::new().subject_user(actor.user, "").detail(actor.session.to_string())).await;
        Ok(Response::new(TwoFactorEmpty {}))
    }
    async fn get_status(
        &self,
        mut request: Request<TwoFactorStatusRequest>,
    ) -> Result<Response<TwoFactorStatus>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let row: Option<(bool, i32)> = sqlx::query_as("SELECT secret IS NOT NULL, cardinality(recovery_hashes) FROM auth_totp WHERE user_id = $1")
            .bind(actor.user).fetch_optional(&self.pool).await.map_err(crate::error::internal)?;
        let (enabled, remaining) = row.unwrap_or((false, 0));
        let can_replace_codes_from_recovery_session: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM connection_sessions WHERE id = $1 AND user_id = $2 AND recovery_code_grant_expires > $3)")
            .bind(actor.session).bind(actor.user).bind(sessions::now()).fetch_one(&self.pool).await.map_err(crate::error::internal)?;
        Ok(Response::new(TwoFactorStatus {
            enabled,
            recovery_codes_remaining: remaining.max(0) as u32,
            can_replace_codes_from_recovery_session: enabled && can_replace_codes_from_recovery_session,
            setup_available: crypto::encryption_key().is_ok(),
        }))
    }
    async fn begin_setup(
        &self,
        mut request: Request<BeginTotpSetupRequest>,
    ) -> Result<Response<TotpSetup>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let key = crypto::encryption_key()?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        let (username, hash) = account(&mut tx, actor).await?;
        password(&request.get_ref().current_password, hash.as_deref()).await?;
        let state = factor(&mut tx, actor.user).await?;
        available(&state)?;
        if state.secret.is_some() {
            return Err(Status::failed_precondition(
                "Disable the existing authenticator before setting up a replacement",
            ));
        }
        let secret = totp_rs::Secret::generate();
        let encrypted = crypto::seal(&key, actor.user, secret.as_bytes())?;
        sqlx::query("UPDATE auth_totp SET pending_secret = $2, pending_expires = $3, pending_session = $4, pending_epoch = $5 WHERE user_id = $1")
            .bind(actor.user).bind(encrypted).bind(sessions::now() + SETUP_SECONDS).bind(actor.session).bind(actor.epoch).execute(&mut *tx).await.map_err(crate::error::internal)?;
        let server: Uuid =
            sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton")
                .fetch_one(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        let (secret, otpauth_uri, qr_png_base64) = crypto::provisioning(secret.as_bytes(), &username, server)?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(TotpSetup {
            secret,
            otpauth_uri,
            qr_png_base64,
            expires_in_seconds: SETUP_SECONDS as u32,
        }))
    }
    async fn confirm_setup(
        &self,
        mut request: Request<ConfirmTotpSetupRequest>,
    ) -> Result<Response<RecoveryCodes>, Status> {
        rate_limit::check_login(&request)?;
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        let state = factor(&mut tx, actor.user).await?;
        available(&state)?;
        if state.secret.is_some()
            || state.pending_session != Some(actor.session)
            || state.pending_epoch != Some(actor.epoch)
            || state.pending_expires.is_none_or(|v| v <= sessions::now())
        {
            return Err(Status::failed_precondition(
                "Authenticator setup expired; start setup again",
            ));
        }
        let encrypted = state
            .pending_secret
            .as_deref()
            .ok_or_else(|| Status::failed_precondition("Start authenticator setup first"))?;
        let secret = crypto::open(&crypto::encryption_key()?, actor.user, encrypted)?;
        let Some(step) = crypto::verify(
            &secret,
            &request.get_ref().authenticator_code,
            sessions::now(),
            -1,
        )? else {
            let result = failure(&mut tx, actor.user, &state).await;
            tx.commit().await.map_err(crate::error::internal)?;
            return Err(result.unwrap_err());
        };
        let (codes, hashes) = crypto::recovery_codes()?;
        sqlx::query("UPDATE auth_totp SET secret = pending_secret, pending_secret = NULL, pending_session = NULL, pending_epoch = NULL, pending_expires = NULL, last_step = $2, recovery_hashes = $3, failed_attempts = 0, blocked_until = 0 WHERE user_id = $1")
            .bind(actor.user).bind(step).bind(hashes).execute(&mut *tx).await.map_err(crate::error::internal)?;
        revoke_others(&mut tx, actor).await?;
        sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $2, recovery_code_grant_expires = NULL WHERE id = $1")
            .bind(actor.session).bind(sessions::now()).execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        audit::succeeded(
            &self.pool,
            AuthEvent::TotpEnabled,
            AuthEventRecord::new().subject_user(actor.user, ""),
        )
        .await;
        Ok(Response::new(RecoveryCodes { codes }))
    }
    async fn disable(
        &self,
        mut request: Request<ManageTwoFactorRequest>,
    ) -> Result<Response<TwoFactorStatus>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.pool, &mut request).await?;
        self.manage(request, Management::Disable).await?;
        Ok(Response::new(TwoFactorStatus {
            enabled: false,
            recovery_codes_remaining: 0,
            can_replace_codes_from_recovery_session: false,
            setup_available: crypto::encryption_key().is_ok(),
        }))
    }
    async fn regenerate_recovery_codes(
        &self,
        mut request: Request<ManageTwoFactorRequest>,
    ) -> Result<Response<RecoveryCodes>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.pool, &mut request).await?;
        Ok(Response::new(
            self.manage(request, Management::ReplaceCodes).await?,
        ))
    }
    async fn cancel_login(
        &self,
        request: Request<CancelSecondFactorRequest>,
    ) -> Result<Response<TwoFactorEmpty>, Status> {
        rate_limit::check_login(&request)?;
        let hash = crypto::token_hash(&request.get_ref().token)?;
        sqlx::query("DELETE FROM auth_totp_challenges WHERE token_hash = $1")
            .bind(hash)
            .execute(&self.pool)
            .await
            .map_err(crate::error::internal)?;
        Ok(Response::new(TwoFactorEmpty {}))
    }
    async fn complete_login(
        &self,
        request: Request<CompleteSecondFactorRequest>,
    ) -> Result<Response<VerifiedLogin>, Status> {
        rate_limit::check_login(&request)?;
        let body = request.into_inner();
        let hash = crypto::token_hash(&body.token)?;
        let user: Uuid = sqlx::query_scalar(
            "SELECT user_id FROM auth_totp_challenges WHERE token_hash = $1 AND expires_at > $2",
        )
        .bind(&hash)
        .bind(sessions::now())
        .fetch_optional(&self.pool)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(rejected)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        let (epoch, username, role, timezone, phone_country): (i32, String, String, String, String) = sqlx::query_as("SELECT token_epoch, username, role, timezone, phone_country FROM users WHERE id = $1 FOR UPDATE")
            .bind(user).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?.ok_or_else(rejected)?;
        let challenge: Option<(i32, Uuid, Option<sqlx::types::Json<ClientInfo>>, Option<Uuid>)> = sqlx::query_as("SELECT epoch, server_id, client, ssh_key_id FROM auth_totp_challenges WHERE token_hash = $1 AND expires_at > $2 FOR UPDATE")
            .bind(&hash).bind(sessions::now()).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
        let (expected_epoch, server, client, ssh_key) = challenge.ok_or_else(rejected)?;
        let current_server: Uuid =
            sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton FOR SHARE")
                .fetch_one(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        if epoch != expected_epoch || server != current_server {
            return Err(rejected());
        }
        let state = factor(&mut tx, user).await?;
        let result = verify(&mut tx, user, &state, body.proof).await;
        let recovery = match result {
            Ok(recovery) => recovery,
            Err(error) => {
                tx.commit().await.map_err(crate::error::internal)?;
                audit::failed(
                    &self.pool,
                    AuthEvent::SecondFactorFailed,
                    AuthEventRecord::new().subject_user(user, ""),
                )
                .await;
                return Err(error);
            }
        };
        sqlx::query("DELETE FROM auth_totp_challenges WHERE token_hash = $1")
            .bind(hash)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        let client = client.map(|v| v.0);
        let session = sessions::issue_on(&mut tx, user, epoch, client.clone()).await?;
        sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $2, recovery_code_grant_expires = $3 WHERE id = $1")
            .bind(Uuid::parse_str(&session.session_id).map_err(crate::error::internal)?).bind(sessions::now()).bind(recovery.then(|| sessions::now() + 300)).execute(&mut *tx).await.map_err(crate::error::internal)?;
        if let Some(key) = ssh_key {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM auth_ssh_keys WHERE id = $1 AND user_id = $2)",
            )
            .bind(key)
            .bind(user)
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
            if !exists {
                return Err(rejected());
            }
            sqlx::query("INSERT INTO auth_ssh_key_sessions (session_id, key_id) VALUES ($1, $2)")
                .bind(Uuid::parse_str(&session.session_id).map_err(crate::error::internal)?)
                .bind(key)
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
            sqlx::query("UPDATE auth_ssh_keys SET last_used_at = $2 WHERE id = $1")
                .bind(key)
                .bind(sessions::now())
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        }
        tx.commit().await.map_err(crate::error::internal)?;
        audit::succeeded(
            &self.pool,
            AuthEvent::LoginSucceeded,
            AuthEventRecord::new()
                .actor(user, &role)
                .actor_name(&username)
                .detail(&session.session_id),
        )
        .await;
        if recovery {
            audit::succeeded(
                &self.pool,
                AuthEvent::RecoveryCodeUsed,
                AuthEventRecord::new().subject_user(user, &username),
            )
            .await;
        }
        if ssh_key.is_some() {
            audit::succeeded(&self.pool, AuthEvent::SshKeyLogin,
                AuthEventRecord::new().subject_user(user, &username).detail(&session.session_id)).await;
        }
        Ok(Response::new(VerifiedLogin {
            session: Some(session),
            user_id: user.to_string(),
            username,
            role,
            timezone,
            phone_country,
        }))
    }
}
