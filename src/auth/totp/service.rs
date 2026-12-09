use super::crypto;
use crate::auth::security_policy::{self, Access, Methods, Rule};
use crate::connection_management::policy::Policy;
use crate::{
    auth::{
        audit::{self, AuthEvent, AuthEventRecord},
        identity::rate_limit,
        middleware::authenticate_for_setup as authenticate,
    },
    connection_management::sessions,
    ssh_auth::{flows::Binding, service::binding},
};
use common::proto::kompress::{
    auth::{second_factor_proof::Value, two_factor_auth_server::TwoFactorAuth, *},
    connection_management::ClientInfo,
};
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool};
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

struct Factor {
    secret: Option<Vec<u8>>,
    pending_secret: Option<Vec<u8>>,
    pending_expires: Option<jiff_sqlx::Timestamp>,
    pending_session: Option<Uuid>,
    pending_epoch: Option<i32>,
    last_step: i64,
    recovery_hashes: Vec<Vec<u8>>,
    failed_attempts: i32,
    blocked_until: Option<jiff_sqlx::Timestamp>,
}
async fn factor(connection: &mut PgConnection, user: Uuid) -> Result<Factor, Status> {
    sqlx::query!("INSERT INTO auth_totp (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING", user)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query_as!(Factor, r#"SELECT secret, pending_secret, pending_expires AS "pending_expires: jiff_sqlx::Timestamp", pending_session, pending_epoch, last_step, recovery_hashes, failed_attempts, blocked_until AS "blocked_until: jiff_sqlx::Timestamp" FROM auth_totp WHERE user_id = $1 FOR UPDATE"#, user)
        .fetch_one(connection).await.map_err(crate::error::internal)
}
fn rejected() -> Status {
    crate::i18n::status(tonic::Code::Unauthenticated, "server-cbd9b8edf3d7")
}

async fn account(
    connection: &mut PgConnection,
    actor: Binding,
) -> Result<(String, Option<String>), Status> {
    let (username, password, epoch): (String, Option<String>, i32) = sqlx::query!(
        "SELECT username, password_hash, token_epoch FROM users WHERE id = $1 FOR UPDATE",
        actor.user,
    )
    .fetch_optional(&mut *connection)
    .await
    .map(|row| row.map(|row| (row.username, row.password_hash, row.token_epoch)))
    .map_err(crate::error::internal)?
    .ok_or_else(rejected)?;
    if epoch != actor.epoch {
        return Err(rejected());
    }
    let live: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (
             SELECT 1 FROM connection_sessions s
             JOIN server_identity i ON i.singleton AND s.server_id = i.instance_id
             WHERE s.id = $1 AND s.user_id = $2 AND s.epoch = $3 AND s.revoked_at IS NULL
                 AND s.expires_at > $4 AND (s.idle_seconds IS NULL OR s.last_activity_at + make_interval(secs => s.idle_seconds::DOUBLE PRECISION) > $4)) AS "live!""#,
        actor.session, actor.user, actor.epoch, sessions::now().to_sqlx() as _)
        .fetch_one(connection).await.map_err(crate::error::internal)?;
    if !live {
        return Err(rejected());
    }
    Ok((username, password))
}
async fn verify_supplied(
    connection: &mut PgConnection,
    actor: Binding,
    password: &str,
    proof: Option<SecondFactorProof>,
) -> Result<bool, Status> {
    let mut used_recovery = false;
    security_policy::verify_password_on(connection, actor, password).await?;
    if let Some(proof) = proof {
        let state = factor(connection, actor.user).await?;
        let recovery = verify(connection, actor.user, &state, Some(proof)).await?;
        used_recovery = recovery;
        sqlx::query!("UPDATE connection_sessions SET second_factor_verified_at = $2, recovery_code_grant_expires = $3 WHERE id = $1",
            actor.session, sessions::now().to_sqlx() as _, recovery.then(|| sessions::after(300)).transpose()?.map(|time| time.to_sqlx()) as _).execute(connection).await.map_err(crate::error::internal)?;
    }
    Ok(used_recovery)
}
fn available(state: &Factor) -> Result<(), Status> {
    if state
        .blocked_until
        .is_some_and(|until| until.to_jiff() > sessions::now())
    {
        return Err(crate::i18n::status(
            tonic::Code::ResourceExhausted,
            "server-19c0f8b190c7",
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
        Some(sessions::after(300)?.to_sqlx())
    } else {
        None
    };
    sqlx::query!(
        "UPDATE auth_totp SET failed_attempts = $2, blocked_until = $3 WHERE user_id = $1",
        user,
        attempts,
        until as _,
    )
    .execute(connection)
    .await
    .map_err(crate::error::internal)?;
    Err(crate::i18n::status(
        tonic::Code::PermissionDenied,
        "server-631186ea6700",
    ))
}
async fn verify(
    connection: &mut PgConnection,
    user: Uuid,
    state: &Factor,
    proof: Option<SecondFactorProof>,
) -> Result<bool, Status> {
    available(state)?;
    let encrypted = state.secret.as_deref().ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-7afcf582ca71")
    })?;
    let recovery = match proof.and_then(|proof| proof.value) {
        Some(Value::AuthenticatorCode(code)) => {
            let secret = crypto::open(&crypto::encryption_key()?, user, encrypted)?;
            let Some(step) = crypto::verify(&secret, &code, sessions::now(), state.last_step)?
            else {
                failure(connection, user, state).await?;
                unreachable!()
            };
            sqlx::query!("UPDATE auth_totp SET last_step = $2 WHERE user_id = $1", user, step)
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
            sqlx::query!("UPDATE auth_totp SET recovery_hashes = $2 WHERE user_id = $1", user, &remaining)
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
    sqlx::query!(
        "UPDATE auth_totp SET failed_attempts = 0, blocked_until = NULL WHERE user_id = $1",
        user,
    )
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
    let enabled: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM auth_totp WHERE user_id = $1 AND secret IS NOT NULL) AS "exists!""#,
        user,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let policy = security_policy::load(connection, user).await?;
    let primary = Methods::one(if ssh_key.is_some() {
        AuthenticationMethod::Ssh
    } else {
        AuthenticationMethod::Password
    });
    if !enabled
        || policy.login.satisfied(primary)
        || !policy
            .login
            .satisfied(primary.with(AuthenticationMethod::Totp))
    {
        return Ok(None);
    }
    if let Some(client) = &client {
        sessions::validate_client(client)?;
    }
    let state = factor(connection, user).await?;
    available(&state)?;
    sqlx::query!("DELETE FROM auth_totp_challenges WHERE expires_at <= $1", sessions::now().to_sqlx() as _)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let count: i64 =
        sqlx::query_scalar!(r#"SELECT count(*) AS "count!" FROM auth_totp_challenges WHERE user_id = $1"#, user)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    if count >= 5 {
        return Err(crate::i18n::status(
            tonic::Code::ResourceExhausted,
            "server-1054a4e1d72b",
        ));
    }
    let server: Uuid =
        sqlx::query_scalar!("SELECT instance_id FROM server_identity WHERE singleton")
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    let token = crypto::token()?;
    sqlx::query!("INSERT INTO auth_totp_challenges (token_hash, user_id, epoch, server_id, client, ssh_key_id, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
        crypto::token_hash(&token)?, user, epoch, server, client.map(sqlx::types::Json) as _, ssh_key, sessions::after(CHALLENGE_SECONDS)?.to_sqlx() as _)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(Some(SecondFactorChallenge {
        token,
        expires_in_seconds: CHALLENGE_SECONDS as u32,
    }))
}

async fn revoke_others(connection: &mut PgConnection, actor: Binding) -> Result<(), Status> {
    sqlx::query!("UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $3) WHERE user_id = $1 AND id <> $2",
        actor.user, actor.session, sessions::now().to_sqlx() as _).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query!("DELETE FROM auth_totp_challenges WHERE user_id = $1", actor.user)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

async fn use_recovery_session(
    connection: &mut PgConnection,
    actor: Binding,
) -> Result<bool, Status> {
    let consumed = sqlx::query!("UPDATE connection_sessions SET recovery_code_grant_expires = NULL WHERE id = $1 AND user_id = $2 AND recovery_code_grant_expires > $3",
        actor.session, actor.user, sessions::now().to_sqlx() as _).execute(connection).await.map_err(crate::error::internal)?;
    if consumed.rows_affected() != 1 {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-41ed685347eb",
        ));
    }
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
        account(&mut tx, actor).await?;
        security_policy::verify_password_on(&mut tx, actor, &body.current_password).await?;
        let state = factor(&mut tx, actor.user).await?;
        if state.secret.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-7afcf582ca71",
            ));
        }
        if operation == Management::Disable {
            security_policy::ensure_removal(&mut tx, actor.user, AuthenticationMethod::Totp)
                .await?;
        }
        let body_had_proof = body.proof.is_some();
        let result = if body.use_recovery_session {
            if operation != Management::ReplaceCodes
                || body.proof.is_some()
                || state.secret.is_none()
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-cdc91910bf5f",
                ));
            }
            use_recovery_session(&mut tx, actor).await
        } else if body.proof.is_some() {
            verify(&mut tx, actor.user, &state, body.proof).await
        } else {
            Ok(false)
        };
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
        if body.use_recovery_session || used_recovery || body_had_proof {
            sqlx::query!(
                "UPDATE connection_sessions SET second_factor_verified_at = $2 WHERE id = $1",
                actor.session,
                sessions::now().to_sqlx() as _,
            )
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        }
        security_policy::require_on(&mut tx, actor, Access::Sensitive, false).await?;
        if operation == Management::Disable {
            sqlx::query!("UPDATE auth_totp SET secret = NULL, pending_secret = NULL, pending_session = NULL, pending_epoch = NULL, pending_expires = NULL, recovery_hashes = '{}', last_step = -1 WHERE user_id = $1", actor.user)
                .execute(&mut *tx).await.map_err(crate::error::internal)?;
        } else {
            sqlx::query!("UPDATE auth_totp SET recovery_hashes = $2 WHERE user_id = $1", actor.user, &hashes)
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        }
        sqlx::query!(
            "UPDATE connection_sessions SET recovery_code_grant_expires = NULL WHERE id = $1",
            actor.session,
        )
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        revoke_others(&mut tx, actor).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        if used_recovery {
            audit::succeeded(
                &self.pool,
                AuthEvent::RecoveryCodeUsed,
                AuthEventRecord::new().subject_user(actor.user, ""),
            )
            .await;
        }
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
    async fn cancel_setup(
        &self,
        mut request: Request<TwoFactorEmpty>,
    ) -> Result<Response<TwoFactorEmpty>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        sqlx::query!("UPDATE auth_totp SET pending_secret = NULL, pending_session = NULL, pending_epoch = NULL, pending_expires = NULL WHERE user_id = $1 AND pending_session = $2", actor.user, actor.session)
            .execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(TwoFactorEmpty {}))
    }
    async fn get_security_settings(
        &self,
        mut request: Request<TwoFactorEmpty>,
    ) -> Result<Response<SecuritySettings>, Status> {
        let actor = if request.metadata().contains_key("authorization") {
            authenticate(&self.pool, &mut request).await?;
            Some(binding(&request)?)
        } else {
            None
        };
        let can_edit = if actor.is_some() {
            crate::auth::rbac::role_of(&self.pool, &request).await? == crate::auth::rbac::SUPERADMIN
        } else {
            false
        };
        let mut connection = self.pool.acquire().await.map_err(crate::error::internal)?;
        Ok(Response::new(
            security_policy::settings_on(&mut connection, actor, can_edit).await?,
        ))
    }
    async fn set_security_settings(
        &self,
        mut request: Request<SetSecuritySettingsRequest>,
    ) -> Result<Response<SecuritySettings>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let body = request.into_inner();
        let scope = SecurityPolicyScope::try_from(body.scope).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-20f2170eb0ed")
        })?;
        let settings = body.policy.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-90e3c8d2d0da")
        })?;
        let policy = Policy::parse(&settings)?;
        let login = settings
            .login_policy
            .as_ref()
            .map(|p| Rule::parse(p))
            .transpose()?;
        if login.as_ref().is_some_and(|rule| {
            !rule.satisfied(Methods::default())
                && rule.satisfied(Methods::one(AuthenticationMethod::Totp))
        }) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-429f11a1d54b",
            ));
        }
        let sensitive = settings
            .sensitive_policy
            .as_ref()
            .map(|p| Rule::parse(p))
            .transpose()?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        sqlx::query!("SELECT singleton FROM auth_security_policy WHERE singleton FOR UPDATE")
            .fetch_optional(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        let role: String = sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", actor.user)
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        let can_edit = role == crate::auth::rbac::SUPERADMIN;
        if scope == SecurityPolicyScope::Server && !can_edit {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-099ffc6117ad",
            ));
        }
        let used_recovery =
            match verify_supplied(&mut tx, actor, &body.current_password, body.proof).await {
                Ok(recovery) => recovery,
                Err(error) => {
                    tx.commit().await.map_err(crate::error::internal)?;
                    return Err(error);
                }
            };
        security_policy::require_on(&mut tx, actor, Access::Sensitive, false).await?;
        match scope {
            SecurityPolicyScope::Server => {
                let login = login.ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-076514ccecd2")
                })?;
                let sensitive = sensitive.ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-83fbdd75a62c")
                })?;
                sqlx::query!("UPDATE auth_security_policy SET allow_persistent_sign_in = $1, idle_seconds = $2,
                    reauthenticate_seconds = $3, refresh_unused_seconds = $4, login_groups = $5, sensitive_groups = $6 WHERE singleton",
                    policy.allow_persistent, policy.idle.map(i64::from), policy.reauthenticate.map(i64::from),
                    i64::from(policy.refresh_unused), sqlx::types::Json(login.values()) as _, sqlx::types::Json(sensitive.values()) as _).execute(&mut *tx).await.map_err(crate::error::internal)?;
            }
            SecurityPolicyScope::User => {
                sqlx::query!("INSERT INTO auth_user_policy (user_id, login_groups, sensitive_groups, allow_persistent_sign_in, idle_seconds, reauthenticate_seconds, refresh_unused_seconds)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (user_id) DO UPDATE SET login_groups = EXCLUDED.login_groups, sensitive_groups = EXCLUDED.sensitive_groups,
                        allow_persistent_sign_in = EXCLUDED.allow_persistent_sign_in, idle_seconds = EXCLUDED.idle_seconds,
                        reauthenticate_seconds = EXCLUDED.reauthenticate_seconds, refresh_unused_seconds = EXCLUDED.refresh_unused_seconds",
                    actor.user, login.map(|p| sqlx::types::Json(p.values())) as _, sensitive.map(|p| sqlx::types::Json(p.values())) as _,
                    policy.allow_persistent, policy.idle.map(i64::from), policy.reauthenticate.map(i64::from),
                    i64::from(policy.refresh_unused)).execute(&mut *tx).await.map_err(crate::error::internal)?;
            }
        }
        let effective = security_policy::load(&mut tx, actor.user).await?;
        if !effective.login.satisfied(effective.available)
            || !effective.sensitive.satisfied(effective.available)
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-9e9c2edb4662",
            ));
        }
        let without_totp = effective.available.without(AuthenticationMethod::Totp);
        if scope == SecurityPolicyScope::Server
            && (!effective.login.satisfied(without_totp)
                || !effective.sensitive.satisfied(without_totp))
        {
            crypto::encryption_key()?;
        }
        let response = security_policy::settings_on(&mut tx, Some(actor), can_edit).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        if used_recovery {
            audit::succeeded(
                &self.pool,
                AuthEvent::RecoveryCodeUsed,
                AuthEventRecord::new().subject_user(actor.user, ""),
            )
            .await;
        }
        audit::succeeded(
            &self.pool,
            AuthEvent::SecuritySettingsChanged,
            AuthEventRecord::new().subject_user(actor.user, ""),
        )
        .await;
        Ok(Response::new(response))
    }
    async fn revoke_other_sessions(
        &self,
        mut request: Request<TwoFactorEmpty>,
    ) -> Result<Response<TwoFactorEmpty>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        security_policy::require_on(&mut tx, actor, Access::Sensitive, false).await?;
        revoke_others(&mut tx, actor).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        audit::succeeded(
            &self.pool,
            AuthEvent::OtherSessionsRevoked,
            AuthEventRecord::new().subject_user(actor.user, ""),
        )
        .await;
        Ok(Response::new(TwoFactorEmpty {}))
    }
    async fn verify_sensitive_action(
        &self,
        mut request: Request<VerifySensitiveActionRequest>,
    ) -> Result<Response<TwoFactorEmpty>, Status> {
        rate_limit::check_login(&request)?;
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let body = request.into_inner();
        if body.current_password.is_empty() && body.proof.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-258d3d3b0566",
            ));
        }
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        account(&mut tx, actor).await?;
        let used_recovery =
            match verify_supplied(&mut tx, actor, &body.current_password, body.proof).await {
                Ok(recovery) => recovery,
                Err(error) => {
                    tx.commit().await.map_err(crate::error::internal)?;
                    audit::failed(
                        &self.pool,
                        AuthEvent::SecondFactorFailed,
                        AuthEventRecord::new().subject_user(actor.user, ""),
                    )
                    .await;
                    return Err(error);
                }
            };
        tx.commit().await.map_err(crate::error::internal)?;
        if used_recovery {
            audit::succeeded(
                &self.pool,
                AuthEvent::RecoveryCodeUsed,
                AuthEventRecord::new().subject_user(actor.user, ""),
            )
            .await;
        }
        audit::succeeded(
            &self.pool,
            AuthEvent::SensitiveActionVerified,
            AuthEventRecord::new()
                .subject_user(actor.user, "")
                .detail(actor.session.to_string()),
        )
        .await;
        Ok(Response::new(TwoFactorEmpty {}))
    }
    async fn get_status(
        &self,
        mut request: Request<TwoFactorStatusRequest>,
    ) -> Result<Response<TwoFactorStatus>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = binding(&request)?;
        let row: Option<(bool, i32)> = sqlx::query!(r#"SELECT secret IS NOT NULL AS "enabled!", cardinality(recovery_hashes) AS "remaining!" FROM auth_totp WHERE user_id = $1"#, actor.user)
            .fetch_optional(&self.pool).await.map(|row| row.map(|row| (row.enabled, row.remaining))).map_err(crate::error::internal)?;
        let (enabled, remaining) = row.unwrap_or((false, 0));
        let can_replace_codes_from_recovery_session: bool = sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM connection_sessions WHERE id = $1 AND user_id = $2 AND recovery_code_grant_expires > $3) AS "exists!""#,
            actor.session, actor.user, sessions::now().to_sqlx() as _).fetch_one(&self.pool).await.map_err(crate::error::internal)?;
        Ok(Response::new(TwoFactorStatus {
            enabled,
            recovery_codes_remaining: remaining.max(0) as u32,
            can_replace_codes_from_recovery_session: enabled
                && can_replace_codes_from_recovery_session,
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
        let (username, _) = account(&mut tx, actor).await?;
        security_policy::verify_password_on(&mut tx, actor, &request.get_ref().current_password)
            .await?;
        security_policy::require_on(&mut tx, actor, Access::Sensitive, true).await?;
        let state = factor(&mut tx, actor.user).await?;
        available(&state)?;
        if state.secret.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-5d3995ccd31c",
            ));
        }
        let secret = totp_rs::Secret::generate();
        let encrypted = crypto::seal(&key, actor.user, secret.as_bytes())?;
        sqlx::query!("UPDATE auth_totp SET pending_secret = $2, pending_expires = $3, pending_session = $4, pending_epoch = $5 WHERE user_id = $1",
            actor.user, encrypted, sessions::after(SETUP_SECONDS)?.to_sqlx() as _, actor.session, actor.epoch).execute(&mut *tx).await.map_err(crate::error::internal)?;
        let server: Uuid =
            sqlx::query_scalar!("SELECT instance_id FROM server_identity WHERE singleton")
                .fetch_one(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
        let (secret, otpauth_uri, qr_png_base64) =
            crypto::provisioning(secret.as_bytes(), &username, server)?;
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
        security_policy::require_on(&mut tx, actor, Access::Sensitive, true).await?;
        let state = factor(&mut tx, actor.user).await?;
        available(&state)?;
        if state.secret.is_some()
            || state.pending_session != Some(actor.session)
            || state.pending_epoch != Some(actor.epoch)
            || state
                .pending_expires
                .is_none_or(|v| v.to_jiff() <= sessions::now())
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-0399fc9821df",
            ));
        }
        let encrypted = state.pending_secret.as_deref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-5fec36559612")
        })?;
        let secret = crypto::open(&crypto::encryption_key()?, actor.user, encrypted)?;
        let Some(step) = crypto::verify(
            &secret,
            &request.get_ref().authenticator_code,
            sessions::now(),
            -1,
        )?
        else {
            let result = failure(&mut tx, actor.user, &state).await;
            tx.commit().await.map_err(crate::error::internal)?;
            return Err(result.unwrap_err());
        };
        let (codes, hashes) = crypto::recovery_codes()?;
        sqlx::query!("UPDATE auth_totp SET secret = pending_secret, pending_secret = NULL, pending_session = NULL, pending_epoch = NULL, pending_expires = NULL, last_step = $2, recovery_hashes = $3, failed_attempts = 0, blocked_until = NULL WHERE user_id = $1",
            actor.user, step, &hashes).execute(&mut *tx).await.map_err(crate::error::internal)?;
        revoke_others(&mut tx, actor).await?;
        sqlx::query!("UPDATE connection_sessions SET second_factor_verified_at = $2, recovery_code_grant_expires = NULL WHERE id = $1",
            actor.session, sessions::now().to_sqlx() as _).execute(&mut *tx).await.map_err(crate::error::internal)?;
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
        sqlx::query!("DELETE FROM auth_totp_challenges WHERE token_hash = $1", hash)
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
        let user: Uuid = sqlx::query_scalar!(
            "SELECT user_id FROM auth_totp_challenges WHERE token_hash = $1 AND expires_at > $2",
            &hash,
            sessions::now().to_sqlx() as _,
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(rejected)?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        let (epoch, username, role, timezone, phone_country): (i32, String, String, String, String) = sqlx::query!("SELECT token_epoch, username, role, timezone, phone_country FROM users WHERE id = $1 FOR UPDATE", user)
            .fetch_optional(&mut *tx).await.map(|row| row.map(|row| (row.token_epoch, row.username, row.role, row.timezone, row.phone_country))).map_err(crate::error::internal)?.ok_or_else(rejected)?;
        let challenge: Option<(i32, Uuid, Option<sqlx::types::Json<ClientInfo>>, Option<Uuid>)> = sqlx::query!(r#"SELECT epoch, server_id, client AS "client: sqlx::types::Json<ClientInfo>", ssh_key_id FROM auth_totp_challenges WHERE token_hash = $1 AND expires_at > $2 FOR UPDATE"#,
            &hash, sessions::now().to_sqlx() as _).fetch_optional(&mut *tx).await.map(|row| row.map(|row| (row.epoch, row.server_id, row.client, row.ssh_key_id))).map_err(crate::error::internal)?;
        let (expected_epoch, server, client, ssh_key) = challenge.ok_or_else(rejected)?;
        let current_server: Uuid =
            sqlx::query_scalar!("SELECT instance_id FROM server_identity WHERE singleton FOR SHARE")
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
        sqlx::query!("DELETE FROM auth_totp_challenges WHERE token_hash = $1", hash)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        let client = client.map(|v| v.0);
        let mut session = sessions::issue_on(&mut tx, user, epoch, client.clone()).await?;
        sqlx::query!("UPDATE connection_sessions SET second_factor_verified_at = $2, recovery_code_grant_expires = $3 WHERE id = $1",
            Uuid::parse_str(&session.session_id).map_err(crate::error::internal)?, sessions::now().to_sqlx() as _, recovery.then(|| sessions::after(300)).transpose()?.map(|time| time.to_sqlx()) as _).execute(&mut *tx).await.map_err(crate::error::internal)?;
        if let Some(key) = ssh_key {
            let exists: bool = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM auth_ssh_keys WHERE id = $1 AND user_id = $2) AS "exists!""#,
                key,
                user,
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
            if !exists {
                return Err(rejected());
            }
            sqlx::query!(
                "INSERT INTO auth_ssh_key_sessions (session_id, key_id) VALUES ($1, $2)",
                Uuid::parse_str(&session.session_id).map_err(crate::error::internal)?,
                key,
            )
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
            sqlx::query!(
                "UPDATE auth_ssh_keys SET last_used_at = $2 WHERE id = $1",
                key,
                sessions::now().to_sqlx() as _,
            )
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        }
        sessions::authenticated_on(&mut tx, user, epoch, &mut session, ssh_key).await?;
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
            audit::succeeded(
                &self.pool,
                AuthEvent::SshKeyLogin,
                AuthEventRecord::new()
                    .subject_user(user, &username)
                    .detail(&session.session_id),
            )
            .await;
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
