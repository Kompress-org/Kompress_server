use std::sync::{Arc, Mutex, MutexGuard};
use common::proto::komp_ac::passkeys::*;
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use tonic::{Request, Status};
use uuid::Uuid;
use webauthn_rs::prelude::*;

use crate::{auth::{audit::{self, AuthEvent, AuthEventRecord}, identity::verify_password}, connection_management::sessions};
use super::{config::Config, flows::{self, Ceremony, Flow, Flows, Intent}, proofs::{self, Binding}};

pub struct Passkeys {
    pub pool: PgPool,
    pub config: Config,
    pub server: Uuid,
    webauthn: Webauthn,
    flows: Mutex<Flows>,
}

#[derive(sqlx::FromRow)]
struct User {
    id: Uuid,
    username: String,
    password_hash: Option<String>,
    role: String,
    timezone: String,
    phone_country: String,
    token_epoch: i32,
    passkey_version: i64,
}

impl Passkeys {
    pub async fn new(pool: PgPool) -> Result<Arc<Self>, Status> {
        let server = sessions::server_id(&pool).await?;
        let config = Config::for_server(server)?;
        let webauthn = config.webauthn()?;
        let mut tx = pool.begin().await.map_err(crate::error::internal)?;
        sqlx::query("INSERT INTO auth_passkey_relying_party (singleton, rp_id) VALUES (true, $1) ON CONFLICT DO NOTHING")
            .bind(&config.rp_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
        let old: String = sqlx::query_scalar("SELECT rp_id FROM auth_passkey_relying_party WHERE singleton FOR UPDATE")
            .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
        if old != config.rp_id {
            let enrolled: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM auth_passkeys)")
                .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
            if enrolled { return Err(Status::failed_precondition("The passkey domain cannot change while credentials are enrolled")); }
            sqlx::query("UPDATE auth_passkey_relying_party SET rp_id = $1 WHERE singleton")
                .bind(&config.rp_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Arc::new(Self { pool, config, server, webauthn, flows: Mutex::new(Flows::default()) }))
    }

    fn flows(&self) -> Result<MutexGuard<'_, Flows>, Status> {
        self.flows.lock().map_err(|_| crate::error::internal("Passkey flow lock failed"))
    }

    async fn user(&self, id: Uuid) -> Result<User, Status> {
        sqlx::query_as("SELECT id, username, password_hash, role, timezone, phone_country, token_epoch, passkey_version FROM users WHERE id = $1")
            .bind(id).fetch_optional(&self.pool).await.map_err(crate::error::internal)?
            .ok_or_else(flows::expired)
    }

    async fn keys(&self, user: Uuid) -> Result<Vec<Passkey>, Status> {
        let records: Vec<String> = sqlx::query_scalar("SELECT credential FROM auth_passkeys WHERE user_id = $1 ORDER BY id")
            .bind(user).fetch_all(&self.pool).await.map_err(crate::error::internal)?;
        records.iter().map(|record| serde_json::from_str(record).map_err(crate::error::internal)).collect()
    }

    fn start_authentication(&self, user: User, keys: Vec<Passkey>, binding: Option<Binding>, intent: Intent) -> Result<PasskeyChallenge, Status> {
        if keys.is_empty() { return Err(Status::unauthenticated("Unable to start passkey authentication")); }
        let (options, state) = self.webauthn.start_passkey_authentication(&keys)
            .map_err(crate::error::internal)?;
        let options = serde_json::to_value(options).map_err(crate::error::internal)?;
        self.flows()?.insert(self.server, Flow::new(user.id, user.username, user.token_epoch, user.passkey_version,
            binding, intent, Ceremony::Authentication { state, issued_keys: keys }, options))
    }

    pub async fn begin_login(&self, request: BeginLoginRequest) -> Result<PasskeyChallenge, Status> {
        if request.identifier.is_empty() || request.identifier.len() > 320 {
            return Err(Status::invalid_argument("Enter a username or email"));
        }
        let client = request.client.ok_or_else(|| Status::invalid_argument("Client details are required"))?;
        sessions::validate_client(&client)?;
        let mut users: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM users WHERE username = $1 OR email = $1")
            .bind(&request.identifier).fetch_all(&self.pool).await.map_err(crate::error::internal)?;
        if users.len() != 1 { return Err(Status::unauthenticated("Unable to start passkey authentication")); }
        let id = users.pop().ok_or_else(flows::expired)?;
        self.start_authentication(self.user(id).await?, self.keys(id).await?, None, Intent::Login(client))
    }

    pub async fn begin_registration(&self, request: Request<BeginRegistrationRequest>) -> Result<PasskeyChallenge, Status> {
        let binding = Binding::from_request(&request)?;
        let label = request.get_ref().label.trim();
        if label.is_empty() || label.len() > 120 || label.chars().any(char::is_control) {
            return Err(Status::invalid_argument("Passkey name must contain 1–120 bytes without control characters"));
        }
        let user = self.user(binding.user).await?;
        let keys = self.keys(user.id).await?;
        if keys.len() >= 20 { return Err(Status::resource_exhausted("An account can have at most 20 passkeys")); }
        if keys.is_empty() {
            let password = &request.get_ref().current_password;
            let password_hash = user.password_hash.as_deref()
                .ok_or_else(|| Status::failed_precondition("Set an account password before enrolling your first passkey"))?;
            if password.is_empty() || password.len() > 1024 || !verify_password(password, password_hash).await
                .map_err(crate::error::internal)? {
                return Err(Status::unauthenticated("Current password is incorrect"));
            }
        } else {
            proofs::require(&self.pool, &request, Purpose::AddPasskey).await?;
        }
        let (options, state) = self.webauthn.start_passkey_registration(user.id, &user.username, &user.username,
            Some(keys.iter().map(|key| key.cred_id().clone()).collect())).map_err(crate::error::internal)?;
        self.flows()?.insert(self.server, Flow::new(user.id, user.username, user.token_epoch, user.passkey_version,
            Some(binding), Intent::Register { label: label.to_string() }, Ceremony::Registration(state),
            serde_json::to_value(options).map_err(crate::error::internal)?))
    }

    pub async fn begin_verification(&self, request: Request<BeginVerificationRequest>) -> Result<PasskeyChallenge, Status> {
        let binding = Binding::from_request(&request)?;
        let payload = request.into_inner();
        let purpose = proofs::purpose(payload.purpose)?;
        if payload.request_hash.len() != 32 { return Err(Status::invalid_argument("Invalid operation binding")); }
        self.start_authentication(self.user(binding.user).await?, self.keys(binding.user).await?, Some(binding),
            Intent::Verify { purpose, request_hash: payload.request_hash })
    }

    pub async fn finish_request(&self, request: FinishRequest, binding: Option<Binding>) -> Result<FinishResponse, Status> {
        let reference = request.flow.ok_or_else(flows::expired)?;
        let id = Uuid::parse_str(&reference.id).map_err(|_| flows::expired())?;
        let flow = self.flows()?.take(id, &reference.completion_token, binding)?;
        let event = match &flow.intent { Intent::Register { .. } => AuthEvent::PasskeyRegistered, Intent::Login(_) => AuthEvent::PasskeyLogin, Intent::Verify { .. } => AuthEvent::PasskeyVerified };
        let user = flow.user;
        let result = async {
            if request.credential_json.len() > 60 * 1024 { return Err(Status::invalid_argument("Passkey response is too large")); }
            let credential = serde_json::from_str(&request.credential_json).map_err(|_| flows::expired())?;
            self.finish(flow, credential).await
        }.await;
        audit::record(&self.pool, event, result.is_ok(), AuthEventRecord::new().subject_user(user, "")).await;
        result
    }

    async fn finish(&self, flow: Flow, credential: Value) -> Result<FinishResponse, Status> {
        let Flow { user, epoch, version, binding, intent, ceremony, .. } = flow;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        self.check_current(&mut tx, user, epoch, version, binding).await?;
        match (ceremony, &intent) {
            (Ceremony::Registration(state), Intent::Register { label }) => {
                let response: RegisterPublicKeyCredential = serde_json::from_value(credential).map_err(|_| flows::expired())?;
                let key = self.webauthn.finish_passkey_registration(&response, &state).map_err(|_| flows::expired())?;
                sqlx::query("INSERT INTO auth_passkeys (id, user_id, credential_id, credential, label, created_at) VALUES ($1, $2, $3, $4, $5, $6)")
                    .bind(Uuid::new_v4()).bind(user).bind(key.cred_id().as_ref() as &[u8])
                    .bind(serde_json::to_string(&key).map_err(crate::error::internal)?).bind(label).bind(sessions::now())
                    .execute(&mut *tx).await.map_err(crate::error::internal)?;
                sqlx::query("UPDATE users SET passkey_version = passkey_version + 1 WHERE id = $1")
                    .bind(user).execute(&mut *tx).await.map_err(crate::error::internal)?;
            }
            (Ceremony::Authentication { state, issued_keys }, Intent::Login(_) | Intent::Verify { .. }) => {
                let response: PublicKeyCredential = serde_json::from_value(credential).map_err(|_| flows::expired())?;
                let result = self.webauthn.finish_passkey_authentication(&response, &state).map_err(|_| flows::expired())?;
                if !result.user_verified() { return Err(flows::expired()); }
                let record: String = sqlx::query_scalar("SELECT credential FROM auth_passkeys WHERE user_id = $1 AND credential_id = $2 FOR UPDATE")
                    .bind(user).bind(result.cred_id().as_ref() as &[u8]).fetch_optional(&mut *tx).await
                    .map_err(crate::error::internal)?.ok_or_else(flows::expired)?;
                let mut current: Passkey = serde_json::from_str(&record).map_err(crate::error::internal)?;
                // Do not overwrite newer counters or backup flags from a concurrent ceremony.
                let issued = issued_keys.iter().find(|issued| issued.cred_id() == current.cred_id()).ok_or_else(flows::expired)?;
                if serde_json::to_value(issued).map_err(crate::error::internal)?
                    != serde_json::to_value(&current).map_err(crate::error::internal)? {
                    return Err(flows::expired());
                }
                if current.update_credential(&result).is_none() { return Err(flows::expired()); }
                sqlx::query("UPDATE auth_passkeys SET credential = $3, last_used_at = $4 WHERE user_id = $1 AND credential_id = $2")
                    .bind(user).bind(result.cred_id().as_ref() as &[u8])
                    .bind(serde_json::to_string(&current).map_err(crate::error::internal)?).bind(sessions::now())
                    .execute(&mut *tx).await.map_err(crate::error::internal)?;
            }
            _ => return Err(flows::expired()),
        }
        let mut response = FinishResponse::default();
        match intent {
            Intent::Login(client) => {
                response.session = Some(sessions::issue_on(&mut tx, user, epoch, Some(client)).await?);
                let account: User = sqlx::query_as("SELECT id, username, password_hash, role, timezone, phone_country, token_epoch, passkey_version FROM users WHERE id = $1")
                    .bind(user).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
                response.user = Some(PasskeyUser { id: account.id.to_string(), username: account.username, role: account.role, timezone: account.timezone, phone_country: account.phone_country });
            }
            Intent::Verify { purpose, request_hash } => {
                let binding = binding.ok_or_else(flows::expired)?;
                let token = proofs::secret();
                sqlx::query("INSERT INTO auth_passkey_proofs (token_hash, user_id, session_id, epoch, passkey_version, purpose, request_hash, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
                    .bind(proofs::secret_hash(&token)?).bind(user).bind(binding.session).bind(epoch)
                    .bind(version).bind(purpose as i32).bind(request_hash).bind(sessions::now() + 120)
                    .execute(&mut *tx).await.map_err(crate::error::internal)?;
                response.proof = token;
            }
            Intent::Register { .. } => {}
        }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(response)
    }

    async fn check_current(&self, connection: &mut PgConnection, user: Uuid, epoch: i32, version: i64, binding: Option<Binding>) -> Result<(), Status> {
        // Serialize with identity reset so an enrollment cannot commit under an old relying party.
        let server: Uuid = sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton FOR SHARE")
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if server != self.server { return Err(flows::expired()); }
        let current: Option<(i32, i64)> = sqlx::query_as("SELECT token_epoch, passkey_version FROM users WHERE id = $1 FOR UPDATE")
            .bind(user).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
        if current != Some((epoch, version)) { return Err(flows::expired()); }
        if let Some(binding) = binding {
            if binding.user != user || binding.epoch != epoch { return Err(flows::expired()); }
            let live: Option<Uuid> = sqlx::query_scalar(
                "SELECT id FROM connection_sessions WHERE id = $1 AND user_id = $2 AND epoch = $3
                 AND server_id = $4 AND revoked_at IS NULL AND expires_at > $5 AND last_activity_at + idle_seconds > $5
                 FOR SHARE")
                .bind(binding.session).bind(user).bind(epoch).bind(server).bind(sessions::now())
                .fetch_optional(connection).await.map_err(crate::error::internal)?;
            if live.is_none() { return Err(flows::expired()); }
        }
        Ok(())
    }

    pub fn cancel(&self, request: FlowReference, binding: Option<Binding>) -> Result<(), Status> {
        let id = Uuid::parse_str(&request.id).map_err(|_| flows::expired())?;
        self.flows()?.take(id, &request.completion_token, binding)?;
        Ok(())
    }

    pub async fn list(&self, binding: Binding) -> Result<PasskeyList, Status> {
        let rows: Vec<(Uuid, String, i64, Option<i64>)> = sqlx::query_as("SELECT id, label, created_at, last_used_at FROM auth_passkeys WHERE user_id = $1 ORDER BY created_at, id")
            .bind(binding.user).fetch_all(&self.pool).await.map_err(crate::error::internal)?;
        Ok(PasskeyList { passkeys: rows.into_iter().map(|(id, label, created_at_unix_seconds, last_used_at_unix_seconds)| PasskeyInfo {
            id: id.to_string(), label, created_at_unix_seconds, last_used_at_unix_seconds,
        }).collect() })
    }

    pub async fn remove(&self, request: Request<RemovePasskeyRequest>) -> Result<(), Status> {
        let binding = Binding::from_request(&request)?;
        let id = Uuid::parse_str(&request.get_ref().id).map_err(|_| Status::invalid_argument("Invalid passkey ID"))?;
        let mut tx = self.pool.begin().await.map_err(crate::error::internal)?;
        sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
            .bind(binding.user).execute(&mut *tx).await.map_err(crate::error::internal)?;
        proofs::consume(&mut tx, &request, binding, Purpose::RemovePasskey).await?;
        let removed = sqlx::query("DELETE FROM auth_passkeys WHERE id = $1 AND user_id = $2")
            .bind(id).bind(binding.user).execute(&mut *tx).await.map_err(crate::error::internal)?;
        if removed.rows_affected() != 1 { return Err(Status::not_found("Passkey not found")); }
        sqlx::query("UPDATE users SET token_epoch = token_epoch + 1, passkey_version = passkey_version + 1 WHERE id = $1")
            .bind(binding.user).execute(&mut *tx).await.map_err(crate::error::internal)?;
        sqlx::query("UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $2) WHERE user_id = $1")
            .bind(binding.user).bind(sessions::now()).execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        audit::succeeded(&self.pool, AuthEvent::PasskeyRemoved, AuthEventRecord::new().subject_user(binding.user, "").detail(id.to_string())).await;
        Ok(())
    }
}
