use common::proto::komp_ac::passkeys::Purpose;
use prost::Message;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool};
use tonic::{Request, Status};
use uuid::Uuid;

use crate::auth::{jwt::Claims, rbac};
use crate::connection_management::{SessionId, sessions::now};

pub const HEADER: &str = "x-komp-passkey-proof";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Binding {
    pub user: Uuid,
    pub session: Uuid,
    pub epoch: i32,
}

impl Binding {
    pub fn from_request<T>(request: &Request<T>) -> Result<Self, Status> {
        let Claims { sub, epoch, .. } = rbac::claims(request)?;
        let session = request.extensions().get::<SessionId>()
            .ok_or_else(|| Status::unauthenticated("A device session is required"))?.0;
        Ok(Self { user: *sub, session, epoch: *epoch })
    }
}

pub fn purpose(value: i32) -> Result<Purpose, Status> {
    match Purpose::try_from(value) {
        Ok(Purpose::Unspecified) | Err(_) => Err(Status::invalid_argument("Invalid fresh-authentication purpose")),
        Ok(value) => Ok(value),
    }
}

pub fn label(purpose: Purpose) -> &'static str {
    match purpose {
        Purpose::AddPasskey => "Add a passkey",
        Purpose::RemovePasskey => "Remove a passkey and sign out all devices",
        Purpose::ChangePassword => "Change your password",
        Purpose::ResetPassword => "Reset another user's password",
        Purpose::AddRole => "Create a role",
        Purpose::RemoveRole => "Remove a role",
        Purpose::AssignRole => "Change a user's role",
        Purpose::GrantPermission => "Grant a permission",
        Purpose::RevokePermission => "Revoke a permission",
        Purpose::Unspecified => "Invalid operation",
    }
}

pub fn hash<T: Message>(body: &T) -> Vec<u8> { Sha256::digest(body.encode_to_vec()).to_vec() }

pub fn secret() -> String { format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()) }

pub fn secret_hash(value: &str) -> Result<Vec<u8>, Status> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Status::unauthenticated("Invalid passkey authorization"));
    }
    Ok(Sha256::digest(value.as_bytes()).to_vec())
}

pub async fn has_passkeys(pool: &PgPool, user: Uuid) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM auth_passkeys WHERE user_id = $1)")
        .bind(user).fetch_one(pool).await.map_err(crate::error::internal)
}

/// Enforced at the server boundary, even when the caller bypasses the native clients.
pub async fn require<T: Message>(pool: &PgPool, request: &Request<T>, purpose: Purpose) -> Result<(), Status> {
    let binding = Binding::from_request(request)?;
    if !has_passkeys(pool, binding.user).await? { return Ok(()); }
    let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
    consume(&mut connection, request, binding, purpose).await
}

pub async fn consume<T: Message>(connection: &mut PgConnection, request: &Request<T>, binding: Binding, purpose: Purpose) -> Result<(), Status> {
    let missing = || Status::permission_denied("Fresh passkey authentication is required for this operation");
    let token = request.metadata().get(HEADER).and_then(|value| value.to_str().ok()).ok_or_else(missing)?;
    let deleted = sqlx::query(
        "DELETE FROM auth_passkey_proofs p USING users u, connection_sessions s, server_identity i
         WHERE p.token_hash = $1 AND p.user_id = $2 AND p.session_id = $3 AND p.epoch = $4
           AND p.purpose = $5 AND p.request_hash = $6 AND p.expires_at > $7
           AND u.id = p.user_id AND u.token_epoch = p.epoch AND u.passkey_version = p.passkey_version
           AND s.id = p.session_id AND s.user_id = p.user_id AND s.epoch = p.epoch
           AND s.revoked_at IS NULL AND s.expires_at > $7 AND s.last_activity_at + s.idle_seconds > $7
           AND i.singleton AND s.server_id = i.instance_id")
        .bind(secret_hash(token)?).bind(binding.user).bind(binding.session).bind(binding.epoch)
        .bind(purpose as i32).bind(hash(request.get_ref())).bind(now())
        .execute(connection).await.map_err(crate::error::internal)?;
    if deleted.rows_affected() != 1 { return Err(missing()); }
    Ok(())
}
