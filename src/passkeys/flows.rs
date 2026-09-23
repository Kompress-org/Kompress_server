use std::{collections::HashMap, time::{Duration, Instant}};
use common::proto::komp_ac::{connection_management::ClientInfo, passkeys::{PasskeyChallenge, CeremonyKind, Purpose}};
use serde_json::Value;
use tonic::Status;
use uuid::Uuid;
use webauthn_rs::prelude::{Passkey, PasskeyAuthentication, PasskeyRegistration};
use super::proofs::{self, Binding};

pub const LIFETIME: Duration = Duration::from_secs(180);
const MAX_FLOWS: usize = 512;
const MAX_USER_FLOWS: usize = 5;

pub enum Intent {
    Login(ClientInfo),
    Register { label: String },
    Verify { purpose: Purpose, request_hash: Vec<u8> },
}

pub enum Ceremony {
    Registration(PasskeyRegistration),
    Authentication { state: PasskeyAuthentication, issued_keys: Vec<Passkey> },
}

pub struct Flow {
    pub user: Uuid,
    pub username: String,
    pub epoch: i32,
    pub version: i64,
    pub binding: Option<Binding>,
    pub intent: Intent,
    pub ceremony: Ceremony,
    pub options: Value,
    pub deadline: Instant,
    token_hash: Vec<u8>,
}

#[derive(Default)]
pub struct Flows { entries: HashMap<Uuid, Flow> }

impl Flows {
    pub fn insert(&mut self, server: Uuid, mut flow: Flow) -> Result<PasskeyChallenge, Status> {
        self.entries.retain(|_, flow| flow.deadline > Instant::now());
        if self.entries.len() >= MAX_FLOWS
            || self.entries.values().filter(|entry| entry.user == flow.user).count() >= MAX_USER_FLOWS {
            return Err(Status::resource_exhausted("Too many pending passkey requests; try again later"));
        }
        let id = Uuid::new_v4();
        let token = proofs::secret();
        flow.token_hash = proofs::secret_hash(&token)?;
        let (kind, action) = match &flow.intent {
            Intent::Register { label } => (CeremonyKind::Registration, format!("Add passkey: {label}")),
            Intent::Login(client) => (CeremonyKind::Authentication, format!("Sign in on {}", client.device_label)),
            Intent::Verify { purpose, .. } => (CeremonyKind::Authentication, proofs::label(*purpose).to_string()),
        };
        let challenge = PasskeyChallenge { id: id.to_string(), completion_token: token,
            server_id: server.to_string(), kind: kind as i32, username: flow.username.clone(), action,
            options_json: serde_json::to_string(&flow.options).map_err(crate::error::internal)?, expires_in_seconds: LIFETIME.as_secs() as u32 };
        self.entries.insert(id, flow);
        Ok(challenge)
    }

    /// Consumed before parsing or verifying the response, including failed attempts.
    pub fn take(&mut self, id: Uuid, secret: &str, binding: Option<Binding>) -> Result<Flow, Status> {
        let hash = proofs::secret_hash(secret)?;
        let flow = self.entries.get(&id).ok_or_else(expired)?;
        if flow.deadline <= Instant::now() || flow.token_hash != hash { return Err(expired()); }
        if flow.binding != binding { return Err(Status::unauthenticated("Passkey request belongs to a different session")); }
        self.entries.remove(&id).ok_or_else(expired)
    }
}

impl Flow {
    pub fn new(user: Uuid, username: String, epoch: i32, version: i64, binding: Option<Binding>, intent: Intent, ceremony: Ceremony, options: Value) -> Self {
        Self { user, username, epoch, version, binding, intent, ceremony, options,
            deadline: Instant::now() + LIFETIME, token_hash: Vec::new() }
    }
}

pub fn expired() -> Status { Status::unauthenticated("Passkey request expired, failed, or was already used") }

#[cfg(test)]
mod tests;
