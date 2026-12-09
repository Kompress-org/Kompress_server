use common::{
    proto::kompress::{
        connection_management::ClientInfo,
        ssh_auth::{Challenge, Purpose},
    },
    ssh_auth,
};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Binding {
    pub user: Uuid,
    pub session: Uuid,
    pub epoch: i32,
}
pub enum Intent {
    Login { key_id: Uuid, client: ClientInfo },
    Register { label: String, binding: Binding },
    Verify { key_id: Uuid, binding: Binding },
}
pub struct Flow {
    pub user: Uuid,
    pub epoch: i32,
    pub key: ssh_auth::PublicKey,
    pub challenge: Challenge,
    pub intent: Intent,
    pub deadline: Instant,
}
impl Flow {
    pub fn new(
        server: Uuid,
        user: Uuid,
        epoch: i32,
        key: ssh_auth::PublicKey,
        intent: Intent,
    ) -> Self {
        let purpose = match &intent {
            Intent::Login { .. } => Purpose::Login,
            Intent::Register { .. } => Purpose::Register,
            Intent::Verify { .. } => Purpose::Verify,
        };
        Self {
            user,
            epoch,
            challenge: Challenge {
                id: Uuid::new_v4().to_string(),
                server_id: server.to_string(),
                user_id: user.to_string(),
                fingerprint: ssh_auth::fingerprint(&key),
                purpose: purpose as i32,
                nonce: [
                    Uuid::new_v4().as_bytes().as_slice(),
                    Uuid::new_v4().as_bytes().as_slice(),
                ]
                .concat(),
                expires_in_seconds: ssh_auth::LIFETIME_SECONDS,
            },
            key,
            intent,
            deadline: Instant::now() + Duration::from_secs(ssh_auth::LIFETIME_SECONDS.into()),
        }
    }
    fn binding(&self) -> Option<Binding> {
        match &self.intent {
            Intent::Register { binding, .. } | Intent::Verify { binding, .. } => Some(*binding),
            _ => None,
        }
    }
}
#[derive(Default)]
pub struct Flows {
    entries: HashMap<Uuid, Flow>,
}
impl Flows {
    pub fn insert(&mut self, flow: Flow) -> Result<Challenge, Status> {
        self.entries
            .retain(|_, flow| flow.deadline > Instant::now());
        if self.entries.len() >= 512
            || self
                .entries
                .values()
                .filter(|f| f.user == flow.user)
                .count()
                >= 5
        {
            return Err(crate::i18n::status(
                tonic::Code::ResourceExhausted,
                "server-a5e6d90b173c",
            ));
        }
        let challenge = flow.challenge.clone();
        self.entries.insert(
            Uuid::parse_str(&challenge.id).map_err(crate::error::internal)?,
            flow,
        );
        Ok(challenge)
    }
    pub fn take(&mut self, id: &str, binding: Option<Binding>) -> Result<Flow, Status> {
        let id = Uuid::parse_str(id).map_err(|_| rejected())?;
        let flow = self.entries.get(&id).ok_or_else(rejected)?;
        if flow.binding() != binding {
            return Err(rejected());
        }
        let flow = self.entries.remove(&id).ok_or_else(rejected)?;
        if flow.deadline <= Instant::now() {
            return Err(rejected());
        }
        Ok(flow)
    }
}
pub fn rejected() -> Status {
    crate::i18n::status(tonic::Code::Unauthenticated, "server-e068391b57cc")
}
