use super::flows::{Binding, Flow, Flows, Intent};
use common::{proto::kompress::connection_management::ClientInfo, ssh_auth};
use ssh_key::{PrivateKey, private::Ed25519Keypair};
use std::time::{Duration, Instant};
use uuid::Uuid;

fn key() -> PrivateKey {
    Ed25519Keypair::from_seed(&[42; 32]).into()
}
fn flow(user: Uuid, binding: Option<Binding>) -> Flow {
    let intent = match binding {
        Some(binding) => Intent::Register {
            label: "test".into(),
            binding,
        },
        None => Intent::Login {
            key_id: Uuid::new_v4(),
            client: ClientInfo::default(),
        },
    };
    Flow::new(Uuid::new_v4(), user, 0, key().public_key().clone(), intent)
}
#[test]
fn challenges_can_only_be_taken_once_and_expire() {
    let mut flows = Flows::default();
    let challenge = flows.insert(flow(Uuid::new_v4(), None)).unwrap();
    flows.take(&challenge.id, None).unwrap();
    assert!(flows.take(&challenge.id, None).is_err());
    let mut expired = flow(Uuid::new_v4(), None);
    expired.deadline = Instant::now() - Duration::from_secs(1);
    let challenge = flows.insert(expired).unwrap();
    assert!(flows.take(&challenge.id, None).is_err());
    assert!(flows.take("invalid", None).is_err());
}
#[test]
fn registration_is_bound_to_the_initiating_account_session_and_epoch() {
    let binding = Binding {
        user: Uuid::new_v4(),
        session: Uuid::new_v4(),
        epoch: 0,
    };
    let mut flows = Flows::default();
    let challenge = flows.insert(flow(binding.user, Some(binding))).unwrap();
    for other in [
        None,
        Some(Binding {
            session: Uuid::new_v4(),
            ..binding
        }),
        Some(Binding {
            user: Uuid::new_v4(),
            ..binding
        }),
        Some(Binding {
            epoch: 1,
            ..binding
        }),
    ] {
        assert!(flows.take(&challenge.id, other).is_err());
    }
    flows.take(&challenge.id, Some(binding)).unwrap();
}
#[test]
fn account_and_global_pending_limits_are_bounded() {
    let mut flows = Flows::default();
    let user = Uuid::new_v4();
    for _ in 0..5 {
        flows.insert(flow(user, None)).unwrap();
    }
    assert!(flows.insert(flow(user, None)).is_err());
    for _ in 5..512 {
        flows.insert(flow(Uuid::new_v4(), None)).unwrap();
    }
    assert!(flows.insert(flow(Uuid::new_v4(), None)).is_err());
}
#[test]
fn signatures_do_not_authorize_another_flow() {
    let private = key();
    let user = Uuid::new_v4();
    let first = flow(user, None);
    let second = flow(user, None);
    let signature = private
        .sign(
            ssh_auth::NAMESPACE,
            ssh_auth::HashAlg::Sha512,
            &ssh_auth::message(&first.challenge).unwrap(),
        )
        .unwrap()
        .to_pem(ssh_auth::LineEnding::LF)
        .unwrap();
    ssh_auth::verify(private.public_key(), &first.challenge, &signature).unwrap();
    assert!(ssh_auth::verify(private.public_key(), &second.challenge, &signature).is_err());
}
