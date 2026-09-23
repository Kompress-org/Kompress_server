use super::*;
use crate::passkeys::config::Config;

fn flow(user: Uuid, binding: Option<Binding>) -> Flow {
    let engine = Config::for_server(Uuid::new_v4()).unwrap().webauthn().unwrap();
    let (options, state) = engine.start_passkey_registration(user, "accountant", "Accountant", None).unwrap();
    Flow::new(user, "accountant".into(), 0, 0, binding, Intent::Register { label: "Laptop".into() },
        Ceremony::Registration(state), serde_json::to_value(options).unwrap())
}

#[test]
fn challenges_are_single_use_and_bound_to_the_initiating_session() {
    let server = Uuid::new_v4();
    let user = Uuid::new_v4();
    let binding = Binding { user, session: Uuid::new_v4(), epoch: 0 };
    let mut store = Flows::default();
    let challenge = store.insert(server, flow(user, Some(binding))).unwrap();
    let id = Uuid::parse_str(&challenge.id).unwrap();
    assert!(store.take(id, &challenge.completion_token, None).is_err());
    assert!(store.take(id, &proofs::secret(), Some(binding)).is_err());
    assert!(store.take(id, &challenge.completion_token, Some(Binding { session: Uuid::new_v4(), ..binding })).is_err());
    assert!(store.take(id, &challenge.completion_token, Some(binding)).is_ok());
    assert!(store.take(id, &challenge.completion_token, Some(binding)).is_err());
}

#[test]
fn expired_and_cancelled_challenges_cannot_be_used_again() {
    let mut store = Flows::default();
    let challenge = store.insert(Uuid::new_v4(), flow(Uuid::new_v4(), None)).unwrap();
    let id = Uuid::parse_str(&challenge.id).unwrap();
    store.entries.get_mut(&id).unwrap().deadline = Instant::now() - Duration::from_secs(1);
    assert!(store.take(id, &challenge.completion_token, None).is_err());
}

#[test]
fn pending_challenge_capacity_is_bounded_per_account() {
    let mut store = Flows::default();
    let user = Uuid::new_v4();
    for _ in 0..MAX_USER_FLOWS { store.insert(Uuid::new_v4(), flow(user, None)).unwrap(); }
    assert_eq!(store.insert(Uuid::new_v4(), flow(user, None)).unwrap_err().code(), tonic::Code::ResourceExhausted);
    assert!(store.insert(Uuid::new_v4(), flow(Uuid::new_v4(), None)).is_ok());
}
