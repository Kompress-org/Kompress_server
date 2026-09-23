use std::sync::Arc;
use common::proto::komp_ac::{connection_management::{ClientInfo, ClientKind}, passkeys::*};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tonic::Request;
use uuid::Uuid;
use webauthn_authenticator_rs::{AuthenticatorBackend, softpasskey::SoftPasskey};
use webauthn_rs::prelude::{CreationChallengeResponse, RequestChallengeResponse, Url};
use super::{Passkeys, proofs::{self, Binding}};
use crate::{auth::jwt, connection_management::{SessionId, sessions}};

const PASSWORD: &str = "passkey-test-password";
type Authenticator = SoftPasskey;

// Only the database selected by the active environment is opened. The single
// connection uses pg_temp exclusively; these tests never migrate an application
// schema or create another database.
async fn fixture() -> (Arc<Passkeys>, Binding, Authenticator) {
    let config = crate::db::DatabaseConfig::from_env().expect("Load the active .env before running passkey tests");
    let options = PgConnectOptions::new().host(&config.host).port(config.port)
        .username(&config.username).password(&config.password).database(&config.database_name);
    let pool = PgPoolOptions::new().max_connections(1).max_lifetime(None).idle_timeout(None)
        .after_connect(|connection, _| Box::pin(async move {
            sqlx::query("SET search_path = pg_temp").execute(connection).await?;
            Ok(())
        })).connect_with(options).await.unwrap();
    sqlx::raw_sql("CREATE TEMP TABLE users (
        id UUID PRIMARY KEY, username TEXT NOT NULL, email TEXT, password_hash TEXT,
        role TEXT NOT NULL DEFAULT 'guest', timezone TEXT NOT NULL DEFAULT 'UTC',
        phone_country TEXT NOT NULL DEFAULT 'SK', token_epoch INTEGER NOT NULL DEFAULT 0);
        CREATE TEMP TABLE server_identity (singleton BOOLEAN, instance_id UUID);")
        .execute(&pool).await.unwrap();
    for migration in [include_str!("../../migrations/20260923120000_create_connection_sessions.sql"),
        include_str!("../../migrations/20260923130000_create_passkeys.sql"),
        include_str!("../../migrations/20260809182252_create_auth_events.sql")] {
        let temporary = migration.replace("CREATE TABLE", "CREATE TEMP TABLE");
        sqlx::raw_sql(sqlx::AssertSqlSafe(&temporary)).execute(&pool).await.unwrap();
    }
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO server_identity VALUES (true, $1)").bind(Uuid::new_v4()).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO users (id, username, password_hash) VALUES ($1, 'accountant', $2)")
        .bind(user).bind(bcrypt::hash(PASSWORD, 4).unwrap()).execute(&pool).await.unwrap();
    let _ = jwt::init_jwt();
    let session = sessions::issue(&pool, user, 0, None).await.unwrap();
    let binding = Binding { user, session: Uuid::parse_str(&session.session_id).unwrap(), epoch: 0 };
    // Simulated user verification is test-only. The backend lets these tests
    // exercise server origin checks independently of native client URL checks.
    (Passkeys::new(pool).await.unwrap(), binding, SoftPasskey::new(true))
}

fn authenticated<T>(body: T, binding: Binding) -> Request<T> {
    let mut request = Request::new(body);
    request.extensions_mut().insert(jwt::Claims { sub: binding.user, epoch: binding.epoch,
        iat: sessions::now(), exp: sessions::now() + 900 });
    request.extensions_mut().insert(SessionId(binding.session));
    request
}

fn origin(service: &Passkeys) -> Url {
    let mut origin = service.config.origin.clone();
    origin.set_port(Some(49152)).unwrap();
    origin
}

fn registration(authenticator: &mut Authenticator, challenge: &PasskeyChallenge, origin: Url) -> FinishRequest {
    let options: CreationChallengeResponse = serde_json::from_str(&challenge.options_json).unwrap();
    let credential = authenticator.perform_register(origin, options.public_key, 60_000).unwrap();
    FinishRequest { flow: Some(reference(challenge)), credential_json: serde_json::to_string(&credential).unwrap() }
}

fn assertion(authenticator: &mut Authenticator, challenge: &PasskeyChallenge, origin: Url) -> FinishRequest {
    let options: RequestChallengeResponse = serde_json::from_str(&challenge.options_json).unwrap();
    let credential = authenticator.perform_auth(origin, options.public_key, 60_000).unwrap();
    FinishRequest { flow: Some(reference(challenge)), credential_json: serde_json::to_string(&credential).unwrap() }
}
fn reference(challenge: &PasskeyChallenge) -> FlowReference {
    FlowReference { id: challenge.id.clone(), completion_token: challenge.completion_token.clone() }
}
fn login() -> BeginLoginRequest {
    BeginLoginRequest { identifier: "accountant".into(), client: Some(ClientInfo {
        installation_id: Uuid::new_v4().to_string(), device_label: "Terminal".into(), kind: ClientKind::Tui as i32,
        version: "test".into(), remember: false,
    }) }
}
async fn enroll(service: &Passkeys, binding: Binding, authenticator: &mut Authenticator) -> PasskeyInfo {
    let challenge = service.begin_registration(authenticated(BeginRegistrationRequest { label: "Laptop".into(), current_password: PASSWORD.into() }, binding)).await.unwrap();
    let request = registration(authenticator, &challenge, origin(service));
    service.finish_request(request, Some(binding)).await.unwrap();
    service.list(binding).await.unwrap().passkeys.remove(0)
}
async fn fresh(service: &Passkeys, binding: Binding, authenticator: &mut Authenticator, body: &RemovePasskeyRequest) -> String {
    let challenge = service.begin_verification(authenticated(BeginVerificationRequest {
        purpose: Purpose::RemovePasskey as i32, request_hash: proofs::hash(body),
    }, binding)).await.unwrap();
    service.finish_request(assertion(authenticator, &challenge, origin(service)), Some(binding)).await.unwrap().proof
}

#[tokio::test]
async fn enrollment_and_login_issue_a_live_revocable_session_and_reject_replay() {
    let (service, binding, mut authenticator) = fixture().await;
    enroll(&service, binding, &mut authenticator).await;
    let challenge = service.begin_login(login()).await.unwrap();
    let finish = assertion(&mut authenticator, &challenge, origin(&service));
    let session = service.finish_request(finish.clone(), None).await.unwrap().session.unwrap();
    let claims = jwt::validate_session_token(&session.access_token).unwrap();
    sessions::ensure_live(&service.pool, &claims).await.unwrap();
    assert!(service.finish_request(finish, None).await.is_err());
    sessions::revoke(&service.pool, claims.sid, binding.user).await.unwrap();
    assert!(sessions::ensure_live(&service.pool, &claims).await.is_err());
}

#[tokio::test]
async fn wrong_origin_bad_signature_and_revoked_session_fail_closed() {
    let (service, binding, mut authenticator) = fixture().await;
    enroll(&service, binding, &mut authenticator).await;
    let challenge = service.begin_login(login()).await.unwrap();
    let mut wrong_origin = origin(&service);
    wrong_origin.set_scheme("https").unwrap();
    let response = assertion(&mut authenticator, &challenge, wrong_origin);
    assert!(service.finish_request(response, None).await.is_err());
    let challenge = service.begin_login(login()).await.unwrap();
    let mut response = assertion(&mut authenticator, &challenge, origin(&service));
    let mut json: serde_json::Value = serde_json::from_str(&response.credential_json).unwrap();
    json["response"]["signature"] = "AA".into();
    response.credential_json = json.to_string();
    assert!(service.finish_request(response, None).await.is_err());
    let challenge = service.begin_verification(authenticated(BeginVerificationRequest {
        purpose: Purpose::ChangePassword as i32, request_hash: vec![1; 32],
    }, binding)).await.unwrap();
    sessions::revoke(&service.pool, binding.session, binding.user).await.unwrap();
    assert!(service.finish_request(assertion(&mut authenticator, &challenge, origin(&service)), Some(binding)).await.is_err());
}

#[tokio::test]
async fn first_enrollment_requires_a_real_password_and_concurrent_enrollment_is_rejected() {
    let (service, binding, mut authenticator) = fixture().await;
    for password in ["", "wrong"] {
        assert!(service.begin_registration(authenticated(BeginRegistrationRequest { label: "Laptop".into(), current_password: password.into() }, binding)).await.is_err());
    }
    let request = || authenticated(BeginRegistrationRequest { label: "Laptop".into(), current_password: PASSWORD.into() }, binding);
    let first = service.begin_registration(request()).await.unwrap();
    let second = service.begin_registration(request()).await.unwrap();
    let first_response = registration(&mut authenticator, &first, origin(&service));
    let second_response = registration(&mut authenticator, &second, origin(&service));
    service.finish_request(first_response, Some(binding)).await.unwrap();
    assert!(service.finish_request(second_response, Some(binding)).await.is_err());
    assert!(service.begin_registration(request()).await.is_err());
    assert_eq!(service.list(binding).await.unwrap().passkeys.len(), 1);
}

#[tokio::test]
async fn fresh_proofs_bind_session_action_and_contents_and_can_only_be_used_once() {
    let (service, binding, mut authenticator) = fixture().await;
    let key = enroll(&service, binding, &mut authenticator).await;
    let body = RemovePasskeyRequest { id: key.id };
    let proof = fresh(&service, binding, &mut authenticator, &body).await;
    let with_proof = |body, binding| {
        let mut request = authenticated(body, binding);
        request.metadata_mut().insert(proofs::HEADER, proof.parse().unwrap());
        request
    };
    assert!(proofs::require(&service.pool, &with_proof(body.clone(), binding), Purpose::AddPasskey).await.is_err());
    assert!(proofs::require(&service.pool, &with_proof(RemovePasskeyRequest { id: Uuid::new_v4().to_string() }, binding), Purpose::RemovePasskey).await.is_err());
    assert!(proofs::require(&service.pool, &with_proof(body.clone(), Binding { session: Uuid::new_v4(), ..binding }), Purpose::RemovePasskey).await.is_err());
    proofs::require(&service.pool, &with_proof(body.clone(), binding), Purpose::RemovePasskey).await.unwrap();
    assert!(proofs::require(&service.pool, &with_proof(body, binding), Purpose::RemovePasskey).await.is_err());
}

#[tokio::test]
async fn expired_proofs_fail_and_removal_revokes_sessions_and_outstanding_challenges() {
    let (service, binding, mut authenticator) = fixture().await;
    let key = enroll(&service, binding, &mut authenticator).await;
    let body = RemovePasskeyRequest { id: key.id };
    let expired = fresh(&service, binding, &mut authenticator, &body).await;
    sqlx::query("UPDATE auth_passkey_proofs SET expires_at = 0").execute(&service.pool).await.unwrap();
    let mut request = authenticated(body.clone(), binding);
    request.metadata_mut().insert(proofs::HEADER, expired.parse().unwrap());
    assert!(service.remove(request).await.is_err());
    let proof = fresh(&service, binding, &mut authenticator, &body).await;
    let challenge = service.begin_login(login()).await.unwrap();
    let response = assertion(&mut authenticator, &challenge, origin(&service));
    let mut request = authenticated(body, binding);
    request.metadata_mut().insert(proofs::HEADER, proof.parse().unwrap());
    service.remove(request).await.unwrap();
    assert!(service.list(binding).await.unwrap().passkeys.is_empty());
    assert!(service.finish_request(response, None).await.is_err());
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM connection_sessions WHERE revoked_at IS NULL")
        .fetch_one(&service.pool).await.unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn malformed_responses_are_consumed_and_corrupt_credentials_are_rejected() {
    let (service, binding, mut authenticator) = fixture().await;
    enroll(&service, binding, &mut authenticator).await;
    let challenge = service.begin_login(login()).await.unwrap();
    assert!(service.finish_request(FinishRequest { flow: Some(reference(&challenge)), credential_json: "{broken".into() }, None).await.is_err());
    assert!(service.finish_request(assertion(&mut authenticator, &challenge, origin(&service)), None).await.is_err());
    sqlx::query("UPDATE auth_passkeys SET credential = 'broken'").execute(&service.pool).await.unwrap();
    assert!(service.begin_login(login()).await.is_err());
}

#[tokio::test]
async fn concurrent_assertions_cannot_overwrite_newer_credential_state() {
    let (service, binding, mut authenticator) = fixture().await;
    enroll(&service, binding, &mut authenticator).await;
    let first = service.begin_login(login()).await.unwrap();
    let second = service.begin_login(login()).await.unwrap();
    let first_response = assertion(&mut authenticator, &first, origin(&service));
    let second_response = assertion(&mut authenticator, &second, origin(&service));
    service.finish_request(second_response, None).await.unwrap();
    assert!(service.finish_request(first_response, None).await.is_err());
}

#[tokio::test]
async fn identity_reset_refuses_enrolled_passkeys_without_changing_identity_or_sessions() {
    let (service, binding, mut authenticator) = fixture().await;
    enroll(&service, binding, &mut authenticator).await;
    let old = sessions::server_id(&service.pool).await.unwrap();
    let error = crate::connection_management::maintenance::reset_identity(&service.pool, old).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(sessions::server_id(&service.pool).await.unwrap(), old);
    let revoked: Option<i64> = sqlx::query_scalar("SELECT revoked_at FROM connection_sessions WHERE id = $1")
        .bind(binding.session).fetch_one(&service.pool).await.unwrap();
    assert!(revoked.is_none());
    let challenge = service.begin_login(login()).await.unwrap();
    service.finish_request(assertion(&mut authenticator, &challenge, origin(&service)), None).await.unwrap();
}
