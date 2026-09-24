use super::{TwoFactorService, begin_login_on, crypto};
use crate::{
    auth::{jwt, middleware::authenticate},
    connection_management::sessions,
};
use common::proto::komp_ac::auth::{
    second_factor_proof::Value, two_factor_auth_server::TwoFactorAuth, *,
};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tonic::Request;
use uuid::Uuid;

async fn fixture() -> (TwoFactorService, Uuid, String) {
    let config = crate::db::DatabaseConfig::from_env()
        .expect("Load the active .env before running authenticator database tests");
    let options = PgConnectOptions::new()
        .host(&config.host)
        .port(config.port)
        .username(&config.username)
        .password(&config.password)
        .database(&config.database_name);
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .max_lifetime(None)
        .idle_timeout(None)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET search_path = pg_temp")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(options)
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TEMP TABLE users (id UUID PRIMARY KEY, username TEXT, email TEXT, password_hash TEXT, token_epoch INTEGER NOT NULL DEFAULT 0, role TEXT, timezone TEXT, phone_country TEXT);
        CREATE TEMP TABLE server_identity (singleton BOOLEAN, instance_id UUID);")
        .execute(&pool).await.unwrap();
    for migration in [
        include_str!("../../../migrations/20260923120000_create_connection_sessions.sql"),
        include_str!("../../../migrations/20260924010000_create_ssh_auth.sql"),
        include_str!("../../../migrations/20260924020000_create_totp.sql"),
        include_str!("../../../migrations/20260924030000_create_security_preferences.sql"),
        include_str!("../../../migrations/20260809182252_create_auth_events.sql"),
    ] {
        let schema = migration.replace("CREATE TABLE", "CREATE TEMP TABLE");
        sqlx::raw_sql(sqlx::AssertSqlSafe(&schema))
            .execute(&pool)
            .await
            .unwrap();
    }
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO users (id, username, password_hash, role, timezone, phone_country) VALUES ($1, 'tester', $2, 'accountant', 'UTC', 'SK')")
        .bind(user).bind(bcrypt::hash("test-password", 4).unwrap()).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO server_identity VALUES (true, $1)")
        .bind(Uuid::new_v4())
        .execute(&pool)
        .await
        .unwrap();
    let _ = jwt::init_jwt();
    let session = sessions::issue(&pool, user, 0, None).await.unwrap();
    (TwoFactorService { pool }, user, session.access_token)
}
async fn request<T: Send + Sync + 'static>(pool: &PgPool, token: &str, body: T) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    authenticate(pool, &mut request).await.unwrap();
    request
}
async fn seed_recovery(pool: &PgPool, user: Uuid) -> String {
    let (codes, hashes) = crypto::recovery_codes().unwrap();
    sqlx::query("INSERT INTO auth_totp (user_id, secret, recovery_hashes) VALUES ($1, $2, $3)")
        .bind(user)
        .bind(vec![0u8; 48])
        .bind(hashes)
        .execute(pool)
        .await
        .unwrap();
    codes[0].clone()
}
async fn challenge(pool: &PgPool, user: Uuid) -> SecondFactorChallenge {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
        .bind(user)
        .execute(&mut *tx)
        .await
        .unwrap();
    let challenge = begin_login_on(&mut tx, user, 0, None, None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    challenge
}
fn recovery(token: &str, code: &str) -> Request<CompleteSecondFactorRequest> {
    Request::new(CompleteSecondFactorRequest {
        token: token.into(),
        proof: Some(SecondFactorProof {
            value: Some(Value::RecoveryCode(code.into())),
        }),
    })
}
#[tokio::test]
async fn password_login_cannot_issue_a_session_before_second_factor_verification() {
    let (service, user, _) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let login = |password: &str| LoginRequest {
        identifier: "tester".into(), password: password.into(), client: None,
    };
    assert!(crate::auth::handlers::login::login(&service.pool, login("wrong")).await.is_err());
    let response = crate::auth::handlers::login::login(&service.pool, login("test-password"))
        .await.unwrap().into_inner();
    assert!(response.session.is_none());
    assert!(response.access_token.is_empty());
    assert!(response.authorization.is_none());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM connection_sessions")
        .fetch_one(&service.pool).await.unwrap();
    assert_eq!(count, 1);
    let verified = service.complete_login(recovery(&response.second_factor.unwrap().token, &code))
        .await.unwrap().into_inner();
    assert_eq!(verified.user_id, user.to_string());
    assert!(verified.session.is_some());
    service.pool.close().await;
}
#[tokio::test]
async fn recovery_consumes_code_and_challenge_only_once() {
    let (service, user, _) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let first = challenge(&service.pool, user).await;
    let second = challenge(&service.pool, user).await;
    let response = service
        .complete_login(recovery(&first.token, &code))
        .await
        .unwrap()
        .into_inner();
    assert!(response.session.is_some());
    assert!(
        service
            .complete_login(recovery(&first.token, &code))
            .await
            .is_err()
    );
    assert!(
        service
            .complete_login(recovery(&second.token, &code))
            .await
            .is_err()
    );
    let remaining: i32 =
        sqlx::query_scalar("SELECT cardinality(recovery_hashes) FROM auth_totp WHERE user_id = $1")
            .bind(user)
            .fetch_one(&service.pool)
            .await
            .unwrap();
    assert_eq!(remaining, 9);
    service.pool.close().await;
}
#[tokio::test]
async fn failures_survive_transactions_and_cannot_issue_sessions() {
    let (service, user, _) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let pending = challenge(&service.pool, user).await;
    for _ in 0..5 {
        assert_eq!(
            service
                .complete_login(recovery(&pending.token, &"A".repeat(32)))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
    }
    assert_eq!(
        service
            .complete_login(recovery(&pending.token, &code))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::ResourceExhausted
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM connection_sessions")
        .fetch_one(&service.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    service.pool.close().await;
}
#[tokio::test]
async fn disable_requires_both_password_and_proof() {
    let (service, user, token) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let body = |password: &str, code: &str| ManageTwoFactorRequest {
        use_recovery_session: false,
        current_password: password.into(),
        proof: Some(SecondFactorProof {
            value: Some(Value::RecoveryCode(code.into())),
        }),
    };
    assert!(
        service
            .disable(request(&service.pool, &token, body("wrong", &code)).await)
            .await
            .is_err()
    );
    assert!(
        service
            .disable(request(&service.pool, &token, body("test-password", "wrong")).await)
            .await
            .is_err()
    );
    let response = service
        .disable(request(&service.pool, &token, body("test-password", &code)).await)
        .await
        .unwrap()
        .into_inner();
    assert!(!response.enabled);
    service.pool.close().await;
}
#[tokio::test]
async fn changed_epoch_and_expiry_reject_pending_primary_authentication() {
    let (service, user, _) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let pending = challenge(&service.pool, user).await;
    sqlx::query("UPDATE users SET token_epoch = 1 WHERE id = $1")
        .bind(user)
        .execute(&service.pool)
        .await
        .unwrap();
    assert!(
        service
            .complete_login(recovery(&pending.token, &code))
            .await
            .is_err()
    );
    sqlx::query("UPDATE auth_totp_challenges SET expires_at = 0")
        .execute(&service.pool)
        .await
        .unwrap();
    assert!(
        service
            .complete_login(recovery(&pending.token, &code))
            .await
            .is_err()
    );
    service.pool.close().await;
}

fn personal_device() -> common::proto::komp_ac::connection_management::ClientInfo {
    use common::proto::komp_ac::connection_management::{ClientInfo, ClientKind};
    ClientInfo { installation_id: Uuid::new_v4().to_string(), device_label: "Personal terminal".into(),
        kind: ClientKind::Tui as i32, version: "test".into(), remember: true, ..Default::default() }
}

#[tokio::test]
async fn remembered_verification_is_bound_and_has_a_fixed_expiry() {
    let (service, user, _) = fixture().await;
    seed_recovery(&service.pool, user).await;
    let mut device = personal_device();
    let mut tx = service.pool.begin().await.unwrap();
    let (token, expires) = super::preferences::issue_trust(&mut tx, user, 0, Some(&device)).await.unwrap().unwrap();
    device.trusted_device_token = token;
    assert!(super::preferences::trusted(&mut tx, user, 0, Some(&device)).await.unwrap());
    assert!(begin_login_on(&mut tx, user, 0, Some(device.clone()), None).await.unwrap().is_none());
    assert!(!super::preferences::trusted(&mut tx, user, 1, Some(&device)).await.unwrap());
    let mut changed = device.clone();
    changed.installation_id = Uuid::new_v4().to_string();
    assert!(!super::preferences::trusted(&mut tx, user, 0, Some(&changed)).await.unwrap());
    changed = device.clone(); changed.remember = false;
    assert!(!super::preferences::trusted(&mut tx, user, 0, Some(&changed)).await.unwrap());
    let other = Uuid::new_v4();
    sqlx::query("INSERT INTO users (id, role) VALUES ($1, 'accountant')").bind(other).execute(&mut *tx).await.unwrap();
    assert!(!super::preferences::trusted(&mut tx, other, 0, Some(&device)).await.unwrap());
    let stored_expiry: i64 = sqlx::query_scalar("SELECT expires_at FROM auth_trusted_devices WHERE user_id = $1").bind(user).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(stored_expiry, expires);
    sqlx::query("UPDATE auth_trusted_devices SET created_at = $1 WHERE user_id = $2").bind(sessions::now() - 43201).bind(user).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE users SET role = 'admin' WHERE id = $1").bind(user).execute(&mut *tx).await.unwrap();
    assert!(!super::preferences::trusted(&mut tx, user, 0, Some(&device)).await.unwrap());
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1").bind(user).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE server_identity SET instance_id = $1").bind(Uuid::new_v4()).execute(&mut *tx).await.unwrap();
    assert!(!super::preferences::trusted(&mut tx, user, 0, Some(&device)).await.unwrap());
    tx.rollback().await.unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn recovery_login_does_not_remember_the_device_and_requires_fresh_verification_later() {
    let (service, user, _) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let mut tx = service.pool.begin().await.unwrap();
    let pending = begin_login_on(&mut tx, user, 0, Some(personal_device()), None).await.unwrap().unwrap();
    tx.commit().await.unwrap();
    let login = service.complete_login(recovery(&pending.token, &code)).await.unwrap().into_inner();
    let session = login.session.unwrap();
    assert!(session.trusted_device_token.is_empty());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM auth_trusted_devices").fetch_one(&service.pool).await.unwrap();
    assert_eq!(count, 0);
    let request = request(&service.pool, &session.access_token, TwoFactorEmpty {}).await;
    super::require_recent(&service.pool, &request).await.unwrap();
    sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $1 WHERE id = $2")
        .bind(sessions::now() - 301).bind(Uuid::parse_str(&session.session_id).unwrap()).execute(&service.pool).await.unwrap();
    assert_eq!(super::require_recent(&service.pool, &request).await.unwrap_err().code(), tonic::Code::FailedPrecondition);
    service.pool.close().await;
}

#[tokio::test]
async fn security_changes_revoke_devices_and_other_sessions_and_consume_the_proof() {
    let (service, user, token) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let other = sessions::issue(&service.pool, user, 0, None).await.unwrap();
    let mut tx = service.pool.begin().await.unwrap();
    super::preferences::issue_trust(&mut tx, user, 0, Some(&personal_device())).await.unwrap();
    tx.commit().await.unwrap();
    let body = SetSecuritySettingsRequest { current_password: "test-password".into(),
        proof: Some(SecondFactorProof { value: Some(Value::RecoveryCode(code)) }),
        idle_timeout_seconds: 600, session_duration_seconds: 7200, remember_device_seconds: 0 };
    let saved = service.set_security_settings(request(&service.pool, &token, body).await).await.unwrap().into_inner();
    assert_eq!(saved.idle_timeout_seconds, 600);
    assert_eq!(saved.trusted_devices, 0);
    assert!(sessions::ensure_live(&service.pool, &jwt::validate_session_token(&other.access_token).unwrap()).await.is_err());
    sessions::ensure_live(&service.pool, &jwt::validate_session_token(&token).unwrap()).await.unwrap();
    let status = service.get_status(request(&service.pool, &token, TwoFactorStatusRequest {}).await).await.unwrap().into_inner();
    assert_eq!(status.recovery_codes_remaining, 9);
    service.pool.close().await;
}

#[tokio::test]
async fn enrollment_is_bound_to_its_session_and_replacement_invalidates_old_codes() {
    crypto::encryption_key().expect("Set ERP_TOTP_ENCRYPTION_KEY before running enrollment tests");
    let (service, user, token) = fixture().await;
    let other = sessions::issue(&service.pool, user, 0, None).await.unwrap();
    let setup = service.begin_setup(request(&service.pool, &token, BeginTotpSetupRequest { current_password: "test-password".into() }).await).await.unwrap().into_inner();
    assert!(data_encoding::BASE64.decode(setup.qr_png_base64.as_bytes()).unwrap().starts_with(b"\x89PNG\r\n\x1a\n"));
    assert!(setup.otpauth_uri.starts_with("otpauth://totp/"));
    let secret = totp_rs::Secret::try_from_base32(&setup.secret).unwrap();
    service.cancel_setup(request(&service.pool, &token, TwoFactorEmpty {}).await).await.unwrap();
    assert!(service.confirm_setup(request(&service.pool, &token, ConfirmTotpSetupRequest { authenticator_code: crypto::current_code(secret.as_bytes()) }).await).await.is_err());
    let setup = service.begin_setup(request(&service.pool, &token, BeginTotpSetupRequest { current_password: "test-password".into() }).await).await.unwrap().into_inner();
    let secret = totp_rs::Secret::try_from_base32(&setup.secret).unwrap();
    let confirm = || ConfirmTotpSetupRequest { authenticator_code: crypto::current_code(secret.as_bytes()) };
    assert!(service.confirm_setup(request(&service.pool, &other.access_token, confirm()).await).await.is_err());
    let enabled = service.get_status(request(&service.pool, &token, TwoFactorStatusRequest {}).await).await.unwrap().into_inner();
    assert!(!enabled.enabled);
    let codes = service.confirm_setup(request(&service.pool, &token, confirm()).await).await.unwrap().into_inner().codes;
    assert_eq!(codes.len(), 10);
    assert!(sessions::ensure_live(&service.pool, &jwt::validate_session_token(&other.access_token).unwrap()).await.is_err());
    let new_codes = service.regenerate_recovery_codes(request(&service.pool, &token, ManageTwoFactorRequest {
        current_password: "test-password".into(), proof: Some(SecondFactorProof { value: Some(Value::RecoveryCode(codes[0].clone())) }), use_recovery_session: false,
    }).await).await.unwrap().into_inner().codes;
    let pending = challenge(&service.pool, user).await;
    assert!(service.complete_login(recovery(&pending.token, &codes[1])).await.is_err());
    service.complete_login(recovery(&pending.token, &new_codes[0])).await.unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn last_recovery_code_can_replace_codes_once_with_password_but_cannot_disable_protection() {
    let (service, user, original) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    sqlx::query("UPDATE auth_totp SET recovery_hashes = $2 WHERE user_id = $1")
        .bind(user).bind(vec![crypto::recovery_hash(&code).unwrap()]).execute(&service.pool).await.unwrap();
    let pending = challenge(&service.pool, user).await;
    let session = service.complete_login(recovery(&pending.token, &code)).await.unwrap().into_inner().session.unwrap();
    let token = &session.access_token;
    let status = service.get_status(request(&service.pool, token, TwoFactorStatusRequest {}).await).await.unwrap().into_inner();
    assert_eq!(status.recovery_codes_remaining, 0);
    assert!(status.can_replace_codes_from_recovery_session);
    let body = |password: &str| ManageTwoFactorRequest { current_password: password.into(), proof: None, use_recovery_session: true };
    assert!(service.regenerate_recovery_codes(request(&service.pool, token, body("wrong")).await).await.is_err());
    assert!(service.regenerate_recovery_codes(request(&service.pool, &original, body("test-password")).await).await.is_err());
    assert!(service.disable(request(&service.pool, token, body("test-password")).await).await.is_err());
    sqlx::query("UPDATE connection_sessions SET recovery_code_grant_expires = $2 WHERE id = $1")
        .bind(Uuid::parse_str(&session.session_id).unwrap()).bind(sessions::now() - 1).execute(&service.pool).await.unwrap();
    assert!(service.regenerate_recovery_codes(request(&service.pool, token, body("test-password")).await).await.is_err());
    sqlx::query("UPDATE connection_sessions SET recovery_code_grant_expires = $2 WHERE id = $1")
        .bind(Uuid::parse_str(&session.session_id).unwrap()).bind(sessions::now() + 300).execute(&service.pool).await.unwrap();
    let codes = service.regenerate_recovery_codes(request(&service.pool, token, body("test-password")).await).await.unwrap().into_inner();
    assert_eq!(codes.codes.len(), 10);
    assert!(service.regenerate_recovery_codes(request(&service.pool, token, body("test-password")).await).await.is_err());
    let status = service.get_status(request(&service.pool, token, TwoFactorStatusRequest {}).await).await.unwrap().into_inner();
    assert!(status.enabled);
    assert!(!status.can_replace_codes_from_recovery_session);
    service.pool.close().await;
}
