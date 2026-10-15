use super::{TwoFactorService, begin_login_on, crypto};
use crate::{
    auth::{jwt, middleware::authenticate_for_setup as authenticate},
    connection_management::sessions,
};
use common::proto::komp_ac::auth::{
    second_factor_proof::Value, two_factor_auth_server::TwoFactorAuth, *,
};
use jiff_sqlx::ToSqlx;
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
        include_str!("../../../migrations/20260924040000_create_security_policy.sql"),
        include_str!("../../../migrations/20260809182252_create_auth_events.sql"),
        include_str!("../../../migrations/20261012100000_auth_timestamps.sql"),
    ] {
        let schema = migration.replace("CREATE TABLE", "CREATE TEMP TABLE");
        sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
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
    let mut session = sessions::issue(&pool, user, 0, None).await.unwrap();
    sessions::authenticated_on(
        &mut *pool.acquire().await.unwrap(),
        user,
        0,
        &mut session,
        None,
    )
    .await
    .unwrap();
    (TwoFactorService { pool }, user, session.access_token)
}
fn client_request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(std::net::SocketAddr::new(
                std::net::Ipv6Addr::from(Uuid::new_v4().as_u128()).into(),
                443,
            )),
        });
    request
}
async fn request<T: Send + Sync + 'static>(pool: &PgPool, token: &str, body: T) -> Request<T> {
    let mut request = client_request(body);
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
    sqlx::query("UPDATE auth_security_policy SET login_groups = '[[1,3],[2,3]]', sensitive_groups = '[[1,3],[2,3]]'")
        .execute(pool).await.unwrap();
    codes[0].clone()
}
async fn challenge(pool: &PgPool, user: Uuid) -> SecondFactorChallenge {
    sqlx::query("UPDATE auth_security_policy SET login_groups = '[[1,3],[2,3]]'")
        .execute(pool)
        .await
        .unwrap();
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
    client_request(CompleteSecondFactorRequest {
        token: token.into(),
        proof: Some(SecondFactorProof {
            value: Some(Value::RecoveryCode(code.into())),
        }),
    })
}
#[tokio::test]
async fn first_password_requires_recent_totp_when_enabled() {
    let (service, user, token) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    sqlx::query("UPDATE auth_security_policy SET sensitive_groups = '[[3]]'")
        .execute(&service.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE users SET password_hash = NULL WHERE id = $1")
        .bind(user)
        .execute(&service.pool)
        .await
        .unwrap();
    let body = || ChangePasswordRequest {
        current_password: String::new(),
        new_password: "first-password".into(),
        new_password_confirmation: "first-password".into(),
    };
    let change = request(&service.pool, &token, body()).await;
    assert_eq!(
        crate::auth::handlers::password::change_password(&service.pool, change)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let verification = request(
        &service.pool,
        &token,
        VerifySensitiveActionRequest {
            current_password: String::new(),
            proof: Some(SecondFactorProof {
                value: Some(Value::RecoveryCode(code)),
            }),
        },
    )
    .await;
    service.verify_sensitive_action(verification).await.unwrap();
    sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $2 WHERE user_id = $1")
        .bind(user)
        .bind(
            sessions::now()
                .checked_sub(jiff::SignedDuration::from_secs(301))
                .unwrap()
                .to_sqlx(),
        )
        .execute(&service.pool)
        .await
        .unwrap();
    let change = request(&service.pool, &token, body()).await;
    assert_eq!(
        crate::auth::handlers::password::change_password(&service.pool, change)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $2 WHERE user_id = $1")
        .bind(user)
        .bind(sessions::now().to_sqlx())
        .execute(&service.pool)
        .await
        .unwrap();
    let change = request(&service.pool, &token, body()).await;
    crate::auth::handlers::password::change_password(&service.pool, change)
        .await
        .unwrap();
    let change = request(&service.pool, &token, body()).await;
    crate::auth::handlers::password::change_password(&service.pool, change)
        .await
        .unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn authenticated_user_without_credentials_can_set_first_password() {
    let (service, user, token) = fixture().await;
    sqlx::query("UPDATE users SET password_hash = NULL WHERE id = $1")
        .bind(user)
        .execute(&service.pool)
        .await
        .unwrap();
    let change = request(
        &service.pool,
        &token,
        ChangePasswordRequest {
            current_password: String::new(),
            new_password: "first-password".into(),
            new_password_confirmation: "first-password".into(),
        },
    )
    .await;
    crate::auth::handlers::password::change_password(&service.pool, change)
        .await
        .unwrap();
    let hash: String = sqlx::query_scalar("SELECT password_hash FROM users WHERE id = $1")
        .bind(user)
        .fetch_one(&service.pool)
        .await
        .unwrap();
    assert!(
        crate::auth::identity::verify_password("first-password", &hash)
            .await
            .unwrap()
    );
    service.pool.close().await;
}

#[tokio::test]
async fn passwordless_superadmin_can_operate_save_lax_rules_and_tighten_them() {
    let (service, user, token) = fixture().await;
    sqlx::query("UPDATE users SET password_hash = NULL, role = 'superadmin' WHERE id = $1")
        .bind(user)
        .execute(&service.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE connection_sessions SET password_verified_at = NULL WHERE user_id = $1")
        .bind(user)
        .execute(&service.pool)
        .await
        .unwrap();
    let mut normal = request(&service.pool, &token, TwoFactorEmpty {}).await;
    crate::auth::middleware::authenticate(&service.pool, &mut normal)
        .await
        .unwrap();
    crate::auth::security_policy::require(&service.pool, &normal)
        .await
        .unwrap();
    let mut settings = service
        .get_security_settings(normal)
        .await
        .unwrap()
        .into_inner();
    assert!(settings.can_edit && settings.login_satisfied && settings.sensitive_satisfied);
    assert!(settings.available_methods.is_empty());
    settings.login_policy = Some(AuthenticationPolicy { groups: vec![] });
    settings.sensitive_policy = settings.login_policy.clone();
    let body = SetSecuritySettingsRequest {
        policy: Some(settings),
        current_password: String::new(),
        proof: None,
        scope: SecurityPolicyScope::Server as i32,
    };
    let mut saved = service
        .set_security_settings(request(&service.pool, &token, body).await)
        .await
        .unwrap()
        .into_inner();
    assert!(saved.login_satisfied && saved.sensitive_satisfied);
    assert!(
        saved
            .minimum_login_policy
            .as_ref()
            .unwrap()
            .groups
            .is_empty()
    );
    assert!(
        saved
            .minimum_sensitive_policy
            .as_ref()
            .unwrap()
            .groups
            .is_empty()
    );
    saved.login_policy = Some(AuthenticationPolicy {
        groups: vec![AuthenticationGroup {
            methods: vec![AuthenticationMethod::Password as i32],
        }],
    });
    saved.sensitive_policy = saved.login_policy.clone();
    let body = SetSecuritySettingsRequest {
        policy: Some(saved),
        current_password: String::new(),
        proof: None,
        scope: SecurityPolicyScope::Server as i32,
    };
    assert_eq!(
        service
            .set_security_settings(request(&service.pool, &token, body.clone()).await)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let unchanged = service
        .get_security_settings(request(&service.pool, &token, TwoFactorEmpty {}).await)
        .await
        .unwrap()
        .into_inner();
    assert!(unchanged.minimum_login_policy.unwrap().groups.is_empty());
    assert!(
        unchanged
            .minimum_sensitive_policy
            .unwrap()
            .groups
            .is_empty()
    );
    sqlx::query("UPDATE users SET password_hash = $2 WHERE id = $1")
        .bind(user)
        .bind(bcrypt::hash("test-password", 4).unwrap())
        .execute(&service.pool)
        .await
        .unwrap();
    let mut saved = service
        .set_security_settings(request(&service.pool, &token, body).await)
        .await
        .unwrap()
        .into_inner();
    assert!(!saved.login_satisfied && !saved.sensitive_satisfied);
    let mut normal = request(&service.pool, &token, TwoFactorEmpty {}).await;
    assert_eq!(
        crate::auth::middleware::authenticate(&service.pool, &mut normal)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        crate::auth::security_policy::require(&service.pool, &normal)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    saved.login_policy = Some(AuthenticationPolicy { groups: vec![] });
    saved.sensitive_policy = saved.login_policy.clone();
    let mut relax = SetSecuritySettingsRequest {
        policy: Some(saved),
        current_password: String::new(),
        proof: None,
        scope: SecurityPolicyScope::Server as i32,
    };
    assert_eq!(
        service
            .set_security_settings(request(&service.pool, &token, relax.clone()).await)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    relax.current_password = "test-password".into();
    let relaxed = service
        .set_security_settings(request(&service.pool, &token, relax).await)
        .await
        .unwrap()
        .into_inner();
    assert!(relaxed.minimum_login_policy.unwrap().groups.is_empty());
    assert!(relaxed.minimum_sensitive_policy.unwrap().groups.is_empty());
    sqlx::query("UPDATE connection_sessions SET password_verified_at = NULL WHERE user_id = $1")
        .bind(user)
        .execute(&service.pool)
        .await
        .unwrap();
    let mut normal = request(&service.pool, &token, TwoFactorEmpty {}).await;
    crate::auth::middleware::authenticate(&service.pool, &mut normal)
        .await
        .unwrap();
    crate::auth::security_policy::require(&service.pool, &normal)
        .await
        .unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn users_can_save_personal_rules_but_cannot_weaken_superadmin_minimums() {
    let (service, user, token) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let mut settings = service
        .get_security_settings(request(&service.pool, &token, TwoFactorEmpty {}).await)
        .await
        .unwrap()
        .into_inner();
    assert!(!settings.can_edit);
    settings.login_policy = Some(AuthenticationPolicy {
        groups: vec![AuthenticationGroup {
            methods: vec![AuthenticationMethod::Password as i32],
        }],
    });
    settings.sensitive_policy = settings.login_policy.clone();
    let body = SetSecuritySettingsRequest {
        policy: Some(settings),
        current_password: String::new(),
        scope: SecurityPolicyScope::User as i32,
        proof: Some(SecondFactorProof {
            value: Some(Value::RecoveryCode(code)),
        }),
    };
    let saved = service
        .set_security_settings(request(&service.pool, &token, body).await)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        saved.effective_login_policy.unwrap().groups,
        vec![AuthenticationGroup {
            methods: vec![
                AuthenticationMethod::Password as i32,
                AuthenticationMethod::Totp as i32
            ]
        }]
    );
    assert_eq!(
        saved.effective_sensitive_policy.unwrap().groups,
        vec![AuthenticationGroup {
            methods: vec![
                AuthenticationMethod::Password as i32,
                AuthenticationMethod::Totp as i32
            ]
        }]
    );
    sqlx::query(
        "UPDATE connection_sessions SET second_factor_verified_at = NULL WHERE user_id = $1",
    )
    .bind(user)
    .execute(&service.pool)
    .await
    .unwrap();
    let mut normal = request(&service.pool, &token, TwoFactorEmpty {}).await;
    assert_eq!(
        crate::auth::middleware::authenticate(&service.pool, &mut normal)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        crate::auth::security_policy::require(&service.pool, &normal)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    service.get_security_settings(normal).await.unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn stricter_rules_require_existing_verification_and_configured_methods() {
    let (service, user, token) = fixture().await;
    sqlx::query("UPDATE auth_security_policy SET sensitive_groups = '[[1]]'")
        .execute(&service.pool)
        .await
        .unwrap();
    let mut settings = service
        .get_security_settings(request(&service.pool, &token, TwoFactorEmpty {}).await)
        .await
        .unwrap()
        .into_inner();
    settings.sensitive_policy = Some(AuthenticationPolicy {
        groups: vec![AuthenticationGroup {
            methods: vec![AuthenticationMethod::Ssh as i32],
        }],
    });
    let body = SetSecuritySettingsRequest {
        policy: Some(settings),
        current_password: String::new(),
        proof: None,
        scope: SecurityPolicyScope::User as i32,
    };
    assert_eq!(
        service
            .set_security_settings(request(&service.pool, &token, body.clone()).await)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM auth_user_policy WHERE user_id = $1")
        .bind(user)
        .fetch_one(&service.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    sqlx::query("UPDATE connection_sessions SET password_verified_at = $2 WHERE user_id = $1")
        .bind(user)
        .bind(
            sessions::now()
                .checked_sub(jiff::SignedDuration::from_secs(301))
                .unwrap()
                .to_sqlx(),
        )
        .execute(&service.pool)
        .await
        .unwrap();
    let mut body = body;
    body.policy.as_mut().unwrap().sensitive_policy = None;
    assert_eq!(
        service
            .set_security_settings(request(&service.pool, &token, body.clone()).await)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    body.current_password = "test-password".into();
    service
        .set_security_settings(request(&service.pool, &token, body).await)
        .await
        .unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn enrollment_remains_available_when_minimums_require_a_missing_method() {
    let (service, _, token) = fixture().await;
    sqlx::query("UPDATE auth_security_policy SET login_groups = '[[1,3],[2,3]]', sensitive_groups = '[[1,3],[2,3]]'")
        .execute(&service.pool).await.unwrap();
    let mut normal = request(&service.pool, &token, TwoFactorEmpty {}).await;
    assert!(
        crate::auth::middleware::authenticate(&service.pool, &mut normal)
            .await
            .is_err()
    );
    let actor = crate::ssh_auth::service::binding(&normal).unwrap();
    let mut connection = service.pool.acquire().await.unwrap();
    crate::auth::security_policy::require_on(
        &mut connection,
        actor,
        crate::auth::security_policy::Access::Sensitive,
        true,
    )
    .await
    .unwrap();
    assert!(
        crate::auth::security_policy::require_on(
            &mut connection,
            actor,
            crate::auth::security_policy::Access::Sensitive,
            false
        )
        .await
        .is_err()
    );
    drop(connection);
    service.pool.close().await;
}

#[tokio::test]
async fn password_login_cannot_issue_a_session_before_second_factor_verification() {
    let (service, user, _) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let login = |password: &str| LoginRequest {
        identifier: "tester".into(),
        password: password.into(),
        client: None,
    };
    assert!(
        crate::auth::handlers::login::login(&service.pool, login("wrong"))
            .await
            .is_err()
    );
    let response = crate::auth::handlers::login::login(&service.pool, login("test-password"))
        .await
        .unwrap()
        .into_inner();
    assert!(response.session.is_none());
    assert!(response.access_token.is_empty());
    assert!(response.authorization.is_none());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM connection_sessions")
        .fetch_one(&service.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    let verified = service
        .complete_login(recovery(&response.second_factor.unwrap().token, &code))
        .await
        .unwrap()
        .into_inner();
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
async fn required_authenticator_cannot_be_removed_until_policy_allows_it() {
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
    assert_eq!(
        service
            .disable(request(&service.pool, &token, body("test-password", &code)).await)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    sqlx::query("UPDATE auth_security_policy SET login_groups = '[[1],[2]]', sensitive_groups = '[[1],[2],[3]]'")
        .execute(&service.pool).await.unwrap();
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
    sqlx::query(
        "UPDATE auth_totp_challenges SET expires_at = TIMESTAMPTZ '1970-01-01 00:00:00+00'",
    )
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
    ClientInfo {
        installation_id: Uuid::new_v4().to_string(),
        device_label: "Personal terminal".into(),
        kind: ClientKind::Tui as i32,
        version: "test".into(),
        remember: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn persistent_sign_in_still_verifies_totp_on_explicit_login() {
    let (service, user, _) = fixture().await;
    seed_recovery(&service.pool, user).await;
    let mut tx = service.pool.begin().await.unwrap();
    assert!(
        begin_login_on(&mut tx, user, 0, Some(personal_device()), None)
            .await
            .unwrap()
            .is_some()
    );
    tx.rollback().await.unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn recovery_login_can_persist_but_sensitive_actions_require_recent_verification() {
    let (service, user, _) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    let mut tx = service.pool.begin().await.unwrap();
    let pending = begin_login_on(&mut tx, user, 0, Some(personal_device()), None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    let login = service
        .complete_login(recovery(&pending.token, &code))
        .await
        .unwrap()
        .into_inner();
    let session = login.session.unwrap();
    assert!(session.persistent);
    let request = request(&service.pool, &session.access_token, TwoFactorEmpty {}).await;
    crate::auth::security_policy::require(&service.pool, &request)
        .await
        .unwrap();
    sqlx::query("UPDATE connection_sessions SET second_factor_verified_at = $1 WHERE id = $2")
        .bind(
            sessions::now()
                .checked_sub(jiff::SignedDuration::from_secs(301))
                .unwrap()
                .to_sqlx(),
        )
        .bind(Uuid::parse_str(&session.session_id).unwrap())
        .execute(&service.pool)
        .await
        .unwrap();
    assert_eq!(
        crate::auth::security_policy::require(&service.pool, &request)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    service.pool.close().await;
}

#[tokio::test]
async fn only_superadmin_can_set_policy_and_disabling_persistence_revokes_saved_sessions() {
    let (service, user, token) = fixture().await;
    let other = sessions::issue(&service.pool, user, 0, Some(personal_device()))
        .await
        .unwrap();
    let body = SetSecuritySettingsRequest {
        current_password: "test-password".into(),
        proof: None,
        scope: SecurityPolicyScope::Server as i32,
        policy: Some(SecuritySettings {
            allow_persistent_sign_in: false,
            idle_timeout_seconds: Some(600),
            reauthenticate_after_seconds: Some(7200),
            refresh_unused_seconds: 2592000,
            login_policy: Some(AuthenticationPolicy {
                groups: vec![
                    AuthenticationGroup { methods: vec![1] },
                    AuthenticationGroup { methods: vec![2] },
                ],
            }),
            sensitive_policy: Some(AuthenticationPolicy {
                groups: vec![
                    AuthenticationGroup { methods: vec![1] },
                    AuthenticationGroup { methods: vec![2] },
                ],
            }),
            ..Default::default()
        }),
    };
    assert_eq!(
        service
            .set_security_settings(request(&service.pool, &token, body.clone()).await)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    sqlx::query("UPDATE users SET role = 'superadmin' WHERE id = $1")
        .bind(user)
        .execute(&service.pool)
        .await
        .unwrap();
    let saved = service
        .set_security_settings(request(&service.pool, &token, body).await)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.idle_timeout_seconds, Some(600));
    assert!(saved.can_edit);
    assert!(
        sessions::ensure_live(
            &service.pool,
            &jwt::validate_session_token(&other.access_token).unwrap()
        )
        .await
        .is_err()
    );
    sessions::ensure_live(&service.pool, &jwt::validate_session_token(&token).unwrap())
        .await
        .unwrap();
    assert!(
        sessions::issue(&service.pool, user, 0, Some(personal_device()))
            .await
            .is_err()
    );
    service.pool.close().await;
}

#[tokio::test]
async fn required_totp_limits_unenrolled_accounts_to_setup() {
    let (service, user, token) = fixture().await;
    sqlx::query("UPDATE auth_security_policy SET login_groups = '[[1,3],[2,3]]'")
        .execute(&service.pool)
        .await
        .unwrap();
    let mut req = Request::new(TwoFactorEmpty {});
    req.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    assert_eq!(
        crate::auth::middleware::authenticate(&service.pool, &mut req)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    crate::auth::middleware::authenticate_for_setup(&service.pool, &mut req)
        .await
        .unwrap();
    let session = sessions::issue(&service.pool, user, 0, None).await.unwrap();
    assert!(session.requires_security_setup);
    service.pool.close().await;
}

#[tokio::test]
async fn enrollment_is_bound_to_its_session_and_replacement_invalidates_old_codes() {
    crypto::encryption_key().expect("Set ERP_TOTP_ENCRYPTION_KEY before running enrollment tests");
    let (service, user, token) = fixture().await;
    let other = sessions::issue(&service.pool, user, 0, None).await.unwrap();
    let setup = service
        .begin_setup(
            request(
                &service.pool,
                &token,
                BeginTotpSetupRequest {
                    current_password: "test-password".into(),
                },
            )
            .await,
        )
        .await
        .unwrap()
        .into_inner();
    assert!(
        data_encoding::BASE64
            .decode(setup.qr_png_base64.as_bytes())
            .unwrap()
            .starts_with(b"\x89PNG\r\n\x1a\n")
    );
    assert!(setup.otpauth_uri.starts_with("otpauth://totp/"));
    let secret = totp_rs::Secret::try_from_base32(&setup.secret).unwrap();
    service
        .cancel_setup(request(&service.pool, &token, TwoFactorEmpty {}).await)
        .await
        .unwrap();
    assert!(
        service
            .confirm_setup(
                request(
                    &service.pool,
                    &token,
                    ConfirmTotpSetupRequest {
                        authenticator_code: crypto::current_code(secret.as_bytes())
                    }
                )
                .await
            )
            .await
            .is_err()
    );
    let setup = service
        .begin_setup(
            request(
                &service.pool,
                &token,
                BeginTotpSetupRequest {
                    current_password: "test-password".into(),
                },
            )
            .await,
        )
        .await
        .unwrap()
        .into_inner();
    let secret = totp_rs::Secret::try_from_base32(&setup.secret).unwrap();
    let confirm = || ConfirmTotpSetupRequest {
        authenticator_code: crypto::current_code(secret.as_bytes()),
    };
    assert!(
        service
            .confirm_setup(request(&service.pool, &other.access_token, confirm()).await)
            .await
            .is_err()
    );
    let enabled = service
        .get_status(request(&service.pool, &token, TwoFactorStatusRequest {}).await)
        .await
        .unwrap()
        .into_inner();
    assert!(!enabled.enabled);
    let codes = service
        .confirm_setup(request(&service.pool, &token, confirm()).await)
        .await
        .unwrap()
        .into_inner()
        .codes;
    assert_eq!(codes.len(), 10);
    assert!(
        sessions::ensure_live(
            &service.pool,
            &jwt::validate_session_token(&other.access_token).unwrap()
        )
        .await
        .is_err()
    );
    let new_codes = service
        .regenerate_recovery_codes(
            request(
                &service.pool,
                &token,
                ManageTwoFactorRequest {
                    current_password: "test-password".into(),
                    proof: Some(SecondFactorProof {
                        value: Some(Value::RecoveryCode(codes[0].clone())),
                    }),
                    use_recovery_session: false,
                },
            )
            .await,
        )
        .await
        .unwrap()
        .into_inner()
        .codes;
    let pending = challenge(&service.pool, user).await;
    assert!(
        service
            .complete_login(recovery(&pending.token, &codes[1]))
            .await
            .is_err()
    );
    service
        .complete_login(recovery(&pending.token, &new_codes[0]))
        .await
        .unwrap();
    service.pool.close().await;
}

#[tokio::test]
async fn last_recovery_code_can_replace_codes_once_with_password_but_cannot_disable_protection() {
    let (service, user, original) = fixture().await;
    let code = seed_recovery(&service.pool, user).await;
    sqlx::query("UPDATE auth_totp SET recovery_hashes = $2 WHERE user_id = $1")
        .bind(user)
        .bind(vec![crypto::recovery_hash(&code).unwrap()])
        .execute(&service.pool)
        .await
        .unwrap();
    let pending = challenge(&service.pool, user).await;
    let session = service
        .complete_login(recovery(&pending.token, &code))
        .await
        .unwrap()
        .into_inner()
        .session
        .unwrap();
    let token = &session.access_token;
    let status = service
        .get_status(request(&service.pool, token, TwoFactorStatusRequest {}).await)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.recovery_codes_remaining, 0);
    assert!(status.can_replace_codes_from_recovery_session);
    let body = |password: &str| ManageTwoFactorRequest {
        current_password: password.into(),
        proof: None,
        use_recovery_session: true,
    };
    assert!(
        service
            .regenerate_recovery_codes(request(&service.pool, token, body("wrong")).await)
            .await
            .is_err()
    );
    assert!(
        service
            .regenerate_recovery_codes(
                request(&service.pool, &original, body("test-password")).await
            )
            .await
            .is_err()
    );
    assert!(
        service
            .disable(request(&service.pool, token, body("test-password")).await)
            .await
            .is_err()
    );
    sqlx::query("UPDATE connection_sessions SET recovery_code_grant_expires = $2 WHERE id = $1")
        .bind(Uuid::parse_str(&session.session_id).unwrap())
        .bind(
            sessions::now()
                .checked_sub(jiff::SignedDuration::from_secs(1))
                .unwrap()
                .to_sqlx(),
        )
        .execute(&service.pool)
        .await
        .unwrap();
    assert!(
        service
            .regenerate_recovery_codes(request(&service.pool, token, body("test-password")).await)
            .await
            .is_err()
    );
    sqlx::query("UPDATE connection_sessions SET recovery_code_grant_expires = $2 WHERE id = $1")
        .bind(Uuid::parse_str(&session.session_id).unwrap())
        .bind(
            sessions::now()
                .checked_add(jiff::SignedDuration::from_secs(300))
                .unwrap()
                .to_sqlx(),
        )
        .execute(&service.pool)
        .await
        .unwrap();
    let codes = service
        .regenerate_recovery_codes(request(&service.pool, token, body("test-password")).await)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(codes.codes.len(), 10);
    assert!(
        service
            .regenerate_recovery_codes(request(&service.pool, token, body("test-password")).await)
            .await
            .is_err()
    );
    let status = service
        .get_status(request(&service.pool, token, TwoFactorStatusRequest {}).await)
        .await
        .unwrap()
        .into_inner();
    assert!(status.enabled);
    assert!(!status.can_replace_codes_from_recovery_session);
    service.pool.close().await;
}
