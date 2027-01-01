use jiff_sqlx::ToSqlx;
mod diagnostics;
mod password_length;

use common::proto::kompress::auth::{
    ChangePasswordRequest, LoginRequest, LogoutRequest, RegisterRequest, ResetUserPasswordRequest,
    RevokeUserSessionsRequest,
};
use server::auth::audit::{self, AuthEvent, AuthEventRecord};
use server::auth::handlers::login::login;
use server::auth::handlers::password::{change_password, reset_user_password};
use server::auth::handlers::register::register;
use server::auth::handlers::sessions::{logout as logout_handler, revoke_user_sessions};
use server::auth::{jwt::Claims, rbac, sessions};
use server::connection_management::{SessionId, sessions as device_sessions};
use server::db::DatabaseContext;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::setup_isolated_db;

fn authenticated_request<T>(user_id: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: user_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

#[derive(sqlx::FromRow)]
struct StoredAuthEvent {
    event: String,
    succeeded: bool,
    actor_user_id: Option<Uuid>,
    actor_name: Option<String>,
    subject_name: Option<String>,
    detail: Option<String>,
}

async fn auth_events(pool: &DatabaseContext) -> Vec<StoredAuthEvent> {
    sqlx::query_as::<_, StoredAuthEvent>(
        "SELECT event, succeeded, actor_user_id, actor_name, subject_name, detail
         FROM auth_events ORDER BY id",
    )
    .fetch_all(pool)
    .await
    .expect("the audit trail must be readable")
}

#[tokio::test]
async fn one_identity_token_uses_the_users_current_role() {
    let pool = setup_isolated_db().await;
    let user_id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO users (id, username, role, timezone, phone_country)
        VALUES ($1, $2, 'guest', 'UTC', 'SK')
        "#,
    )
    .bind(user_id)
    .bind(format!("current-role-{user_id}"))
    .execute(&pool)
    .await
    .expect("test user must be created");

    let mut request = Request::new(());
    request.extensions_mut().insert(Claims {
        sub: user_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });

    assert_eq!(rbac::role_of(&pool, &request).await.unwrap(), "guest");

    sqlx::query("UPDATE users SET role = 'admin' WHERE id = $1")
        .bind(user_id)
        .execute(&pool)
        .await
        .expect("test user's role must change");

    assert_eq!(rbac::role_of(&pool, &request).await.unwrap(), "admin");

    sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&pool)
        .await
        .expect("test user must be deleted");

    let error = rbac::role_of(&pool, &request)
        .await
        .expect_err("a deleted user must not remain authenticated");
    assert_eq!(error.code(), Code::Unauthenticated);
}

/// A refused login is the only trace a password-guessing attempt leaves, so it
/// has to be recorded with the identifier that was tried even though no user
/// answers to it.
#[tokio::test]
async fn a_login_against_an_unknown_account_is_recorded() {
    let pool = setup_isolated_db().await;

    let error = login(
        &pool,
        LoginRequest {
            client: None,
            identifier: "nobody-by-that-name".to_string(),
            password: "whatever".to_string(),
        },
    )
    .await
    .expect_err("an unknown identifier must not authenticate");
    assert_eq!(error.code(), Code::Unauthenticated);

    let events = auth_events(&pool).await;
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.event, AuthEvent::LoginFailed.as_str());
    assert!(!event.succeeded);
    assert_eq!(event.actor_name.as_deref(), Some("nobody-by-that-name"));
    assert_eq!(event.actor_user_id, None);
    assert_eq!(event.detail.as_deref(), Some("No such username or email"));
}

/// A wrong password names the account it was tried against, which is what makes
/// "someone is guessing at the superadmin account" visible.
#[tokio::test]
async fn a_login_with_the_wrong_password_names_the_account() {
    let pool = setup_isolated_db().await;
    let user_id = Uuid::new_v4();
    let username = format!("wrong-password-{user_id}");
    sqlx::query(
        r#"
        INSERT INTO users (id, username, password_hash, role, timezone, phone_country)
        VALUES ($1, $2, $3, 'guest', 'UTC', 'SK')
        "#,
    )
    .bind(user_id)
    .bind(&username)
    .bind(
        server::auth::identity::hash_password("correct")
            .await
            .expect("password must hash"),
    )
    .execute(&pool)
    .await
    .expect("test user must be created");

    let error = login(
        &pool,
        LoginRequest {
            client: None,
            identifier: username.clone(),
            password: "incorrect".to_string(),
        },
    )
    .await
    .expect_err("the wrong password must not authenticate");
    assert_eq!(error.code(), Code::Unauthenticated);

    let events = auth_events(&pool).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event, AuthEvent::LoginFailed.as_str());
    assert_eq!(events[0].detail.as_deref(), Some("Wrong password"));
    assert_eq!(events[0].subject_name.as_deref(), Some(username.as_str()));
}

#[tokio::test]
async fn a_passwordless_builtin_user_can_set_a_password() {
    let pool = setup_isolated_db().await;
    ensure_jwt();
    let user_id =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .expect("seeded superadmin must exist");
    let session = device_sessions::issue(&pool, user_id, 0, None)
        .await
        .expect("the user must have a device session");
    let mut request = authenticated_request(
        user_id,
        ChangePasswordRequest {
            current_password: String::new(),
            new_password: "new superadmin password".to_string(),
            new_password_confirmation: "new superadmin password".to_string(),
        },
    );
    request
        .extensions_mut()
        .insert(SessionId(Uuid::parse_str(&session.session_id).unwrap()));

    change_password(&pool, request)
        .await
        .expect("the passwordless superadmin must be able to set a password");

    let password_hash =
        sqlx::query_scalar::<_, String>("SELECT password_hash FROM users WHERE id = $1")
            .bind(user_id)
            .fetch_one(&pool)
            .await
            .expect("the new password hash must be stored");
    assert!(
        server::auth::identity::verify_password("new superadmin password", &password_hash)
            .await
            .expect("the new password must verify")
    );
}

#[tokio::test]
async fn changing_a_password_requires_the_current_password() {
    let pool = setup_isolated_db().await;
    let user_id = Uuid::new_v4();
    let password_hash = server::auth::identity::hash_password("current password")
        .await
        .expect("password must hash");
    sqlx::query(
        "INSERT INTO users (id, username, password_hash, role, timezone, phone_country)
         VALUES ($1, $2, $3, 'guest', 'UTC', 'SK')",
    )
    .bind(user_id)
    .bind(format!("password-change-{user_id}"))
    .bind(password_hash)
    .execute(&pool)
    .await
    .expect("test user must be created");

    let error = change_password(
        &pool,
        authenticated_request(
            user_id,
            ChangePasswordRequest {
                current_password: "wrong password".to_string(),
                new_password: "new password".to_string(),
                new_password_confirmation: "new password".to_string(),
            },
        ),
    )
    .await
    .expect_err("a wrong current password must be rejected");
    assert_eq!(error.code(), Code::Unauthenticated);
}

#[tokio::test]
async fn an_admin_can_reset_a_lower_ranked_users_password() {
    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let admin_id = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(&pool)
        .await
        .expect("seeded admin must exist");
    let target_id = Uuid::new_v4();
    let target_username = format!("password-reset-{target_id}");
    let old_hash = server::auth::identity::hash_password("old password")
        .await
        .expect("password must hash");
    sqlx::query(
        "INSERT INTO users (id, username, password_hash, role, timezone, phone_country)
         VALUES ($1, $2, $3, 'guest', 'UTC', 'SK')",
    )
    .bind(target_id)
    .bind(&target_username)
    .bind(old_hash)
    .execute(&pool)
    .await
    .expect("target user must be created");

    reset_user_password(
        &pool,
        authenticated_request(
            admin_id,
            ResetUserPasswordRequest {
                username: target_username,
                new_password: "reset password".to_string(),
                new_password_confirmation: "reset password".to_string(),
            },
        ),
    )
    .await
    .expect("admin must be able to reset a guest password");

    let password_hash =
        sqlx::query_scalar::<_, String>("SELECT password_hash FROM users WHERE id = $1")
            .bind(target_id)
            .fetch_one(&pool)
            .await
            .expect("the reset password hash must be stored");
    assert!(
        server::auth::identity::verify_password("reset password", &password_hash)
            .await
            .expect("the reset password must verify")
    );
}

#[tokio::test]
async fn an_admin_cannot_reset_a_superadmins_password() {
    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let admin_id = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(&pool)
        .await
        .expect("seeded admin must exist");

    let error = reset_user_password(
        &pool,
        authenticated_request(
            admin_id,
            ResetUserPasswordRequest {
                username: "superadmin".to_string(),
                new_password: "not allowed".to_string(),
                new_password_confirmation: "not allowed".to_string(),
            },
        ),
    )
    .await
    .expect_err("admin must not reset a superadmin password");
    assert_eq!(error.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn an_identifier_matching_two_accounts_is_rejected() {
    let pool = setup_isolated_db().await;
    let identifier = format!("ambiguous-{}", Uuid::new_v4());

    sqlx::query(
        r#"
        INSERT INTO users (username, email, role, timezone, phone_country)
        VALUES ($1, $2, 'guest', 'UTC', 'SK'),
               ($2, $3, 'guest', 'UTC', 'SK')
        "#,
    )
    .bind(&identifier)
    .bind(format!("{identifier}@example.test"))
    .bind(format!("other-{identifier}@example.test"))
    .execute(&pool)
    .await
    .expect("the historical cross-namespace collision must be created");

    let error = login(
        &pool,
        LoginRequest {
            client: None,
            identifier: format!("{identifier}@example.test"),
            password: "irrelevant".to_string(),
        },
    )
    .await
    .expect_err("an ambiguous identifier must not select an account");

    assert_eq!(error.code(), Code::Unauthenticated);
    assert_eq!(error.message(), "Invalid credentials");
    let events = auth_events(&pool).await;
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].detail.as_deref(),
        Some("Identifier matches more than one account")
    );
}

#[tokio::test]
async fn registration_rejects_cross_namespace_identity_collisions() {
    let pool = setup_isolated_db().await;
    // Short enough that `existing-{suffix}@example.test` fits the username limit.
    let mut suffix = Uuid::new_v4().simple().to_string();
    suffix.truncate(8);
    // Email-shaped, so reusing it as a new email passes format validation.
    let username = format!("existing-{suffix}@other.test");
    let email = format!("existing-{suffix}@example.test");

    sqlx::query(
        r#"
        INSERT INTO users (username, email, role, timezone, phone_country)
        VALUES ($1, $2, 'guest', 'UTC', 'SK')
        "#,
    )
    .bind(&username)
    .bind(&email)
    .execute(&pool)
    .await
    .expect("the existing identity must be created");

    for (new_username, new_email) in [
        (email.clone(), format!("new-{suffix}@example.test")),
        (format!("new-{suffix}"), username.clone()),
    ] {
        let error = register(
            &pool,
            RegisterRequest {
                username: new_username,
                email: new_email,
                password: "correct horse battery staple".to_string(),
                password_confirmation: "correct horse battery staple".to_string(),
                timezone: "UTC".to_string(),
                phone_country: "SK".to_string(),
            },
        )
        .await
        .expect_err("username and email namespaces must not overlap");

        assert_eq!(error.code(), Code::AlreadyExists);
    }
}

/// The point of the trail: "who deleted this account" is worthless if the
/// record goes away with the account, so audit rows carry no foreign key.
#[tokio::test]
async fn an_audit_record_outlives_the_user_it_names() {
    let pool = setup_isolated_db().await;
    let user_id = Uuid::new_v4();
    let username = format!("outlived-{user_id}");
    sqlx::query(
        r#"
        INSERT INTO users (id, username, role, timezone, phone_country)
        VALUES ($1, $2, 'guest', 'UTC', 'SK')
        "#,
    )
    .bind(user_id)
    .bind(&username)
    .execute(&pool)
    .await
    .expect("test user must be created");

    audit::succeeded(
        &pool,
        AuthEvent::UserRoleAssigned,
        AuthEventRecord::new()
            .actor(user_id, "admin")
            .subject_user(user_id, username.as_str()),
    )
    .await;

    sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&pool)
        .await
        .expect("test user must be deleted");

    let events = auth_events(&pool).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event, AuthEvent::UserRoleAssigned.as_str());
    assert_eq!(events[0].actor_user_id, Some(user_id));
    assert_eq!(events[0].subject_name.as_deref(), Some(username.as_str()));
}

/// Installs signing material for tests that need a device session or minted
/// token. `init_jwt` is a `OnceLock`, so whichever test gets there first wins
/// and the rest are no-ops.
fn ensure_jwt() {
    if std::env::var("JWT_SECRET").is_err() {
        // Safe here: this is the only writer of this variable in the test
        // binary, and it always writes the same value.
        unsafe { std::env::set_var("JWT_SECRET", "integration-test-secret") };
    }
    let _ = server::auth::jwt::init_jwt();
}

async fn epoch_of(pool: &DatabaseContext, user_id: Uuid) -> i32 {
    sqlx::query_scalar::<_, i32>("SELECT token_epoch FROM users WHERE id = $1")
        .bind(user_id)
        .fetch_one(pool)
        .await
        .expect("the user's session epoch must be readable")
}

fn claims_at(user_id: Uuid, epoch: i32) -> Claims {
    Claims {
        sub: user_id,
        exp: i64::MAX,
        iat: 0,
        epoch,
    }
}

#[tokio::test]
async fn changing_a_password_keeps_the_current_session_and_revokes_other_devices() {
    let pool = setup_isolated_db().await;
    ensure_jwt();
    // The seeded superadmin starts without a password, so the current-password
    // check passes on an empty string and the test spends no bcrypt capacity
    // setting a fixture up.
    let user_id =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .expect("seeded superadmin must exist");

    let epoch = epoch_of(&pool, user_id).await;
    let current = device_sessions::issue(&pool, user_id, epoch, None)
        .await
        .unwrap();
    let other = device_sessions::issue(&pool, user_id, epoch, None)
        .await
        .unwrap();
    let current_id = Uuid::parse_str(&current.session_id).unwrap();
    let other_id = Uuid::parse_str(&other.session_id).unwrap();
    let server_id = Uuid::parse_str(&current.server_id).unwrap();
    let unaffected_user =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'admin'")
            .fetch_one(&pool)
            .await
            .unwrap();
    for (token_hash, pending_user) in [
        (vec![1_u8; 32], user_id),
        (vec![2_u8; 32], user_id),
        (vec![3_u8; 32], unaffected_user),
    ] {
        sqlx::query(
            "INSERT INTO auth_totp_challenges (token_hash, user_id, epoch, server_id, expires_at)
             SELECT $1, id, token_epoch, $3, $4 FROM users WHERE id = $2",
        )
        .bind(token_hash)
        .bind(pending_user)
        .bind(server_id)
        .bind(
            jiff::Timestamp::now()
                .checked_add(jiff::SignedDuration::from_secs(300))
                .unwrap()
                .to_sqlx(),
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    let mut request = authenticated_request(
        user_id,
        ChangePasswordRequest {
            current_password: String::new(),
            new_password: "new password".to_string(),
            new_password_confirmation: "new password".to_string(),
        },
    );
    request.extensions_mut().insert(SessionId(current_id));

    change_password(&pool, request)
        .await
        .expect("the current password must be accepted");

    assert_eq!(epoch_of(&pool, user_id).await, epoch);
    let remaining_challenges =
        sqlx::query_scalar::<_, Uuid>("SELECT user_id FROM auth_totp_challenges")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(remaining_challenges, vec![unaffected_user]);
    let current_claims = server::auth::jwt::validate_session_token(&current.access_token).unwrap();
    let other_claims = server::auth::jwt::validate_session_token(&other.access_token).unwrap();
    device_sessions::ensure_live(&pool, &current_claims)
        .await
        .unwrap();
    let error = device_sessions::ensure_live(&pool, &other_claims)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unauthenticated);
    device_sessions::refresh(&pool, current_id, server_id, &current.refresh_token)
        .await
        .unwrap();
    assert!(
        device_sessions::refresh(&pool, other_id, server_id, &other.refresh_token)
            .await
            .is_err()
    );
}

/// An administrator resetting a password is locking someone out, so the sessions
/// they already hold have to go with the old password.
#[tokio::test]
async fn resetting_a_password_evicts_the_target_user() {
    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let admin_id = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(&pool)
        .await
        .expect("seeded admin must exist");
    let target_id = Uuid::new_v4();
    let target_username = format!("evicted-{target_id}");
    // A reset never reads the old hash, so the fixture does not need a real one.
    sqlx::query(
        "INSERT INTO users (id, username, password_hash, role, timezone, phone_country)
         VALUES ($1, $2, 'not-a-real-hash', 'guest', 'UTC', 'SK')",
    )
    .bind(target_id)
    .bind(&target_username)
    .execute(&pool)
    .await
    .expect("target user must be created");

    let target_session = claims_at(target_id, epoch_of(&pool, target_id).await);
    let admin_session = claims_at(admin_id, epoch_of(&pool, admin_id).await);

    reset_user_password(
        &pool,
        authenticated_request(
            admin_id,
            ResetUserPasswordRequest {
                username: target_username,
                new_password: "reset password".to_string(),
                new_password_confirmation: "reset password".to_string(),
            },
        ),
    )
    .await
    .expect("admin must be able to reset a guest password");

    let error = sessions::ensure_current(&pool, &target_session)
        .await
        .expect_err("the target's existing session must be refused");
    assert_eq!(error.code(), Code::Unauthenticated);

    // Revocation is per user: evicting someone must not sign out the
    // administrator who did it.
    sessions::ensure_current(&pool, &admin_session)
        .await
        .expect("the acting admin's own session must survive");
}

/// Logout is the server ending the session, not the client forgetting it. The
/// caller's own token goes too, which is why they have to log in again.
#[tokio::test]
async fn logging_out_ends_only_the_current_device_and_is_recorded() {
    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let user_id = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(&pool)
        .await
        .expect("seeded admin must exist");

    ensure_jwt();
    let epoch = epoch_of(&pool, user_id).await;
    let phone = server::connection_management::sessions::issue(&pool, user_id, epoch, None)
        .await
        .unwrap();
    let laptop = server::connection_management::sessions::issue(&pool, user_id, epoch, None)
        .await
        .unwrap();
    let phone_claims = server::auth::jwt::validate_session_token(&phone.access_token).unwrap();
    let laptop_claims = server::auth::jwt::validate_session_token(&laptop.access_token).unwrap();
    let mut request = authenticated_request(user_id, LogoutRequest {});
    request
        .extensions_mut()
        .insert(server::connection_management::SessionId(phone_claims.sid));
    logout_handler(&pool, request).await.unwrap();
    assert_eq!(
        server::connection_management::sessions::ensure_live(&pool, &phone_claims)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    server::connection_management::sessions::ensure_live(&pool, &laptop_claims)
        .await
        .unwrap();
    sessions::ensure_current(&pool, &laptop_claims.claims)
        .await
        .unwrap();

    let events = auth_events(&pool).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event, AuthEvent::LoggedOut.as_str());
    assert!(events[0].succeeded);
    assert_eq!(events[0].actor_user_id, Some(user_id));
}

/// Evicting a user is administering them, so it follows the same ranking rule as
/// a password reset: nobody revokes at their own level or above.
#[tokio::test]
async fn an_admin_cannot_revoke_a_superadmins_sessions() {
    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let admin_id = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(&pool)
        .await
        .expect("seeded admin must exist");
    let superadmin_id =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .expect("seeded superadmin must exist");
    let superadmin_session = claims_at(superadmin_id, epoch_of(&pool, superadmin_id).await);

    let error = revoke_user_sessions(
        &pool,
        authenticated_request(
            admin_id,
            RevokeUserSessionsRequest {
                username: "superadmin".to_string(),
            },
        ),
    )
    .await
    .expect_err("admin must not revoke a superadmin's sessions");
    assert_eq!(error.code(), Code::PermissionDenied);

    sessions::ensure_current(&pool, &superadmin_session)
        .await
        .expect("the refused revocation must not have taken effect");
}

#[tokio::test]
async fn session_revocation_aborts_if_the_checked_role_is_stale() {
    let pool = setup_isolated_db().await;
    let target_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO users (id, username, password_hash, role, timezone, phone_country)
         VALUES ($1, $2, 'not-a-real-hash', 'guest', 'UTC', 'SK')",
    )
    .bind(target_id)
    .bind(format!("role-race-{target_id}"))
    .execute(&pool)
    .await
    .expect("target user must be created");

    let epoch = epoch_of(&pool, target_id).await;
    let error = sessions::revoke_all_if_role(&pool, target_id, "admin")
        .await
        .expect_err("a stale role check must not revoke sessions");

    assert_eq!(error.code(), Code::Aborted);
    assert_eq!(epoch_of(&pool, target_id).await, epoch);
}

/// The other half of revocation: a token minted after the bump has to be
/// accepted, or logout would lock the user out permanently rather than once.
#[tokio::test]
async fn a_token_minted_after_a_revocation_is_accepted() {
    let pool = setup_isolated_db().await;
    ensure_jwt();
    // The passwordless seeded superadmin logs in without bcrypt work, which is
    // beside the point of this test.
    let user_id =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .expect("seeded superadmin must exist");
    let _ = rbac::init_rbac(&pool).await;

    sessions::revoke_all(&pool, user_id)
        .await
        .expect("sessions must be revocable");

    let response = login(
        &pool,
        LoginRequest {
            client: None,
            identifier: "superadmin".to_string(),
            password: String::new(),
        },
    )
    .await
    .expect("the user must be able to log in again after a revocation");

    let claims = server::auth::jwt::validate_token(&response.into_inner().access_token)
        .expect("the minted token must verify");
    assert_eq!(claims.epoch, epoch_of(&pool, user_id).await);
    sessions::ensure_current(&pool, &claims)
        .await
        .expect("a freshly minted token must be accepted");
}

#[tokio::test]
#[serial(db)]
async fn add_role_refuses_inheritance_deeper_than_casbin_follows() {
    use common::proto::kompress::auth::AddRoleRequest;
    use server::auth::handlers::roles::add_role;
    use server::auth::middleware::AuthenticatedUser;
    use server::auth::rbac::roles::MAX_INHERITANCE_STEPS;

    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let add = |name: String, parent: String| {
        let user = Uuid::new_v4();
        let mut request = authenticated_request(user, AddRoleRequest { name, parent });
        request.extensions_mut().insert(AuthenticatedUser {
            id: user,
            role: "admin".to_string(),
        });
        add_role(&pool, request)
    };

    add("level0".to_string(), String::new()).await.unwrap();
    for step in 1..=MAX_INHERITANCE_STEPS {
        add(format!("level{step}"), format!("level{}", step - 1))
            .await
            .unwrap();
    }

    let too_deep = format!("level{}", MAX_INHERITANCE_STEPS + 1);
    let error = add(too_deep.clone(), format!("level{MAX_INHERITANCE_STEPS}"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    let created: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM roles WHERE name = $1)")
        .bind(&too_deep)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!created);
}
