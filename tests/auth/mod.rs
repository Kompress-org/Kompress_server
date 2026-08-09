use common::proto::komp_ac::auth::{LoginRequest, RegisterRequest};
use server::auth::audit::{self, AuthEvent, AuthEventRecord};
use server::auth::handlers::login::login;
use server::auth::handlers::register::register;
use server::auth::{jwt::Claims, rbac};
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::setup_isolated_db;

#[derive(sqlx::FromRow)]
struct StoredAuthEvent {
    event: String,
    succeeded: bool,
    actor_user_id: Option<Uuid>,
    actor_name: Option<String>,
    subject_name: Option<String>,
    detail: Option<String>,
}

async fn auth_events(pool: &sqlx::PgPool) -> Vec<StoredAuthEvent> {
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
    let suffix = Uuid::new_v4();
    let username = format!("existing-{suffix}");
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
