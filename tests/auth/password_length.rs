// tests/auth/password_length.rs
//
// bcrypt reads only the first 72 bytes. A longer password has to be refused at
// every entry instead of being cut, and the limit counts bytes, not characters.

use super::*;
use common::password::MAX_PASSWORD_BYTES;
use tonic::{Response, Status};

fn registration(username: &str, password: &str) -> RegisterRequest {
    RegisterRequest {
        username: username.to_string(),
        email: format!("{username}@example.test"),
        password: password.to_string(),
        password_confirmation: password.to_string(),
        timezone: "UTC".to_string(),
        phone_country: "SK".to_string(),
    }
}

fn credentials(identifier: &str, password: &str) -> LoginRequest {
    LoginRequest {
        client: None,
        identifier: identifier.to_string(),
        password: password.to_string(),
    }
}

fn assert_too_long<T>(result: Result<Response<T>, Status>) {
    let error = result
        .err()
        .expect("a password over the limit must be refused");
    assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
    assert!(error.message().starts_with("Password is too long."));
    assert!(error.message().contains(&MAX_PASSWORD_BYTES.to_string()));
}

#[tokio::test]
async fn a_password_at_the_byte_limit_registers_and_signs_in() {
    let pool = setup_isolated_db().await;
    ensure_jwt();
    let _ = rbac::init_rbac(&pool).await;
    let longest = "č".repeat(35) + "a";
    assert_eq!(longest.len(), MAX_PASSWORD_BYTES);

    register(&pool, registration("longest", &longest))
        .await
        .expect("a password at the limit must be accepted");
    login(&pool, credentials("longest", &longest))
        .await
        .expect("the same password must sign in");

    let other_end = "č".repeat(35) + "b";
    let error = login(&pool, credentials("longest", &other_end))
        .await
        .expect_err("the last byte must count");
    assert_eq!(error.code(), Code::Unauthenticated);
}

#[tokio::test]
async fn a_password_over_the_byte_limit_is_refused_at_every_entry() {
    let pool = setup_isolated_db().await;
    ensure_jwt();
    let _ = rbac::init_rbac(&pool).await;
    // 36 characters, but 72 bytes.
    let too_long = "č".repeat(36);
    let user_id =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .expect("seeded superadmin must exist");
    let session = device_sessions::issue(&pool, user_id, epoch_of(&pool, user_id).await, None)
        .await
        .unwrap();
    let session_id = Uuid::parse_str(&session.session_id).unwrap();
    let change = |current: &str, new: &str| {
        let mut request = authenticated_request(
            user_id,
            ChangePasswordRequest {
                current_password: current.to_string(),
                new_password: new.to_string(),
                new_password_confirmation: new.to_string(),
            },
        );
        request.extensions_mut().insert(SessionId(session_id));
        change_password(&pool, request)
    };

    assert_too_long(register(&pool, registration("too-long", &too_long)).await);
    assert_too_long(change("", &too_long).await);
    assert_too_long(
        reset_user_password(
            &pool,
            authenticated_request(
                user_id,
                ResetUserPasswordRequest {
                    username: "admin".to_string(),
                    new_password: too_long.clone(),
                    new_password_confirmation: too_long.clone(),
                },
            ),
        )
        .await,
    );
    let changed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM users WHERE username = 'too-long' OR password_hash IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(changed, 0);

    // The current password is checked only on an account that has one.
    change("", "a valid password")
        .await
        .expect("the first password must be accepted");
    assert_too_long(change(&too_long, "another password").await);

    // The reply is the same for a known and an unknown account.
    for identifier in ["superadmin", "nobody-by-that-name"] {
        assert_too_long(login(&pool, credentials(identifier, &too_long)).await);
    }
    let refused = auth_events(&pool)
        .await
        .into_iter()
        .filter(|event| event.event == AuthEvent::LoginFailed.as_str())
        .map(|event| (event.actor_name, event.detail))
        .collect::<Vec<_>>();
    let detail = Some("Password is over the length limit".to_string());
    assert_eq!(
        refused,
        [
            (Some("superadmin".to_string()), detail.clone()),
            (Some("nobody-by-that-name".to_string()), detail),
        ]
    );
}
