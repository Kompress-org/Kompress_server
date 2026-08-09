use server::auth::logic::{jwt::Claims, rbac};
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::setup_isolated_db;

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
