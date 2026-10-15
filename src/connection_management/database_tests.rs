use super::sessions;
use crate::auth::{jwt, sessions as account_sessions};
use jiff_sqlx::ToSqlx;
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use uuid::Uuid;

fn at(value: &str) -> jiff::Timestamp {
    value.parse().unwrap()
}

// This fixture connects only to the active configured database. All relations
// are temporary and the search path excludes application schemas. No database
// is created, no migrations are applied, and closing the pool drops the fixture.
async fn fixture() -> (PgPool, Uuid) {
    let config = crate::db::DatabaseConfig::from_env()
        .expect("Load the active .env before running session tests");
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
    sqlx::raw_sql("CREATE TEMP TABLE users (id UUID PRIMARY KEY, token_epoch INTEGER NOT NULL DEFAULT 0, password_hash TEXT, role TEXT NOT NULL DEFAULT 'accountant');
        CREATE TEMP TABLE server_identity (singleton BOOLEAN, instance_id UUID);")
        .execute(&pool).await.unwrap();
    let schema = include_str!("../../migrations/20260923120000_create_connection_sessions.sql")
        .replace("CREATE TABLE", "CREATE TEMP TABLE");
    sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
        .execute(&pool)
        .await
        .unwrap();
    for migration in [
        include_str!("../../migrations/20260924010000_create_ssh_auth.sql"),
        include_str!("../../migrations/20260924020000_create_totp.sql"),
    ] {
        let schema = migration.replace("CREATE TABLE", "CREATE TEMP TABLE");
        sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
            .execute(&pool)
            .await
            .unwrap();
    }
    let policy = include_str!("../../migrations/20260924040000_create_security_policy.sql")
        .replace("CREATE TABLE", "CREATE TEMP TABLE");
    sqlx::raw_sql(sqlx::AssertSqlSafe(policy))
        .execute(&pool)
        .await
        .unwrap();
    let audit = include_str!("../../migrations/20260809182252_create_auth_events.sql")
        .replace("CREATE TABLE", "CREATE TEMP TABLE");
    sqlx::raw_sql(sqlx::AssertSqlSafe(audit))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO server_identity VALUES (true, $1)")
        .bind(Uuid::new_v4())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!(
        "../../migrations/20261012100000_auth_timestamps.sql"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO users (id) VALUES ($1)")
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();
    let _ = jwt::init_jwt();
    (pool, user)
}

#[tokio::test]
async fn rotation_detects_replay_and_does_not_revoke_another_device() {
    let (pool, user) = fixture().await;
    let first = sessions::issue(&pool, user, 0, None).await.unwrap();
    let other = sessions::issue(&pool, user, 0, None).await.unwrap();
    let id = Uuid::parse_str(&first.session_id).unwrap();
    let server = Uuid::parse_str(&first.server_id).unwrap();
    let next = sessions::refresh(&pool, id, server, &first.refresh_token)
        .await
        .unwrap();
    assert_ne!(next.refresh_token, first.refresh_token);
    assert!(at(&next.session_expires_at) >= at(&first.session_expires_at));
    assert!(
        sessions::refresh(&pool, id, server, &first.refresh_token)
            .await
            .is_err()
    );
    assert!(
        sessions::refresh(&pool, id, server, &next.refresh_token)
            .await
            .is_err()
    );
    assert!(
        sessions::ensure_live(
            &pool,
            &jwt::validate_session_token(&next.access_token).unwrap()
        )
        .await
        .is_err()
    );
    sessions::ensure_live(
        &pool,
        &jwt::validate_session_token(&other.access_token).unwrap(),
    )
    .await
    .unwrap();
    let audits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM auth_events WHERE event = 'session_refresh_rejected'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(audits, 1);
    pool.close().await;
}

#[tokio::test]
async fn invalid_random_credentials_do_not_revoke_a_valid_session() {
    let (pool, user) = fixture().await;
    let issued = sessions::issue(&pool, user, 0, None).await.unwrap();
    let id = Uuid::parse_str(&issued.session_id).unwrap();
    let server = Uuid::parse_str(&issued.server_id).unwrap();
    assert!(
        sessions::refresh(&pool, id, server, &"a".repeat(64))
            .await
            .is_err()
    );
    sessions::refresh(&pool, id, server, &issued.refresh_token)
        .await
        .unwrap();
    pool.close().await;
}

#[tokio::test]
async fn identity_epoch_and_idle_expiry_apply_to_access_and_refresh() {
    let (pool, user) = fixture().await;
    sqlx::query("UPDATE auth_security_policy SET idle_seconds = 1800")
        .execute(&pool)
        .await
        .unwrap();
    let issued = sessions::issue(&pool, user, 0, None).await.unwrap();
    let id = Uuid::parse_str(&issued.session_id).unwrap();
    let server = Uuid::parse_str(&issued.server_id).unwrap();
    let mut claims = jwt::validate_session_token(&issued.access_token).unwrap();
    claims.aud = Uuid::new_v4();
    assert!(sessions::ensure_live(&pool, &claims).await.is_err());
    assert!(
        sessions::refresh(&pool, id, claims.aud, &issued.refresh_token)
            .await
            .is_err()
    );
    claims.aud = server;
    sqlx::query("UPDATE connection_sessions SET last_activity_at = TIMESTAMPTZ '1970-01-01 00:00:00+00' WHERE id = $1").bind(id).execute(&pool).await.unwrap();
    assert!(sessions::ensure_live(&pool, &claims).await.is_err());
    assert!(
        sessions::refresh(&pool, id, server, &issued.refresh_token)
            .await
            .is_err()
    );
    let issued = sessions::issue(&pool, user, 0, None).await.unwrap();
    account_sessions::revoke_all(&pool, user).await.unwrap();
    assert!(
        account_sessions::ensure_current(
            &pool,
            &jwt::validate_session_token(&issued.access_token)
                .unwrap()
                .claims
        )
        .await
        .is_err()
    );
    assert!(
        sessions::refresh(
            &pool,
            Uuid::parse_str(&issued.session_id).unwrap(),
            server,
            &issued.refresh_token
        )
        .await
        .is_err()
    );
    pool.close().await;
}

#[tokio::test]
async fn explicit_clone_identity_reset_invalidates_copied_sessions() {
    let (pool, user) = fixture().await;
    let issued = sessions::issue(&pool, user, 0, None).await.unwrap();
    let old = Uuid::parse_str(&issued.server_id).unwrap();
    assert!(
        super::maintenance::reset_identity(&pool, Uuid::new_v4())
            .await
            .is_err()
    );
    assert_eq!(sessions::server_id(&pool).await.unwrap(), old);
    let next = super::maintenance::reset_identity(&pool, old)
        .await
        .unwrap();
    assert_ne!(next, old);
    assert!(
        sessions::ensure_live(
            &pool,
            &jwt::validate_session_token(&issued.access_token).unwrap()
        )
        .await
        .is_err()
    );
    pool.close().await;
}

#[tokio::test]
async fn refresh_slides_unused_expiry_without_resetting_user_idle_time() {
    let (pool, user) = fixture().await;
    sqlx::query("UPDATE auth_security_policy SET idle_seconds = 1800")
        .execute(&pool)
        .await
        .unwrap();
    let device = common::proto::komp_ac::connection_management::ClientInfo {
        installation_id: Uuid::new_v4().to_string(),
        device_label: "Remembered terminal".into(),
        kind: common::proto::komp_ac::connection_management::ClientKind::Tui as i32,
        remember: true,
        ..Default::default()
    };
    let issued = sessions::issue(&pool, user, 0, Some(device)).await.unwrap();
    assert!(at(&issued.session_expires_at) <= sessions::after(2592000).unwrap());
    assert!(issued.persistent);
    assert_eq!(issued.idle_timeout_seconds, Some(1800));
    let id = Uuid::parse_str(&issued.session_id).unwrap();
    let activity = sessions::now()
        .checked_sub(jiff::SignedDuration::from_secs(60))
        .unwrap();
    let previous_expiry = at(&issued.session_expires_at)
        .checked_sub(jiff::SignedDuration::from_secs(120))
        .unwrap();
    sqlx::query("UPDATE connection_sessions SET last_activity_at = $2, created_at = created_at - INTERVAL '120 seconds', last_refresh_at = last_refresh_at - INTERVAL '120 seconds', expires_at = $3 WHERE id = $1")
        .bind(id).bind(activity.to_sqlx()).bind(previous_expiry.to_sqlx()).execute(&pool).await.unwrap();
    let next = sessions::refresh(
        &pool,
        id,
        Uuid::parse_str(&issued.server_id).unwrap(),
        &issued.refresh_token,
    )
    .await
    .unwrap();
    assert!(at(&next.session_expires_at) > previous_expiry);
    assert_eq!(
        next.idle_expires_at.as_deref().map(|time| at(time).as_second()),
        Some(
            activity
                .checked_add(jiff::SignedDuration::from_secs(i64::from(
                    issued.idle_timeout_seconds.unwrap()
                )))
                .unwrap()
                .as_second()
        )
    );
    let after: jiff_sqlx::Timestamp =
        sqlx::query_scalar("SELECT last_activity_at FROM connection_sessions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(activity, after.to_jiff());
    pool.close().await;
}

#[tokio::test]
async fn unused_refresh_and_reauthentication_deadlines_both_end_sessions() {
    let (pool, user) = fixture().await;
    sqlx::query("UPDATE auth_security_policy SET refresh_unused_seconds = 3600, reauthenticate_seconds = 7200")
        .execute(&pool).await.unwrap();
    for (created_age, refreshed_age) in [(100, 3601), (7201, 100)] {
        let issued = sessions::issue(&pool, user, 0, None).await.unwrap();
        let id = Uuid::parse_str(&issued.session_id).unwrap();
        sqlx::query(
            "UPDATE connection_sessions SET created_at = $2, last_refresh_at = $3 WHERE id = $1",
        )
        .bind(id)
        .bind(
            sessions::now()
                .checked_sub(jiff::SignedDuration::from_secs(created_age))
                .unwrap()
                .to_sqlx(),
        )
        .bind(
            sessions::now()
                .checked_sub(jiff::SignedDuration::from_secs(refreshed_age))
                .unwrap()
                .to_sqlx(),
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            sessions::ensure_live(
                &pool,
                &jwt::validate_session_token(&issued.access_token).unwrap()
            )
            .await
            .is_err()
        );
        assert!(
            sessions::refresh(
                &pool,
                id,
                Uuid::parse_str(&issued.server_id).unwrap(),
                &issued.refresh_token
            )
            .await
            .is_err()
        );
    }
    pool.close().await;
}
