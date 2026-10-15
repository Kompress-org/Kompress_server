use super::{SshAuth, flows::Binding, service::binding};
use crate::{
    auth::{jwt, middleware::authenticate_for_setup as authenticate},
    connection_management::sessions,
};
use common::{
    proto::komp_ac::{
        connection_management::{ClientInfo, ClientKind, SessionCredentials},
        ssh_auth::*,
    },
    ssh_auth,
};
use jiff_sqlx::ToSqlx;
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use ssh_key::{PrivateKey, private::Ed25519Keypair};
use std::sync::Arc;
use tonic::Request;
use uuid::Uuid;

const PASSWORD: &str = "test-only-current-password";
#[tokio::test]
async fn ssh_verification_satisfies_combined_policy_in_the_same_session() {
    use common::proto::komp_ac::auth::ChangePasswordRequest;
    let f = Fixture::new().await;
    f.register().await;
    sqlx::query("UPDATE auth_security_policy SET sensitive_groups = '[[1,2]]'")
        .execute(f.pool())
        .await
        .unwrap();
    let body = || ChangePasswordRequest {
        current_password: String::new(),
        new_password: "replacement-password".into(),
        new_password_confirmation: "replacement-password".into(),
    };
    assert!(
        crate::auth::handlers::password::change_password(f.pool(), f.request(body()).await)
            .await
            .is_err()
    );
    let request = f
        .request(BeginLoginRequest {
            fingerprint: ssh_auth::fingerprint(f.key.public_key()),
            purpose: Purpose::Verify as i32,
            ..Default::default()
        })
        .await;
    let actor = binding(&request).unwrap();
    let challenge = f.service.begin_verification(request).await.unwrap();
    assert_eq!(challenge.purpose, Purpose::Verify as i32);
    let finish = FinishRequest {
        id: challenge.id.clone(),
        signature: f.signature(&challenge),
    };
    assert!(f.service.finish(finish.clone(), None).await.is_err());
    f.service.finish(finish.clone(), Some(actor)).await.unwrap();
    assert!(f.service.finish(finish, Some(actor)).await.is_err());
    crate::auth::handlers::password::change_password(f.pool(), f.request(body()).await)
        .await
        .unwrap();
    let hash: String = sqlx::query_scalar("SELECT password_hash FROM users WHERE id = $1")
        .bind(f.user)
        .fetch_one(f.pool())
        .await
        .unwrap();
    assert!(
        crate::auth::identity::verify_password("replacement-password", &hash)
            .await
            .unwrap()
    );
    f.pool().close().await;
}

#[tokio::test]
async fn removing_the_last_key_required_by_policy_is_rejected() {
    let f = Fixture::new().await;
    f.register().await;
    sqlx::query("UPDATE auth_security_policy SET login_groups = '[[2]]'")
        .execute(f.pool())
        .await
        .unwrap();
    let request = f
        .request(RemoveKeyRequest {
            id: f.key_id().await,
            user_id: String::new(),
            current_password: PASSWORD.into(),
        })
        .await;
    assert_eq!(
        f.service.remove(request).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    f.pool().close().await;
}

#[tokio::test]
async fn first_password_requires_recent_ssh_login_when_key_is_configured() {
    use common::proto::komp_ac::auth::ChangePasswordRequest;
    let f = Fixture::new().await;
    f.register().await;
    sqlx::query("UPDATE auth_security_policy SET sensitive_groups = '[[2]]'")
        .execute(f.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE users SET password_hash = NULL WHERE id = $1")
        .bind(f.user)
        .execute(f.pool())
        .await
        .unwrap();
    let body = || ChangePasswordRequest {
        current_password: String::new(),
        new_password: "first-password".into(),
        new_password_confirmation: "first-password".into(),
    };
    let change = f.request(body()).await;
    assert_eq!(
        crate::auth::handlers::password::change_password(f.pool(), change)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let session = f.login().await;
    sqlx::query("UPDATE connection_sessions SET ssh_verified_at = $2 WHERE id = $1")
        .bind(Uuid::parse_str(&session.session_id).unwrap())
        .bind(
            sessions::now()
                .checked_sub(jiff::SignedDuration::from_secs(301))
                .unwrap()
                .to_sqlx(),
        )
        .execute(f.pool())
        .await
        .unwrap();
    let change = authenticated(f.pool(), &session.access_token, body()).await;
    assert_eq!(
        crate::auth::handlers::password::change_password(f.pool(), change)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let session = f.login().await;
    let change = authenticated(f.pool(), &session.access_token, body()).await;
    crate::auth::handlers::password::change_password(f.pool(), change)
        .await
        .unwrap();
    let hash: String = sqlx::query_scalar("SELECT password_hash FROM users WHERE id = $1")
        .bind(f.user)
        .fetch_one(f.pool())
        .await
        .unwrap();
    assert!(
        crate::auth::identity::verify_password("first-password", &hash)
            .await
            .unwrap()
    );
    f.pool().close().await;
}

struct Fixture {
    service: Arc<SshAuth>,
    user: Uuid,
    session: SessionCredentials,
    key: PrivateKey,
}
impl Fixture {
    async fn new() -> Self {
        // Only the database selected by the active environment is used. Every
        // test table is temporary and application schemas are excluded.
        let config = crate::db::DatabaseConfig::from_env()
            .expect("Load the active .env before running SSH authentication database tests");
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
        sqlx::raw_sql("CREATE TEMP TABLE users (id UUID PRIMARY KEY, username TEXT NOT NULL, email TEXT, password_hash TEXT, role TEXT NOT NULL, timezone TEXT NOT NULL, phone_country TEXT NOT NULL, token_epoch INTEGER NOT NULL DEFAULT 0);
            CREATE TEMP TABLE server_identity (singleton BOOLEAN, instance_id UUID);")
            .execute(&pool).await.unwrap();
        for migration in [
            include_str!("../../migrations/20260923120000_create_connection_sessions.sql"),
            include_str!("../../migrations/20260924010000_create_ssh_auth.sql"),
            include_str!("../../migrations/20260924020000_create_totp.sql"),
            include_str!("../../migrations/20260924040000_create_security_policy.sql"),
            include_str!("../../migrations/20260809182252_create_auth_events.sql"),
            include_str!("../../migrations/20261012100000_auth_timestamps.sql"),
        ] {
            let schema = migration.replace("CREATE TABLE", "CREATE TEMP TABLE");
            sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
                .execute(&pool)
                .await
                .unwrap();
        }
        let user = Uuid::new_v4();
        let hash = bcrypt::hash(PASSWORD, 4).unwrap();
        sqlx::query("INSERT INTO users (id, username, email, password_hash, role, timezone, phone_country) VALUES ($1, 'accountant', 'accountant@example.test', $2, 'user', 'Europe/Bratislava', 'SK')")
            .bind(user).bind(hash).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO server_identity VALUES (true, $1)")
            .bind(Uuid::new_v4())
            .execute(&pool)
            .await
            .unwrap();
        let _ = jwt::init_jwt();
        let mut session = sessions::issue(&pool, user, 0, Some(client()))
            .await
            .unwrap();
        sessions::authenticated_on(
            &mut *pool.acquire().await.unwrap(),
            user,
            0,
            &mut session,
            None,
        )
        .await
        .unwrap();
        Self {
            service: SshAuth::new(pool),
            user,
            session,
            key: Ed25519Keypair::from_seed(&[42; 32]).into(),
        }
    }
    fn pool(&self) -> &PgPool {
        &self.service.pool
    }
    async fn request<T: Send + Sync + 'static>(&self, value: T) -> Request<T> {
        authenticated(self.pool(), &self.session.access_token, value).await
    }
    fn signature(&self, challenge: &Challenge) -> String {
        self.key
            .sign(
                ssh_auth::NAMESPACE,
                ssh_auth::HashAlg::Sha512,
                &ssh_auth::message(challenge).unwrap(),
            )
            .unwrap()
            .to_pem(ssh_auth::LineEnding::LF)
            .unwrap()
    }
    async fn start_registration(
        &self,
        password: &str,
    ) -> Result<(Challenge, Binding), tonic::Status> {
        let request = self
            .request(BeginRegistrationRequest {
                public_key: self.key.public_key().to_openssh().unwrap(),
                label: "Accountant laptop".into(),
                current_password: password.into(),
            })
            .await;
        let binding = binding(&request).unwrap();
        Ok((self.service.begin_registration(request).await?, binding))
    }
    async fn register(&self) {
        let (challenge, binding) = self.start_registration(PASSWORD).await.unwrap();
        let signature = self.signature(&challenge);
        let response = self
            .service
            .finish(
                FinishRequest {
                    id: challenge.id,
                    signature,
                },
                Some(binding),
            )
            .await
            .unwrap();
        assert!(response.session.is_none());
    }
    async fn begin_login(&self) -> Challenge {
        self.service
            .begin_login(BeginLoginRequest {
                identifier: "accountant".into(),
                fingerprint: ssh_auth::fingerprint(self.key.public_key()),
                client: Some(client()),
                purpose: Purpose::Login as i32,
            })
            .await
            .unwrap()
    }
    async fn login(&self) -> SessionCredentials {
        let challenge = self.begin_login().await;
        let signature = self.signature(&challenge);
        let response = self
            .service
            .finish(
                FinishRequest {
                    id: challenge.id,
                    signature,
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(response.user_id, self.user.to_string());
        response.session.unwrap()
    }
    async fn key_id(&self) -> String {
        let request = self
            .request(ListKeysRequest {
                user_id: String::new(),
            })
            .await;
        let list = self.service.list(request).await.unwrap();
        assert_eq!(list.keys.len(), 1);
        list.keys[0].id.clone()
    }
}
fn client() -> ClientInfo {
    ClientInfo {
        installation_id: Uuid::new_v4().to_string(),
        device_label: "Test device".into(),
        kind: ClientKind::Tui as i32,
        version: "test".into(),
        remember: false,
        ..Default::default()
    }
}
async fn authenticated<T: Send + Sync + 'static>(
    pool: &PgPool,
    token: &str,
    body: T,
) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    authenticate(pool, &mut request).await.unwrap();
    request
}

#[tokio::test]
async fn password_and_key_ownership_are_both_required_for_enrollment() {
    let f = Fixture::new().await;
    assert!(f.start_registration("wrong password").await.is_err());
    let (challenge, binding) = f.start_registration(PASSWORD).await.unwrap();
    let id = challenge.id.clone();
    assert!(
        f.service
            .finish(
                FinishRequest {
                    id: id.clone(),
                    signature: "invalid".into()
                },
                Some(binding)
            )
            .await
            .is_err()
    );
    assert!(
        f.service
            .finish(
                FinishRequest {
                    id,
                    signature: f.signature(&challenge)
                },
                Some(binding)
            )
            .await
            .is_err()
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM auth_ssh_keys")
        .fetch_one(f.pool())
        .await
        .unwrap();
    assert_eq!(count, 0);
    f.register().await;
    let (challenge, binding) = f.start_registration(PASSWORD).await.unwrap();
    assert_eq!(
        f.service
            .finish(
                FinishRequest {
                    signature: f.signature(&challenge),
                    id: challenge.id
                },
                Some(binding)
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    let registered = f.key_id().await;
    assert!(!registered.is_empty());
    f.pool().close().await;
}

#[tokio::test]
async fn removal_revokes_key_sessions_including_renewed_tokens_and_pending_login() {
    let f = Fixture::new().await;
    f.register().await;
    let issued = f.login().await;
    let second = f.login().await;
    let renewed = sessions::refresh(
        f.pool(),
        Uuid::parse_str(&issued.session_id).unwrap(),
        Uuid::parse_str(&issued.server_id).unwrap(),
        &issued.refresh_token,
    )
    .await
    .unwrap();
    let pending = f.begin_login().await;
    let key_id = f.key_id().await;
    let request = authenticated(
        f.pool(),
        &renewed.access_token,
        RemoveKeyRequest {
            id: key_id,
            user_id: String::new(),
            current_password: PASSWORD.into(),
        },
    )
    .await;
    assert!(
        f.service
            .remove(request)
            .await
            .unwrap()
            .current_session_revoked
    );
    for session in [&renewed, &second] {
        assert!(
            sessions::ensure_live(
                f.pool(),
                &jwt::validate_session_token(&session.access_token).unwrap()
            )
            .await
            .is_err()
        );
        assert!(
            sessions::refresh(
                f.pool(),
                Uuid::parse_str(&session.session_id).unwrap(),
                Uuid::parse_str(&session.server_id).unwrap(),
                &session.refresh_token
            )
            .await
            .is_err()
        );
    }
    sessions::ensure_live(
        f.pool(),
        &jwt::validate_session_token(&f.session.access_token).unwrap(),
    )
    .await
    .unwrap();
    assert!(
        f.service
            .finish(
                FinishRequest {
                    signature: f.signature(&pending),
                    id: pending.id
                },
                None
            )
            .await
            .is_err()
    );
    assert!(
        f.service
            .begin_login(BeginLoginRequest {
                identifier: "accountant".into(),
                fingerprint: ssh_auth::fingerprint(f.key.public_key()),
                client: Some(client()),
                purpose: Purpose::Login as i32
            })
            .await
            .is_err()
    );
    f.pool().close().await;
}

#[tokio::test]
async fn epoch_identity_corruption_and_session_revocation_fail_closed() {
    let f = Fixture::new().await;
    let (registration, binding) = f.start_registration(PASSWORD).await.unwrap();
    sqlx::query("UPDATE connection_sessions SET revoked_at = $1 WHERE id = $2")
        .bind(sessions::now().to_sqlx())
        .bind(binding.session)
        .execute(f.pool())
        .await
        .unwrap();
    assert!(
        f.service
            .finish(
                FinishRequest {
                    signature: f.signature(&registration),
                    id: registration.id
                },
                Some(binding)
            )
            .await
            .is_err()
    );
    // A separate newly issued password session can register the key.
    let session = sessions::issue(f.pool(), f.user, 0, Some(client()))
        .await
        .unwrap();
    let f = Fixture { session, ..f };
    f.register().await;
    let epoch_challenge = f.begin_login().await;
    sqlx::query("UPDATE users SET token_epoch = 1 WHERE id = $1")
        .bind(f.user)
        .execute(f.pool())
        .await
        .unwrap();
    assert!(
        f.service
            .finish(
                FinishRequest {
                    signature: f.signature(&epoch_challenge),
                    id: epoch_challenge.id
                },
                None
            )
            .await
            .is_err()
    );
    let server_challenge = f.begin_login().await;
    sqlx::query("UPDATE server_identity SET instance_id = $1")
        .bind(Uuid::new_v4())
        .execute(f.pool())
        .await
        .unwrap();
    assert!(
        f.service
            .finish(
                FinishRequest {
                    signature: f.signature(&server_challenge),
                    id: server_challenge.id
                },
                None
            )
            .await
            .is_err()
    );
    let corrupt_challenge = f.begin_login().await;
    sqlx::query("UPDATE auth_ssh_keys SET public_key = 'corrupt'")
        .execute(f.pool())
        .await
        .unwrap();
    assert!(
        f.service
            .finish(
                FinishRequest {
                    signature: f.signature(&corrupt_challenge),
                    id: corrupt_challenge.id
                },
                None
            )
            .await
            .is_err()
    );
    f.pool().close().await;
}

#[tokio::test]
async fn removal_requires_password_and_cannot_delete_another_accounts_key() {
    let f = Fixture::new().await;
    f.register().await;
    let key_id = f.key_id().await;
    let issued = f.login().await;
    let request = f
        .request(RemoveKeyRequest {
            id: key_id.clone(),
            user_id: String::new(),
            current_password: "wrong".into(),
        })
        .await;
    assert!(f.service.remove(request).await.is_err());
    let other = Uuid::new_v4();
    sqlx::query("INSERT INTO users (id, username, password_hash, role, timezone, phone_country) SELECT $1, 'other', password_hash, role, timezone, phone_country FROM users WHERE id = $2")
        .bind(other).bind(f.user).execute(f.pool()).await.unwrap();
    let other_session = sessions::issue(f.pool(), other, 0, Some(client()))
        .await
        .unwrap();
    let request = authenticated(
        f.pool(),
        &other_session.access_token,
        RemoveKeyRequest {
            id: key_id,
            user_id: String::new(),
            current_password: PASSWORD.into(),
        },
    )
    .await;
    assert!(f.service.remove(request).await.is_err());
    sessions::ensure_live(
        f.pool(),
        &jwt::validate_session_token(&issued.access_token).unwrap(),
    )
    .await
    .unwrap();
    assert!(!f.key_id().await.is_empty());
    f.pool().close().await;
}

#[tokio::test]
async fn ssh_login_requires_second_factor_and_preserves_key_session_binding() {
    use common::proto::komp_ac::auth::{
        CompleteSecondFactorRequest, SecondFactorProof, second_factor_proof::Value,
        two_factor_auth_server::TwoFactorAuth,
    };
    use sha2::{Digest, Sha256};
    let f = Fixture::new().await;
    f.register().await;
    let code = "A".repeat(32);
    sqlx::query("INSERT INTO auth_totp (user_id, secret, recovery_hashes) VALUES ($1, $2, $3)")
        .bind(f.user)
        .bind(vec![0u8; 48])
        .bind(vec![Sha256::digest(code.as_bytes()).to_vec()])
        .execute(f.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE auth_security_policy SET login_groups = '[[1,3],[2,3]]', sensitive_groups = '[[1,3],[2,3]]'").execute(f.pool()).await.unwrap();
    let challenge = f.begin_login().await;
    let response = f
        .service
        .finish(
            FinishRequest {
                signature: f.signature(&challenge),
                id: challenge.id,
            },
            None,
        )
        .await
        .unwrap();
    assert!(response.session.is_none());
    assert_eq!(response.user_id, f.user.to_string());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM connection_sessions")
        .fetch_one(f.pool())
        .await
        .unwrap();
    assert_eq!(count, 1);
    let factor = crate::auth::totp::TwoFactorService {
        pool: f.pool().clone(),
    };
    let verified = factor
        .complete_login(Request::new(CompleteSecondFactorRequest {
            token: response.second_factor.unwrap().token,
            proof: Some(SecondFactorProof {
                value: Some(Value::RecoveryCode(code)),
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    let session = verified.session.unwrap();
    let key: Uuid =
        sqlx::query_scalar("SELECT key_id FROM auth_ssh_key_sessions WHERE session_id = $1")
            .bind(Uuid::parse_str(&session.session_id).unwrap())
            .fetch_one(f.pool())
            .await
            .unwrap();
    assert_eq!(key.to_string(), f.key_id().await);
    let primary: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM auth_events WHERE event = 'ssh_primary_verified' AND succeeded",
    )
    .fetch_one(f.pool())
    .await
    .unwrap();
    let completed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM auth_events WHERE event = 'ssh_key_login' AND succeeded",
    )
    .fetch_one(f.pool())
    .await
    .unwrap();
    assert_eq!((primary, completed), (1, 1));
    f.pool().close().await;
}
