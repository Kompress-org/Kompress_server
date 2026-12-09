use super::{SessionId, sessions};
use crate::auth::{
    audit::{self, AuthEvent, AuthEventRecord},
    middleware::authenticate,
    rbac,
};
use common::proto::kompress::connection_management::{
    connection_management_server::ConnectionManagement, *,
};
use jiff_sqlx::ToSqlx;
use sqlx::PgPool;
use tonic::{Request, Response, Status};
use uuid::Uuid;

pub struct ConnectionManagementService {
    pub pool: PgPool,
}
fn uuid(value: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(value)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-3603e1b95f17"))
}
fn current<T>(request: &Request<T>) -> Result<Uuid, Status> {
    request
        .extensions()
        .get::<SessionId>()
        .map(|id| id.0)
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-e19fd8522c51"))
}

impl ConnectionManagementService {
    async fn authorize_user<T>(&self, request: &Request<T>, user: Uuid) -> Result<String, Status> {
        let actor = rbac::claims(request)?.sub;
        let role: String = sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", user)
            .fetch_optional(&self.pool)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-4a1793e9900c"))?;
        if user != actor {
            crate::auth::security_policy::require(&self.pool, request).await?;
            rbac::authorize_area(&self.pool, request, rbac::area::USER).await?;
            if !rbac::outranks(&rbac::role_of(&self.pool, request).await?, &role) {
                return Err(crate::i18n::status(
                    tonic::Code::PermissionDenied,
                    "server-608a5243a67e",
                ));
            }
        }
        Ok(role)
    }
}

#[tonic::async_trait]
impl ConnectionManagement for ConnectionManagementService {
    async fn refresh_session(
        &self,
        request: Request<RefreshSessionRequest>,
    ) -> Result<Response<SessionCredentials>, Status> {
        crate::auth::identity::rate_limit::check_login(&request)?;
        let input = request.into_inner();
        Ok(Response::new(
            sessions::refresh(
                &self.pool,
                uuid(&input.session_id)?,
                uuid(&input.server_id)?,
                &input.refresh_token,
            )
            .await?,
        ))
    }

    async fn list_sessions(
        &self,
        mut request: Request<ListSessionsRequest>,
    ) -> Result<Response<ListSessionsResponse>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = rbac::claims(&request)?.sub;
        let user = if request.get_ref().user_id.is_empty() {
            actor
        } else {
            uuid(&request.get_ref().user_id)?
        };
        let role = self.authorize_user(&request, user).await?;
        let session = current(&request)?;
        let rows = sqlx::query!(
            r#"SELECT s.id, s.user_id, s.device_label, s.client_kind, s.client_version, s.created_at AS "created_at: jiff_sqlx::Timestamp",
             s.last_activity_at AS "last_activity_at: jiff_sqlx::Timestamp", s.expires_at AS "expires_at: jiff_sqlx::Timestamp",
             (s.revoked_at IS NOT NULL OR s.epoch <> u.token_epoch OR s.expires_at <= $3 OR (s.idle_seconds IS NOT NULL AND s.last_activity_at + make_interval(secs => s.idle_seconds::DOUBLE PRECISION) <= $3)) AS "revoked!"
             FROM connection_sessions s JOIN users u ON u.id = s.user_id
             WHERE s.user_id = $1 AND u.role = $2 ORDER BY s.created_at DESC LIMIT 200"#,
            user, role, sessions::now().to_sqlx() as _).fetch_all(&self.pool).await.map_err(crate::error::internal)?;
        Ok(Response::new(ListSessionsResponse {
            sessions: rows
                .into_iter()
                .map(|row| DeviceSession {
                    id: row.id.to_string(),
                    user_id: row.user_id.to_string(),
                    device_label: row.device_label,
                    kind: row.client_kind,
                    client_version: row.client_version,
                    created_at: row.created_at.to_jiff().to_string(),
                    last_activity_at: row.last_activity_at.to_jiff().to_string(),
                    expires_at: row.expires_at.to_jiff().to_string(),
                    current: row.id == session,
                    revoked: row.revoked,
                })
                .collect(),
        }))
    }

    async fn revoke_session(
        &self,
        mut request: Request<RevokeSessionRequest>,
    ) -> Result<Response<SessionOperationResponse>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = rbac::claims(&request)?.sub;
        crate::auth::security_policy::require(&self.pool, &request).await?;
        let id = uuid(&request.get_ref().session_id)?;
        let user: Uuid =
            sqlx::query_scalar!("SELECT user_id FROM connection_sessions WHERE id = $1", id)
                .fetch_optional(&self.pool)
                .await
                .map_err(crate::error::internal)?
                .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-0969eab86273"))?;
        let role = self.authorize_user(&request, user).await?;
        let updated = sqlx::query!(
            "UPDATE connection_sessions s SET revoked_at = COALESCE(s.revoked_at, $3)
            FROM users u WHERE s.id = $1 AND s.user_id = u.id AND u.role = $2",
            id,
            role,
            sessions::now().to_sqlx() as _,
        )
        .execute(&self.pool)
        .await
        .map_err(crate::error::internal)?;
        if updated.rows_affected() != 1 {
            return Err(crate::i18n::status(
                tonic::Code::Aborted,
                "server-2b4f83676d79",
            ));
        }
        audit::succeeded(
            &self.pool,
            AuthEvent::DeviceSessionRevoked,
            AuthEventRecord::new()
                .actor(actor, rbac::role_of(&self.pool, &request).await?)
                .subject_user(user, "")
                .detail(id.to_string()),
        )
        .await;
        Ok(Response::new(SessionOperationResponse {}))
    }

    async fn revoke_all_sessions(
        &self,
        mut request: Request<RevokeAllSessionsRequest>,
    ) -> Result<Response<SessionOperationResponse>, Status> {
        authenticate(&self.pool, &mut request).await?;
        let actor = rbac::claims(&request)?.sub;
        crate::auth::security_policy::require(&self.pool, &request).await?;
        crate::auth::sessions::revoke_all(&self.pool, actor).await?;
        audit::succeeded(
            &self.pool,
            AuthEvent::SessionsRevoked,
            AuthEventRecord::new().subject_user(actor, ""),
        )
        .await;
        Ok(Response::new(SessionOperationResponse {}))
    }

    async fn touch_session(
        &self,
        mut request: Request<TouchSessionRequest>,
    ) -> Result<Response<SessionOperationResponse>, Status> {
        crate::auth::middleware::authenticate_for_setup(&self.pool, &mut request).await?;
        sqlx::query!(
            "UPDATE connection_sessions SET last_activity_at = $2
            WHERE id = $1 AND last_activity_at < $2::timestamptz - INTERVAL '15 seconds' AND revoked_at IS NULL",
            current(&request)?,
            sessions::now().to_sqlx() as _,
        )
        .execute(&self.pool)
        .await
        .map_err(crate::error::internal)?;
        Ok(Response::new(SessionOperationResponse {}))
    }
}
