// src/auth/middleware.rs
//
// The one place a token becomes request state.
//
// [`AuthLayer`] is a tower layer rather than a `tonic::service::Interceptor` for
// a single reason: deciding whether a token is still live requires reading the
// user's session epoch, `Interceptor::call` is synchronous, and a check that
// cannot await cannot ask the database anything. Every authenticated service is
// wrapped in the layer, so no handler has to remember the check -- which is not
// a hypothetical concern: while authentication was a per-handler call,
// `SetTimezone` shipped without one and rejected every request it received.
//
// `AuthService` is the one service that cannot sit behind the layer, because
// Register and Login must be reachable without a token. Its authenticated calls
// use [`authenticate`] instead, which performs exactly the same checks.
//
// The checks of one request share a single pooled connection, released before
// the handler runs, and the role they read is kept on the request as
// [`VerifiedRole`] so that [`crate::auth::rbac::role_of`] does not read it again.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use sqlx::{PgPool, Postgres, pool::PoolConnection};
use tonic::body::Body;
use tonic::{Status, service::LayerExt};
use tower::{Layer, Service};

use crate::auth::jwt::{self, Claims};

/// A role asserted directly on a request, bypassing the lookup in
/// [`crate::auth::rbac::role_of`].
///
/// Nothing in the server inserts this: [`AuthLayer`] and [`authenticate`] insert
/// `VerifiedRole` instead, so in a running server the role always comes from
/// the user's row. It exists for the integration tests, which need a request
/// that holds a role without a `users` row behind it.
#[derive(Clone, Debug)]
pub struct AuthenticatedUser {
    pub id: uuid::Uuid,
    pub role: String,
}

/// The role read from the user's row while this request was authenticated, in
/// the same lookup that checked the token's epoch. Private to the crate, so only
/// [`AuthLayer`] and [`authenticate`] can put it on a request.
#[derive(Clone, Debug)]
pub(crate) struct VerifiedRole {
    pub(crate) user_id: uuid::Uuid,
    pub(crate) role: String,
}

struct VerifiedUser {
    session_id: crate::connection_management::SessionId,
    claims: Claims,
    role: String,
}

/// Verifies the bearer token of every request reaching the wrapped service and
/// puts the resulting [`Claims`] in the request extensions.
#[derive(Clone, Debug)]
pub struct AuthLayer {
    pool: PgPool,
}

impl AuthLayer {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Wraps a generated gRPC service, keeping its `NamedService` name so the
    /// router still knows where to route it.
    pub fn wrap<S>(&self, service: S) -> tonic::service::Layered<Authenticated<S>, S> {
        self.named_layer(service)
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = Authenticated<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Authenticated {
            inner,
            pool: self.pool.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Authenticated<S> {
    inner: S,
    pool: PgPool,
}

impl<S> Service<http::Request<Body>> for Authenticated<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        // `poll_ready` above reported on `self.inner`, so the call has to run on
        // that same value; the fresh clone takes its place for the next request.
        let next = self.inner.clone();
        let mut ready = std::mem::replace(&mut self.inner, next);
        let pool = self.pool.clone();

        let parsed = parse_session_token(request.headers());

        Box::pin(async move {
            let checked = async {
                let session = parsed?;
                let (verified, mut connection) = verify_session(&pool, session).await?;
                require_enrollment(
                    &mut connection,
                    crate::ssh_auth::flows::Binding {
                        user: verified.claims.sub,
                        session: verified.session_id.0,
                        epoch: verified.claims.epoch,
                    },
                )
                .await?;
                Ok::<_, Status>(verified)
            };
            let verified = match checked.await {
                Ok(verified) => verified,
                // A refusal is returned as a gRPC status rather than an HTTP
                // error so the client sees `Unauthenticated`, not a transport
                // failure it might retry.
                Err(status) => return Ok(status.into_http()),
            };
            let user_id = verified.claims.sub;
            let grpc_method = request.uri().path().to_string();
            request.extensions_mut().insert(VerifiedRole {
                user_id,
                role: verified.role,
            });
            request.extensions_mut().insert(verified.session_id);
            request.extensions_mut().insert(verified.claims);
            crate::diagnostics::in_request(user_id, grpc_method, ready.call(request)).await
        })
    }
}

/// Authenticates a request in place, for the calls that cannot sit behind
/// [`AuthLayer`]. See the module header.
pub async fn authenticate<T>(pool: &PgPool, request: &mut tonic::Request<T>) -> Result<(), Status> {
    let mut connection = authenticate_on(pool, request).await?;
    require_enrollment(&mut connection, crate::ssh_auth::service::binding(request)?).await
}

pub async fn authenticate_for_setup<T>(
    pool: &PgPool,
    request: &mut tonic::Request<T>,
) -> Result<(), Status> {
    authenticate_on(pool, request).await.map(drop)
}

/// Authenticates a request in place and hands back the connection the checks
/// ran on, so [`authenticate`] can go on to [`require_enrollment`] with it.
async fn authenticate_on<T>(
    pool: &PgPool,
    request: &mut tonic::Request<T>,
) -> Result<PoolConnection<Postgres>, Status> {
    let session = parse_session_token(headers(request))?;
    let (verified, connection) = verify_session(pool, session).await?;
    request.extensions_mut().insert(VerifiedRole {
        user_id: verified.claims.sub,
        role: verified.role,
    });
    request.extensions_mut().insert(verified.session_id);
    request.extensions_mut().insert(verified.claims);
    Ok(connection)
}

async fn require_enrollment(
    connection: &mut sqlx::PgConnection,
    actor: crate::ssh_auth::flows::Binding,
) -> Result<(), Status> {
    crate::auth::security_policy::require_on(
        connection,
        actor,
        crate::auth::security_policy::Access::Everyday,
        false,
    )
    .await
}

fn headers<T>(request: &tonic::Request<T>) -> &http::HeaderMap {
    // MetadataMap is a HeaderMap underneath; the borrow avoids rebuilding it.
    request.metadata().as_ref()
}

fn parse_session_token(headers: &http::HeaderMap) -> Result<jwt::SessionClaims, Status> {
    let token = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-455685cec4e2"))?;

    jwt::validate_session_token(token).map_err(|error| Status::unauthenticated(error.to_string()))
}

/// Checks that the parsed token's session is still current, returning
/// the pooled connection the check ran on for the caller's remaining checks.
async fn verify_session(
    pool: &PgPool,
    session: jwt::SessionClaims,
) -> Result<(VerifiedUser, PoolConnection<Postgres>), Status> {
    // Acquired only after the token parses, so a request without a valid token
    // is refused without touching the pool.
    let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
    let role =
        crate::connection_management::sessions::ensure_live_on(&mut connection, &session).await?;
    let verified = VerifiedUser {
        session_id: crate::connection_management::SessionId(session.sid),
        claims: session.claims,
        role,
    };
    Ok((verified, connection))
}
