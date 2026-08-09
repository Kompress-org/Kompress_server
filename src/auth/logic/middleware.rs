// src/auth/middleware.rs
use crate::auth::logic::{jwt, rbac};
use tonic::{Status, service::Interceptor};

#[derive(Clone, Copy, Debug, Default)]
pub struct AuthInterceptor;

/// Authenticates a request in place. AuthService cannot sit behind
/// [`AuthInterceptor`] because Register, Login and SetInitialPassword must
/// stay reachable without a token, so its administrative calls authenticate
/// themselves through this instead.
pub fn authenticate<T>(request: &mut tonic::Request<T>) -> Result<(), Status> {
    let token = request
        .metadata()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(|| Status::unauthenticated("Missing authorization header"))?;

    let claims = jwt::validate_token(token).map_err(|e| Status::unauthenticated(e.to_string()))?;

    if claims.pv != rbac::policy_version() {
        return Err(Status::unauthenticated(
            "Permissions changed since this token was issued; sign in again",
        ));
    }

    request.extensions_mut().insert(claims);
    Ok(())
}

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut request: tonic::Request<()>) -> Result<tonic::Request<()>, Status> {
        let metadata = request.metadata();
        let token = metadata
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .ok_or(Status::unauthenticated("Missing authorization header"))?;

        let claims =
            jwt::validate_token(token).map_err(|e| Status::unauthenticated(e.to_string()))?;

        // A token carries the policy version it was minted under. Editing a
        // role or a grant bumps the server's version, so permission changes
        // take effect on the next request instead of the next token expiry.
        if claims.pv != rbac::policy_version() {
            return Err(Status::unauthenticated(
                "Permissions changed since this token was issued; sign in again",
            ));
        }

        // Store claims in request extensions
        request.extensions_mut().insert(claims);
        Ok(request)
    }
}
