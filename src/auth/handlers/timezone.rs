use crate::auth::jwt::Claims;
use crate::shared::temporal::validate_timezone;
use common::proto::komp_ac::auth::{SetTimezoneRequest, UserPreferences};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

pub async fn set_timezone(
    pool: &PgPool,
    request: Request<SetTimezoneRequest>,
) -> Result<Response<UserPreferences>, Status> {
    let user_id = request
        .extensions()
        .get::<Claims>()
        .ok_or(Status::unauthenticated("Missing authentication claims"))?
        .sub;
    let timezone = request.into_inner().timezone;
    validate_timezone(&timezone)?;

    let timezone = sqlx::query_scalar::<_, String>(
        "UPDATE users SET timezone = $1 WHERE id = $2 RETURNING timezone",
    )
    .bind(&timezone)
    .bind(user_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::shared::error::internal(format!("Failed to save timezone: {}", error)))?
    .ok_or_else(|| Status::not_found("User not found"))?;

    Ok(Response::new(UserPreferences { timezone }))
}
