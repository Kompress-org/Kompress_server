use crate::auth::jwt::Claims;
use crate::column_types::temporal::validate_timezone;
use common::proto::kompress::auth::{SetTimezoneRequest, UserPreferences};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

pub async fn set_timezone(
    pool: &PgPool,
    request: Request<SetTimezoneRequest>,
) -> Result<Response<UserPreferences>, Status> {
    let user_id = request
        .extensions()
        .get::<Claims>()
        .ok_or(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-3cef941d4635",
        ))?
        .sub;
    let timezone = request.into_inner().timezone;
    validate_timezone(&timezone)?;

    let timezone = sqlx::query_scalar!(
        "UPDATE users SET timezone = $1 WHERE id = $2 RETURNING timezone",
        &timezone,
        user_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to save timezone: {}", error)))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-4a1793e9900c"))?;

    Ok(Response::new(UserPreferences { timezone }))
}
