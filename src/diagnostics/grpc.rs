use common::proto::kompress::auth::{
    GetInternalErrorRequest, InternalError, InternalErrorSort, ListInternalErrorsRequest,
    ListInternalErrorsResponse,
};
use jiff::Timestamp;
use sqlx::{FromRow, PgPool, Postgres, QueryBuilder};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::auth::rbac;

#[derive(Debug)]
struct Filters {
    reference_id: Option<Uuid>,
    user_id: Option<Uuid>,
    username: String,
    grpc_method: String,
    occurred_from: Option<jiff_sqlx::Timestamp>,
    occurred_to: Option<jiff_sqlx::Timestamp>,
}

#[derive(Debug, FromRow)]
struct InternalErrorRow {
    reference_id: Uuid,
    user_id: Option<Uuid>,
    username: Option<String>,
    grpc_method: Option<String>,
    detail: String,
    occurred_at: jiff_sqlx::Timestamp,
}

pub async fn list_internal_errors(
    pool: &PgPool,
    request: Request<ListInternalErrorsRequest>,
) -> Result<Response<ListInternalErrorsResponse>, Status> {
    authorize(pool, &request).await?;
    let payload = request.into_inner();
    let filters = parse_filters(&payload)?;
    let limit = if payload.limit == 0 {
        100_i64
    } else {
        i64::from(payload.limit.min(500))
    };
    let offset = i64::try_from(payload.offset)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-6b3a1a36fea6"))?;
    let sort = InternalErrorSort::try_from(payload.sort)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-671458109f82"))?;

    let mut count = QueryBuilder::<Postgres>::new(
        "SELECT COUNT(*) FROM internal_errors error_entry WHERE TRUE",
    );
    push_filters(&mut count, &filters);
    let total_count = count
        .build_query_scalar::<i64>()
        .fetch_one(pool)
        .await
        .map_err(database_error)?;

    let mut query = QueryBuilder::<Postgres>::new(
        r#"SELECT error_entry.reference_id, error_entry.user_id, error_entry.username,
                  error_entry.grpc_method, error_entry.detail, error_entry.occurred_at
           FROM internal_errors error_entry
           WHERE TRUE"#,
    );
    push_filters(&mut query, &filters);
    query.push(" ORDER BY ");
    query.push(match sort {
        InternalErrorSort::Unspecified | InternalErrorSort::OccurredAt => "error_entry.occurred_at",
        InternalErrorSort::ReferenceId => "error_entry.reference_id",
        InternalErrorSort::Username => "error_entry.username",
        InternalErrorSort::GrpcMethod => "error_entry.grpc_method",
    });
    query.push(
        if sort == InternalErrorSort::Unspecified || payload.descending {
            " DESC"
        } else {
            " ASC"
        },
    );
    query.push(", error_entry.reference_id ASC LIMIT ");
    query.push_bind(limit);
    query.push(" OFFSET ");
    query.push_bind(offset);
    let rows = query
        .build_query_as::<InternalErrorRow>()
        .fetch_all(pool)
        .await
        .map_err(database_error)?;

    Ok(Response::new(ListInternalErrorsResponse {
        errors: rows.into_iter().map(InternalError::from).collect(),
        total_count: u64::try_from(total_count)
            .map_err(|_| crate::error::internal("Internal error count was negative"))?,
    }))
}

pub async fn get_internal_error(
    pool: &PgPool,
    request: Request<GetInternalErrorRequest>,
) -> Result<Response<InternalError>, Status> {
    let role = rbac::role_of(pool, &request).await?;
    let reference_id = parse_uuid(&request.get_ref().reference_id, "reference_id")?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-3addd497ef07"))?;
    if !rbac::may_lookup_internal_error(&role, reference_id)? {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-3d696ea95852",
        ));
    }
    let row = sqlx::query_as!(
        InternalErrorRow,
        r#"SELECT error_entry.reference_id, error_entry.user_id, error_entry.username,
                  error_entry.grpc_method, error_entry.detail,
                  error_entry.occurred_at AS "occurred_at: jiff_sqlx::Timestamp"
           FROM internal_errors error_entry
           WHERE error_entry.reference_id = $1"#,
        reference_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-d16816c7c733"))?;
    Ok(Response::new(row.into()))
}

async fn authorize<T>(pool: &PgPool, request: &Request<T>) -> Result<(), Status> {
    let role = rbac::role_of(pool, request).await?;
    if rbac::is_structural(&role) {
        Ok(())
    } else {
        Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-159db7fdb082",
        ))
    }
}

fn parse_filters(payload: &ListInternalErrorsRequest) -> Result<Filters, Status> {
    let occurred_from = parse_timestamp(&payload.occurred_from, "server-fdefae897a84")?;
    let occurred_to = parse_timestamp(&payload.occurred_to, "server-f8053ae5fa9a")?;
    if let (Some(from), Some(to)) = (occurred_from, occurred_to)
        && from > to
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c9dc87f93f6e",
        ));
    }
    Ok(Filters {
        reference_id: parse_uuid(&payload.reference_id, "reference_id")?,
        user_id: parse_uuid(&payload.user_id, "user_id")?,
        username: payload.username.trim().to_string(),
        grpc_method: payload.grpc_method.trim().to_string(),
        occurred_from: occurred_from.map(jiff_sqlx::Timestamp::from),
        occurred_to: occurred_to.map(jiff_sqlx::Timestamp::from),
    })
}

fn parse_timestamp(
    value: &Option<String>,
    invalid: &'static str,
) -> Result<Option<Timestamp>, Status> {
    value
        .as_deref()
        .map(|value| {
            value
                .parse::<Timestamp>()
                .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, invalid))
        })
        .transpose()
}

fn parse_uuid(value: &str, field: &str) -> Result<Option<Uuid>, Status> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    Uuid::parse_str(value).map(Some).map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c747c8de4fdb",
            &[("v0", format!("{}", field))],
        )
    })
}

fn push_filters(query: &mut QueryBuilder<Postgres>, filters: &Filters) {
    if let Some(reference_id) = filters.reference_id {
        query
            .push(" AND error_entry.reference_id = ")
            .push_bind(reference_id);
    }
    if let Some(user_id) = filters.user_id {
        query.push(" AND error_entry.user_id = ").push_bind(user_id);
    }
    if !filters.username.is_empty() {
        query
            .push(" AND error_entry.username ILIKE ")
            .push_bind(format!("%{}%", filters.username));
    }
    if !filters.grpc_method.is_empty() {
        query
            .push(" AND error_entry.grpc_method ILIKE ")
            .push_bind(format!("%{}%", filters.grpc_method));
    }
    if let Some(from) = filters.occurred_from {
        query
            .push(" AND error_entry.occurred_at >= ")
            .push_bind(from);
    }
    if let Some(to) = filters.occurred_to {
        query.push(" AND error_entry.occurred_at <= ").push_bind(to);
    }
}

fn database_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to read internal error diagnostics: {error}"
    ))
}

impl From<InternalErrorRow> for InternalError {
    fn from(row: InternalErrorRow) -> Self {
        Self {
            reference_id: row.reference_id.to_string(),
            user_id: row.user_id.map_or_else(String::new, |id| id.to_string()),
            username: row.username.unwrap_or_default(),
            grpc_method: row.grpc_method.unwrap_or_default(),
            detail: row.detail,
            occurred_at: row.occurred_at.to_jiff().to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_filter_boundaries_are_validated_before_querying() {
        for value in ["", "1700000000", "2026-10-15", "2026-10-15T12:00:00"] {
            for payload in [
                ListInternalErrorsRequest {
                    occurred_from: Some(value.to_string()),
                    ..Default::default()
                },
                ListInternalErrorsRequest {
                    occurred_to: Some(value.to_string()),
                    ..Default::default()
                },
            ] {
                assert_eq!(
                    parse_filters(&payload).unwrap_err().code(),
                    tonic::Code::InvalidArgument
                );
            }
        }
        let filters = parse_filters(&ListInternalErrorsRequest {
            occurred_from: Some("1969-12-31T23:59:59Z".to_string()),
            occurred_to: Some("1970-01-01T01:00:01+01:00".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(filters.occurred_from.unwrap().to_jiff().as_second(), -1);
        assert_eq!(filters.occurred_to.unwrap().to_jiff().as_second(), 1);
        let reversed = parse_filters(&ListInternalErrorsRequest {
            occurred_from: Some("1970-01-01T00:00:01Z".to_string()),
            occurred_to: Some("1970-01-01T00:00:00Z".to_string()),
            ..Default::default()
        });
        assert_eq!(reversed.unwrap_err().code(), tonic::Code::InvalidArgument);
        let empty = parse_filters(&ListInternalErrorsRequest::default()).unwrap();
        assert!(empty.occurred_from.is_none() && empty.occurred_to.is_none());
    }

    #[test]
    fn diagnostic_output_preserves_subseconds_before_the_epoch() {
        let timestamp: Timestamp = "1969-12-31T23:59:59.123456Z".parse().unwrap();
        let error = InternalError::from(InternalErrorRow {
            reference_id: Uuid::nil(),
            user_id: None,
            username: None,
            grpc_method: None,
            detail: String::new(),
            occurred_at: timestamp.into(),
        });
        assert_eq!(error.occurred_at, "1969-12-31T23:59:59.123456Z");
    }
}
