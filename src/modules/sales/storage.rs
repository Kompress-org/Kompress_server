use super::model;
use common::proto::komp_ac::sales as api;
use prost::Message;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

pub(super) fn sql(profile: &str, query: &str) -> sqlx::AssertSqlSafe<String> {
    let schema = profile.replace('"', "\"\"");
    sqlx::AssertSqlSafe(query.replace("{sales}", &format!("\"{schema}\".")))
}
pub(super) async fn scope(connection: &mut PgConnection, profile: &str) -> Result<i64, Status> {
    let id =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *connection, profile)
            .await?;
    crate::capabilities::runtime::selection::require_enabled_on(connection, profile, super::ID)
        .await?;
    // Coordinate activation/deactivation and deletion without installing record hooks.
    sqlx::query("SELECT id FROM schemas WHERE id = $1 FOR SHARE")
        .bind(id)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(id)
}
pub(super) async fn lock(connection: &mut PgConnection, schema: i64) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('sales', $1))")
        .bind(schema)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}
pub(super) fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, Status> {
    T::decode(bytes).map_err(crate::error::internal)
}
pub(super) async fn settings(
    connection: &mut PgConnection,
    profile: &str,
) -> Result<api::Settings, Status> {
    let bytes: Option<Vec<u8>> = sqlx::query_scalar(sql(
        profile,
        "SELECT settings FROM {sales}sales_settings WHERE id = 1",
    ))
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?;
    bytes.map(|v| decode(&v)).unwrap_or_else(|| {
        Ok(api::Settings {
            revision: "0".into(),
            currency: "EUR".into(),
            ..Default::default()
        })
    })
}
pub(super) async fn get(
    connection: &mut PgConnection,
    profile: &str,
    sale_id: &str,
) -> Result<api::Sale, Status> {
    let (kind, id) = model::identity(sale_id)?;
    let bytes: Vec<u8> = sqlx::query_scalar(sql(
        profile,
        &format!(
            "SELECT document FROM {{sales}}{} WHERE id = $1",
            model::table(kind)?
        ),
    ))
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| Status::not_found("Sale not found"))?;
    decode(&bytes)
}
pub(super) async fn persist(
    connection: &mut PgConnection,
    profile: &str,
    sale: &mut api::Sale,
) -> Result<(), Status> {
    let kind = api::SaleKind::try_from(sale.kind)
        .map_err(|_| Status::invalid_argument("Unknown sale kind"))?;
    let table = model::table(kind)?;
    if sale.id.is_empty() {
        let id: i64 = sqlx::query_scalar(sql(profile, &format!("INSERT INTO {{sales}}{table} (number, customer, document) VALUES ('', '', $1) RETURNING id")))
            .bind(Vec::<u8>::new()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        let prefix = if kind == api::SaleKind::Quote {
            "q"
        } else {
            "o"
        };
        sale.id = format!("{prefix}:{id}");
        sale.number = format!(
            "{}-{id:06}",
            if kind == api::SaleKind::Quote {
                "Q"
            } else {
                "SO"
            }
        );
        sale.revision = "1".into();
    } else {
        sale.revision = model::id(&sale.revision)?
            .checked_add(1)
            .ok_or_else(|| Status::out_of_range("Revision exhausted"))?
            .to_string();
    }
    sale.progress.clear();
    sale.related.clear();
    sale.expired = false;
    sqlx::query(sql(profile, &format!("UPDATE {{sales}}{table} SET revision = $1, number = $2, customer = $3, document = $4 WHERE id = $5")))
        .bind(model::id(&sale.revision)?).bind(&sale.number).bind(sale.customer.as_ref().map(|v| v.name.as_str()).unwrap_or_default())
        .bind(sale.encode_to_vec()).bind(model::identity(&sale.id)?.1).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query(sql(
        profile,
        "INSERT INTO {sales}sales_revisions (sale_id, revision, document) VALUES ($1, $2, $3)",
    ))
    .bind(&sale.id)
    .bind(model::id(&sale.revision)?)
    .bind(sale.encode_to_vec())
    .execute(connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}
pub(super) fn audit(sale: &mut api::Sale, actor: Uuid, text: String) {
    sale.activity.push(api::Activity {
        at: jiff::Timestamp::now().to_string(),
        actor: actor.to_string(),
        description: text,
    });
}
pub(super) async fn replay(
    connection: &mut PgConnection,
    profile: &str,
    operation: &str,
    actor: Uuid,
    request: &[u8],
) -> Result<Option<api::Sale>, Status> {
    let key = Uuid::parse_str(operation)
        .map_err(|_| Status::invalid_argument("A UUID operation identity is required"))?;
    let row = sqlx::query(sql(
        profile,
        "SELECT actor, request, result FROM {sales}sales_actions WHERE operation_id = $1",
    ))
    .bind(key)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?;
    if let Some(row) = row {
        if row
            .try_get::<Uuid, _>("actor")
            .map_err(crate::error::internal)?
            != actor
            || row
                .try_get::<Vec<u8>, _>("request")
                .map_err(crate::error::internal)?
                != request
        {
            return Err(Status::already_exists(
                "Operation identity was already used for another request",
            ));
        }
        return decode(
            &row.try_get::<Vec<u8>, _>("result")
                .map_err(crate::error::internal)?,
        )
        .map(Some);
    }
    Ok(None)
}
pub(super) async fn remember(
    connection: &mut PgConnection,
    profile: &str,
    operation: &str,
    actor: Uuid,
    request: &[u8],
    sale: &api::Sale,
) -> Result<(), Status> {
    sqlx::query(sql(profile, "INSERT INTO {sales}sales_actions (operation_id, actor, request, result) VALUES ($1, $2, $3, $4)"))
        .bind(Uuid::parse_str(operation).map_err(|_| Status::invalid_argument("Invalid operation identity"))?).bind(actor).bind(request).bind(sale.encode_to_vec())
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn version(
    connection: &mut PgConnection,
    profile: &str,
    sale_id: &str,
    revision: &str,
) -> Result<api::Sale, Status> {
    if revision.is_empty() {
        return get(connection, profile, sale_id).await;
    }
    model::identity(sale_id)?;
    let bytes: Vec<u8> = sqlx::query_scalar(sql(
        profile,
        "SELECT document FROM {sales}sales_revisions WHERE sale_id = $1 AND revision = $2",
    ))
    .bind(sale_id)
    .bind(model::id(revision)?)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| Status::not_found("Sale revision not found"))?;
    decode(&bytes)
}
