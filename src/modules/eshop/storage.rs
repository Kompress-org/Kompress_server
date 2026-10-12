use super::{
    model::{self, Manifest},
    transport::Shop,
};
use common::proto::komp_ac::eshop as api;
use sqlx::{PgPool, Row};
use tonic::Status;

pub(super) async fn scope(pool: &PgPool, profile: &str) -> Result<i64, Status> {
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, profile).await?;
    if !crate::capabilities::runtime::for_profile_on(&mut tx, profile)
        .await?
        .contains(super::ID)
    {
        return Err(Status::failed_precondition(
            "Enable the eshop module for this profile",
        ));
    }
    Ok(schema)
}

pub(super) struct Connection {
    pub schema: i64,
    pub shop: Shop,
    pub manifest: Manifest,
}

pub(super) async fn connection(pool: &PgPool, profile: &str) -> Result<Connection, Status> {
    let schema = scope(pool, profile).await?;
    let row =
        sqlx::query("SELECT endpoint, token, manifest FROM eshop_connections WHERE schema_id = $1")
            .bind(schema)
            .fetch_optional(pool)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| Status::failed_precondition("Connect an eshop first"))?;
    let manifest: Manifest =
        serde_json::from_value(row.try_get("manifest").map_err(crate::error::internal)?)
            .map_err(crate::error::internal)?;
    let shop = Shop::new(
        row.try_get::<&str, _>("endpoint")
            .map_err(crate::error::internal)?,
        row.try_get("token").map_err(crate::error::internal)?,
    )?
    .for_instance(&manifest.instance_id);
    Ok(Connection {
        schema,
        shop,
        manifest,
    })
}

pub(super) async fn bindings(pool: &PgPool, schema: i64) -> Result<Vec<api::Binding>, Status> {
    sqlx::query("SELECT resource, table_id, fields, row_revision FROM eshop_bindings WHERE schema_id = $1 ORDER BY id")
        .bind(schema).fetch_all(pool).await.map_err(crate::error::internal)?.into_iter().map(|row| {
            Ok(api::Binding { resource: row.try_get("resource").map_err(crate::error::internal)?,
                table_id: row.try_get::<i64, _>("table_id").map_err(crate::error::internal)?.to_string(),
                fields: serde_json::from_value(row.try_get("fields").map_err(crate::error::internal)?).map_err(crate::error::internal)?,
                revision: row.try_get::<i64, _>("row_revision").map_err(crate::error::internal)?.to_string() })
        }).collect()
}

pub(super) async fn binding(
    pool: &PgPool,
    schema: i64,
    resource: &str,
) -> Result<api::Binding, Status> {
    bindings(pool, schema)
        .await?
        .into_iter()
        .find(|b| b.resource == resource)
        .ok_or_else(|| Status::failed_precondition(format!("Bind an ERP table for {resource}")))
}

pub(super) async fn save_binding(
    pool: &PgPool,
    schema: i64,
    binding: &api::Binding,
) -> Result<(), Status> {
    let revision = model::number(&binding.revision)?;
    let fields = serde_json::to_value(&binding.fields).map_err(crate::error::internal)?;
    let result = if revision == 0 {
        sqlx::query("INSERT INTO eshop_bindings (schema_id, resource, table_id, fields) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING")
            .bind(schema).bind(&binding.resource).bind(model::number(&binding.table_id)?).bind(fields)
            .execute(pool).await.map_err(crate::error::internal)?
    } else {
        sqlx::query("UPDATE eshop_bindings SET table_id = $3, fields = $4, row_revision = row_revision + 1 WHERE schema_id = $1 AND resource = $2 AND row_revision = $5")
            .bind(schema).bind(&binding.resource).bind(model::number(&binding.table_id)?).bind(fields).bind(revision)
            .execute(pool).await.map_err(crate::error::internal)?
    };
    if result.rows_affected() != 1 {
        return Err(Status::aborted("Eshop binding changed; reload it"));
    }
    Ok(())
}
