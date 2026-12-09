use super::{
    model::{Binding, Conversion, FieldBinding, Manifest},
    transport::Shop,
};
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
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-65d877663a03",
        ));
    }
    Ok(schema)
}

pub(super) struct Connection {
    pub schema: i64,
    pub shop: Shop,
    pub manifest: Manifest,
    /// The currency the shop's `*_cents` fields count in.
    pub currency: &'static rusty_money::iso::Currency,
}

/// The shop currency stored with its connection.
pub(super) fn currency(row: &sqlx::postgres::PgRow) -> Result<&'static rusty_money::iso::Currency, Status> {
    crate::column_types::money::require_iso_currency_code(
        row.try_get("currency").map_err(crate::error::internal)?,
    )
    .map_err(Status::data_loss)
}

pub(super) async fn connection(pool: &PgPool, profile: &str) -> Result<Connection, Status> {
    let schema = scope(pool, profile).await?;
    let row =
        sqlx::query("SELECT endpoint, token, manifest, currency FROM shops WHERE schema_id = $1")
            .bind(schema)
            .fetch_optional(pool)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-169b5db10c04"))?;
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
        currency: currency(&row)?,
    })
}

/// Live bindings of a profile with their live field rows, enabled or not.
pub(super) async fn bindings(
    executor: impl sqlx::PgExecutor<'_>,
    schema: i64,
) -> Result<Vec<Binding>, Status> {
    let rows = sqlx::query("SELECT b.id, b.resource, b.table_id, b.enabled, f.field, f.column_id, f.conversion
        FROM shop_links b LEFT JOIN shop_fields f ON f.binding_id = b.id AND f.deleted = FALSE
        WHERE b.schema_id = $1 AND b.deleted = FALSE ORDER BY b.id, f.id")
        .bind(schema).fetch_all(executor).await.map_err(crate::error::internal)?;
    let mut bindings: Vec<Binding> = Vec::new();
    for row in rows {
        let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        if bindings.last().is_none_or(|b| b.id != id) {
            bindings.push(Binding {
                id,
                resource: row.try_get("resource").map_err(crate::error::internal)?,
                table_id: row.try_get("table_id").map_err(crate::error::internal)?,
                enabled: row.try_get("enabled").map_err(crate::error::internal)?,
                fields: Vec::new(),
            });
        }
        let Some(field) = row
            .try_get::<Option<String>, _>("field")
            .map_err(crate::error::internal)?
        else {
            continue;
        };
        let binding = bindings.last_mut().expect("binding pushed above");
        binding.fields.push(FieldBinding {
            field,
            column_id: row.try_get("column_id").map_err(crate::error::internal)?,
            conversion: Conversion::parse(
                &row.try_get::<String, _>("conversion")
                    .map_err(crate::error::internal)?,
            )?,
        });
    }
    Ok(bindings)
}

/// The enabled binding the exchange uses for a resource.
pub(super) async fn binding(
    executor: impl sqlx::PgExecutor<'_>,
    schema: i64,
    resource: &str,
) -> Result<Binding, Status> {
    bindings(executor, schema)
        .await?
        .into_iter()
        .find(|b| b.resource == resource && b.enabled)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-e9a772f56798",
                &[("v0", format!("{}", resource))],
            )
        })
}

/// Insert an enabled binding with its field rows, as the starter tables do.
/// Direct writes skip the catalog checks; the caller supplies a valid mapping.
pub(super) async fn insert_binding(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    resource: &str,
    table_id: i64,
    fields: &[FieldBinding],
) -> Result<(), Status> {
    let id: i64 = sqlx::query_scalar("INSERT INTO shop_links (schema_id, resource, table_id, enabled) VALUES ($1, $2, $3, TRUE) RETURNING id")
        .bind(schema).bind(resource).bind(table_id)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    for field in fields {
        sqlx::query("INSERT INTO shop_fields (schema_id, binding_id, field, column_id, conversion) VALUES ($1, $2, $3, $4, $5)")
            .bind(schema).bind(id).bind(&field.field).bind(field.column_id).bind(field.conversion.as_str())
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    Ok(())
}
