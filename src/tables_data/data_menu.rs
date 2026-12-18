//! A private presentation preference. Field labels are opaque client choices,
//! never selectors for fetching records. Linked data still uses normal read grants.
use common::alias::canonical_alias;
use common::proto::kompress::tables_data::{
    DataMenuLayout, DataMenuState, GetDataMenuRequest, PutDataMenuRequest,
};
use prost::Message;
use sqlx::PgPool;
use std::collections::HashSet;
use tonic::{Code, Request, Status};
use uuid::Uuid;

use crate::auth::rbac;
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::error::internal;

pub(super) const CHANNEL: &str = "kompress_data_menu_change";

async fn scope<T>(
    pool: &PgPool,
    request: &Request<T>,
    profile: &str,
    table: &str,
) -> Result<(Uuid, i64, i64), Status> {
    let actor = rbac::claims(request)?.sub;
    let role = rbac::role_of(pool, request).await?;
    let visible = rbac::guard::authorize_table_read_for_role(pool, &role, profile, table).await?;
    // Global tables can have a different layout in each active profile.
    let profile_id = require_data_scope(pool, profile).await?;
    Ok((actor, profile_id, visible.table_definition_id))
}

fn valid_layout(layout: &DataMenuLayout) -> bool {
    if layout.encoded_len() > 256 * 1024 {
        return false;
    }
    for fields in [&layout.order, &layout.hidden] {
        let mut seen = HashSet::new();
        for field in fields {
            let column = canonical_alias(&field.column);
            let link = canonical_alias(&field.link_column);
            if column.is_empty()
                || (!field.link_column.is_empty() && link.is_empty())
                || !seen.insert((link, column))
            {
                return false;
            }
        }
    }
    true
}

pub(super) async fn get(
    pool: &PgPool,
    request: Request<GetDataMenuRequest>,
) -> Result<DataMenuState, Status> {
    let args = request.get_ref();
    let (actor, profile, table) = scope(pool, &request, &args.profile_name, &args.table_name).await?;
    let row: Option<(i64, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT revision, layout FROM user_data_menus
         WHERE user_id = $1 AND profile_id = $2 AND table_definition_id = $3",
    )
    .bind(actor)
    .bind(profile)
    .bind(table)
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    let (revision, bytes) = row.unwrap_or_default();
    let layout = bytes
        .map(|value| DataMenuLayout::decode(value.as_slice()))
        .transpose()
        .map_err(internal)?;
    Ok(DataMenuState { revision, layout })
}

pub(super) async fn put(
    pool: &PgPool,
    request: Request<PutDataMenuRequest>,
) -> Result<DataMenuState, Status> {
    let args = request.get_ref();
    let (actor, profile, table) = scope(pool, &request, &args.profile_name, &args.table_name).await?;
    let args = request.into_inner();
    if args.expected_revision < 0 || args.layout.as_ref().is_some_and(|layout| !valid_layout(layout)) {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-data-menu-invalid"));
    }

    let mut tx = pool.begin().await.map_err(internal)?;
    let bytes = args.layout.as_ref().map(Message::encode_to_vec);
    // Compare and write in the same statement. A reset is a versioned NULL,
    // so a disconnected device cannot resurrect an older layout as a new one.
    let revision: Option<i64> = if args.expected_revision == 0 {
        sqlx::query_scalar(
            "INSERT INTO user_data_menus (user_id, profile_id, table_definition_id, revision, layout)
             VALUES ($1, $2, $3, 1, $4) ON CONFLICT DO NOTHING RETURNING revision",
        )
        .bind(actor)
        .bind(profile)
        .bind(table)
        .bind(bytes)
        .fetch_optional(&mut *tx)
        .await
    } else {
        sqlx::query_scalar(
            "UPDATE user_data_menus SET layout = $4, revision = revision + 1
             WHERE user_id = $1 AND profile_id = $2 AND table_definition_id = $3 AND revision = $5
             RETURNING revision",
        )
        .bind(actor)
        .bind(profile)
        .bind(table)
        .bind(bytes)
        .bind(args.expected_revision)
        .fetch_optional(&mut *tx)
        .await
    }
    .map_err(internal)?;
    let revision = revision.ok_or_else(|| {
        crate::i18n::status(Code::Aborted, "server-data-menu-conflict")
    })?;
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(CHANNEL)
        .bind(format!("{actor}:{profile}:{table}"))
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(DataMenuState { revision, layout: args.layout })
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::kompress::tables_data::DataMenuField;

    fn field(link: &str, column: &str) -> DataMenuField {
        DataMenuField { link_column: link.into(), column: column.into() }
    }

    #[test]
    fn distinguishes_link_paths_and_rejects_duplicate_aliases() {
        let mut layout = DataMenuLayout {
            order: vec![field("", "Datum"), field("C.Karty", "Datum")],
            hidden: vec![field("C.Karty", "Pocet_MJ")],
        };
        assert!(valid_layout(&layout));
        assert_eq!(DataMenuLayout::decode(layout.encode_to_vec().as_slice()).unwrap(), layout);
        layout.order.push(field("c.karty", "DATUM"));
        assert!(!valid_layout(&layout));
        layout.order.pop();
        layout.hidden.push(field(" ", "Cena"));
        assert!(!valid_layout(&layout));
    }
}
