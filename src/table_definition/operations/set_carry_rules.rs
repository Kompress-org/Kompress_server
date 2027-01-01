use common::carry::CarryTransfer;
use common::proto::kompress::carry_rules::{
    CarryTransfer as ProtoCarryTransfer, ResetMyCarryRulesRequest, SetCarryRulesRequest,
    SetCarryRulesResponse, SetMyCarryRulesRequest,
};
use common::proto::kompress::common::Empty;
use common::proto::kompress::table_definition::CatalogFeature;
use sqlx::PgConnection;
use tonic::{Code, Request, Status};

use super::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::auth::rbac;
use crate::catalog::shared::{features::CatalogFeatures, table_resolution::resolve_visible_table};
use crate::db::DatabaseContext;
use crate::table_definition::{carry_rules, managed_table::ManagedTableKind};

pub async fn set_carry_rules(
    db_pool: &DatabaseContext,
    request: Request<SetCarryRulesRequest>,
) -> Result<SetCarryRulesResponse, Status> {
    let role = rbac::role_of(db_pool, &request).await?;
    let request = request.into_inner();
    if role != rbac::SUPERADMIN {
        return Err(crate::i18n::status_args(
            Code::PermissionDenied,
            "server-template-f6aa7194180d",
            &[
                ("v0", role),
                ("v1", "SetCarryRules".to_owned()),
                ("v2", format!("{}.{}", request.profile_name, request.table_name)),
            ],
        ));
    }
    let (profile_name, table_name) = validate_table_names(
        &request.profile_name,
        &request.table_name,
        TableIdentifierKind::UserTable,
    )?;
    validate_expected_table_revision(request.expected_table_revision)?;

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let resolved = resolve_visible_table(&mut *tx, &profile_name, &table_name).await?;
    let table_id = resolved.table_definition_id;
    let table = sqlx::query!(
        r#"SELECT row_revision, table_kind AS "table_kind: ManagedTableKind"
           FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE"#,
        table_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;

    let table_revision = table.row_revision;
    require_writable_at_version(
        &mut tx, table_id, table.table_kind, table_revision, request.expected_table_revision,
    )
    .await?;
    let transfers = parse_transfers(request.transfers)?;
    if !carry_rules::replace(&mut tx, table_id, &resolved.schema_name, &transfers).await? {
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(SetCarryRulesResponse { table_revision });
    }

    let table_revision = sqlx::query_scalar!(
        "UPDATE table_definitions SET columns = columns WHERE id = $1 RETURNING row_revision",
        table_id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)?;

    Ok(SetCarryRulesResponse { table_revision })
}

pub async fn set_my_carry_rules(
    db_pool: &DatabaseContext,
    request: Request<SetMyCarryRulesRequest>,
) -> Result<Empty, Status> {
    let user_id = rbac::claims(&request)?.sub;
    let role = rbac::role_of(db_pool, &request).await?;
    let request = request.into_inner();
    let (profile_name, table_name) = validate_table_names(
        &request.profile_name,
        &request.table_name,
        TableIdentifierKind::Reference { label: "Table name" },
    )?;
    validate_expected_table_revision(request.expected_table_revision)?;

    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let resolved = resolve_visible_table(&mut *tx, &profile_name, &table_name).await?;
    let table_id = resolved.table_definition_id;
    let table = sqlx::query!(
        r#"SELECT row_revision, table_kind AS "table_kind: ManagedTableKind"
           FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR SHARE"#,
        table_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
    rbac::authorize_catalogue_read_on(&mut tx, &role, table_id).await?;
    let table_revision = table.row_revision;
    require_writable_at_version(
        &mut tx, table_id, table.table_kind, table_revision, request.expected_table_revision,
    )
    .await?;
    let transfers = parse_transfers(request.transfers)?;
    carry_rules::replace_mine(&mut tx, user_id, table_id, &resolved.schema_name, &transfers).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(Empty {})
}

pub async fn reset_my_carry_rules(
    db_pool: &DatabaseContext,
    request: Request<ResetMyCarryRulesRequest>,
) -> Result<Empty, Status> {
    let user_id = rbac::claims(&request)?.sub;
    let role = rbac::role_of(db_pool, &request).await?;
    let request = request.into_inner();
    let (profile_name, table_name) = validate_table_names(
        &request.profile_name,
        &request.table_name,
        TableIdentifierKind::Reference { label: "Table name" },
    )?;

    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let resolved = resolve_visible_table(&mut *tx, &profile_name, &table_name).await?;
    let table_id = resolved.table_definition_id;
    rbac::authorize_catalogue_read_on(&mut tx, &role, table_id).await?;
    carry_rules::reset_mine(&mut *tx, user_id, table_id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(Empty {})
}

fn validate_table_names(
    profile_name: &str,
    table_name: &str,
    kind: TableIdentifierKind,
) -> Result<(String, String), Status> {
    let profile_name = validate_profile_scope(profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name = validate_table_identifier(table_name, kind)?;
    Ok((profile_name, table_name))
}

fn validate_expected_table_revision(expected_table_revision: i64) -> Result<(), Status> {
    if expected_table_revision < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }
    Ok(())
}

async fn require_writable_at_version(
    connection: &mut PgConnection,
    table_id: i64,
    table_kind: ManagedTableKind,
    table_revision: i64,
    expected_table_revision: i64,
) -> Result<(), Status> {
    let source = crate::catalog::shared::table_source::load(connection, table_id).await?;
    CatalogFeatures::new(table_kind, &source.relation, source.storage.as_ref())
        .require(CatalogFeature::WriteRows)?;
    if table_revision != expected_table_revision {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", expected_table_revision.to_string()),
                ("v1", table_revision.to_string()),
            ],
        ));
    }
    Ok(())
}

fn parse_transfers(transfers: Vec<ProtoCarryTransfer>) -> Result<Vec<CarryTransfer>, Status> {
    transfers
        .into_iter()
        .map(CarryTransfer::try_from)
        .collect::<Result<Vec<_>, _>>()
        .map_err(carry_rules::invalid_rules)
}
