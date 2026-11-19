use common::carry::CarryTransfer;
use common::proto::komp_ac::carry_rules::{SetCarryRulesRequest, SetCarryRulesResponse};
use common::proto::komp_ac::table_definition::CatalogFeature;
use tonic::{Code, Status};

use super::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::catalog::shared::{features::CatalogFeatures, table_resolution::resolve_visible_table};
use crate::db::DatabaseContext;
use crate::table_definition::{carry_rules, managed_table::ManagedTableKind};

pub async fn set_carry_rules(
    db_pool: &DatabaseContext,
    request: SetCarryRulesRequest,
) -> Result<SetCarryRulesResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name =
        validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.expected_row_version < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let resolved = resolve_visible_table(&mut *tx, &profile_name, &table_name).await?;
    let table_id = resolved.table_definition_id;
    let (row_version, table_kind) = sqlx::query_as::<_, (i64, ManagedTableKind)>(
        "SELECT row_revision, table_kind FROM table_definitions WHERE id = $1 FOR UPDATE",
    )
    .bind(table_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;

    let source = crate::catalog::shared::table_source::load(&mut *tx, table_id).await?;
    CatalogFeatures::new(table_kind, &source.relation, source.storage.as_ref())
        .require(CatalogFeature::WriteRows)?;
    if row_version != request.expected_row_version {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", request.expected_row_version.to_string()),
                ("v1", row_version.to_string()),
            ],
        ));
    }

    let transfers = request
        .transfers
        .into_iter()
        .map(CarryTransfer::try_from)
        .collect::<Result<Vec<_>, _>>()
        .map_err(carry_rules::invalid_rules)?;
    if !carry_rules::replace(&mut tx, table_id, &resolved.schema_name, &transfers).await? {
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(SetCarryRulesResponse { row_version });
    }

    let row_version = sqlx::query_scalar(
        "UPDATE table_definitions SET columns = columns WHERE id = $1 RETURNING row_revision",
    )
    .bind(table_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)?;

    Ok(SetCarryRulesResponse { row_version })
}
