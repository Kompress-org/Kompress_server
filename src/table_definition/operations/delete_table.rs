use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
// src/table_definition/operations/delete_table.rs
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use common::proto::kompress::table_definition::{DeleteTableRequest, DeleteTableResponse};
use tonic::Status;

pub async fn delete_table(
    db_pool: &DatabaseContext,
    request: DeleteTableRequest,
    allow_profile_deletion: bool,
) -> Result<DeleteTableResponse, Status> {
    if request.expected_table_revision <= 0 {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-table-deletion-revision-required"));
    }
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name =
        validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut transaction = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to start transaction: {}", e)))?;

    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *transaction,
        &profile_name,
        &table_name,
    )
    .await?;
    let schema_id = resolved.schema_id;
    let schema_name = resolved.schema_name.clone();
    let table_name = resolved.table_name.clone();

    // Get table definition and validate existence
    let table_def = sqlx::query!(
        r#"SELECT id, table_kind AS "table_kind: ManagedTableKind" FROM table_definitions
        WHERE id = $1 AND deleted = FALSE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup failed: {}", e)))?;

    let table_def_id: i64 = match table_def {
        Some(t) => {
            let table_kind = t.table_kind;
            let source = crate::catalog::shared::table_source::load(
                &mut *transaction,
                resolved.table_definition_id,
            )
            .await?;
            crate::catalog::shared::features::CatalogFeatures::new(
                table_kind,
                &source.relation,
                source.storage.as_ref(),
            )
            .require(common::proto::kompress::table_definition::CatalogFeature::DeleteTable)?;
            t.id
        }
        None => {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-845b95976944",
            ));
        }
    };

    let locked = sqlx::query!("SELECT id FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE", table_def_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(crate::error::internal)?;
    if locked.is_none() {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-845b95976944",
        ));
    }

    let lock_table_sql = format!(
        r#"LOCK TABLE "{}"."{}" IN ACCESS EXCLUSIVE MODE"#,
        schema_name, table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(lock_table_sql))
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock table: {error}")))?;

    super::table_deletion_plan::lock_navigation_targets(&mut transaction, &[table_def_id]).await?;
    let plan = super::table_deletion_plan::build(&mut transaction, &resolved).await?;
    let mut reviewed = request.expected_removed_navigations;
    reviewed.sort_by_key(|nav| (nav.table_definition_id, nav.column_id));
    if plan.table_revision != request.expected_table_revision || reviewed != plan.removed_navigations {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition,
            "server-table-deletion-stale", &[("table", table_name.clone())]));
    }
    if !plan.blockers.is_empty() {
        let reasons = plan.blockers.iter().map(super::table_deletion_plan::blocker_message)
            .collect::<Result<Vec<_>, _>>()?.join("; ");
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition,
            "server-table-deletion-blocked", &[("reasons", reasons)]));
    }

    super::table_deletion_plan::remove_navigations(&mut transaction, &plan.removed_navigations).await?;
    super::table_deletion_plan::remove_internal_postings(&mut transaction, &[table_def_id]).await?;
    prepare_removal(&mut transaction, &resolved, &[table_def_id]).await?;

    // Refuse unplanned physical dependencies outside the reviewed table.
    // SQL INJECTION safe, this has sanitized both schema name and table name, no need for further checking
    let drop_table_sql = format!(
        r#"DROP TABLE IF EXISTS "{}"."{}" RESTRICT"#,
        schema_name, table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(drop_table_sql))
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            if error.as_database_error().is_some_and(|db| db.code().as_deref() == Some("2BP01")) {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-table-deletion-physical-dependency")
            } else {
                crate::error::database(error)
            }
        })?;

    // Delete from table_definitions
    sqlx::query!("DELETE FROM table_definitions WHERE id = $1", table_def_id)
        .execute(&mut *transaction)
        .await
        .map_err(|e| crate::error::internal(format!("Definition deletion failed: {}", e)))?;

    // Check and clean up schema if empty
    let remaining =
        sqlx::query_scalar!(r#"SELECT COUNT(*) AS "count!" FROM table_definitions WHERE schema_id = $1"#, schema_id)
            .fetch_one(&mut *transaction)
            .await
            .map_err(|e| crate::error::internal(format!("Count query failed: {}", e)))?;

    if remaining == 0 && allow_profile_deletion {
        // Drop the PostgreSQL schema if empty
        let drop_schema_sql = format!(r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#, schema_name);
        sqlx::query(sqlx::AssertSqlSafe(drop_schema_sql))
            .execute(&mut *transaction)
            .await
            .map_err(|e| crate::error::internal(format!("Schema drop failed: {}", e)))?;

        // Delete the schema record
        sqlx::query!("DELETE FROM schemas WHERE id = $1", schema_id)
            .execute(&mut *transaction)
            .await
            .map_err(|e| crate::error::internal(format!("Schema cleanup failed: {}", e)))?;
    }

    schema_change
        .commit(transaction)
        .await
        .map_err(|e| crate::error::internal(format!("Transaction commit failed: {}", e)))?;

    Ok(DeleteTableResponse {
        success: true,
        message: crate::i18n::text_args(
            "server-final-f705641f5a88",
            &[("v0", format!("{}", table_name))],
        ),
    })
}

/// Run the same module guards and remove owned rules only after reviewing all blockers.
pub(crate) async fn prepare_removal(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    resolved: &crate::catalog::shared::table_resolution::ResolvedTable,
    removing: &[i64],
) -> Result<(), Status> {
    let table_def_id = resolved.table_definition_id;
    let schema_id = resolved.schema_id;
    let schema_name = &resolved.schema_name;
    let table_name = &resolved.table_name;
    crate::column_types::row_currency::guard_table_removal(
        transaction,
        table_def_id,
        table_name,
        removing,
    )
    .await?;

    crate::capabilities::registry()
        .definition(
            transaction,
            crate::capabilities::DefinitionPhase::BeforeDelete,
            crate::capabilities::DefinitionContext {
                preview_template_removal: None,
                schema_id,
                profile_name: schema_name,
                table_definition_id: Some(table_def_id),
                table_name,
                global: resolved.is_global,
                profile_is_new: false,
            },
            &[],
            None,
        )
        .await?;

    sqlx::query!("DELETE FROM table_scripts WHERE table_definitions_id = $1", table_def_id)
        .execute(&mut **transaction).await.map_err(crate::error::internal)?;
    sqlx::query!("DELETE FROM table_validation_rules WHERE table_def_id = $1", table_def_id)
        .execute(&mut **transaction).await.map_err(crate::error::internal)?;
    Ok(())
}
