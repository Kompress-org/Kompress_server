use crate::db::DatabaseContext;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::catalog::table_data_state::table_has_rows_in_tx;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope,
};
use common::proto::komp_ac::table_definition::{DeleteProfileRequest, DeleteProfileResponse};
use tonic::Status;

#[derive(sqlx::FromRow)]
struct ProfileTable {
    table_name: String,
    table_kind: ManagedTableKind,
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

pub async fn delete_profile(
    db_pool: &DatabaseContext,
    request: DeleteProfileRequest,
) -> Result<DeleteProfileResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name)
        || profile_name.eq_ignore_ascii_case(crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME)
    {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be deleted",
        ));
    }

    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db_pool).await;
    let mut transaction = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let schema_id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM schemas WHERE name = $1 FOR UPDATE",
    )
    .bind(&profile_name)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;

    // These stores identify profiles by name rather than by a schema foreign
    // key, so the schema row lock cannot stop a concurrent insert into them.
    sqlx::query(
        "LOCK TABLE table_data_imports, table_data_post_idempotency, search_index_outbox IN ACCESS EXCLUSIVE MODE",
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock profile data stores: {error}")))?;

    let profile_tables = sqlx::query_as::<_, ProfileTable>(
        r#"SELECT id, table_name, table_kind
           FROM table_definitions
           WHERE schema_id = $1 AND deleted = FALSE
           ORDER BY canonical_table_name
           FOR UPDATE"#,
    )
    .bind(schema_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Profile table lookup failed: {error}")))?;

    if !profile_tables.is_empty() {
        let locked_tables = profile_tables
            .iter()
            .map(|table| {
                format!(
                    "{}.{}",
                    quote_identifier(&profile_name),
                    quote_identifier(&table.table_name),
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let lock_sql = format!("LOCK TABLE {locked_tables} IN ACCESS EXCLUSIVE MODE");
        sqlx::query(sqlx::AssertSqlSafe(lock_sql))
            .execute(&mut *transaction)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to lock profile tables: {error}")))?;
    }

    let mut tables_with_data = Vec::new();
    for table in &profile_tables {
        let table_name = table.table_name.clone();
        if table_has_rows_in_tx(&mut transaction, &profile_name, &table_name).await? {
            tables_with_data.push(table_name);
        }
    }

    if !tables_with_data.is_empty() {
        return Err(Status::failed_precondition(format!(
            "The profile cannot be deleted because these tables contain data: {}",
            tables_with_data.join(", ")
        )));
    }

    let profile_table_ids = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definitions WHERE schema_id = $1 FOR UPDATE",
    )
    .bind(schema_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Table history lookup failed: {error}")))?;
    if !profile_table_ids.is_empty() {
        let has_archived_rows = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM table_row_archives WHERE table_definition_id = ANY($1))",
        )
        .bind(&profile_table_ids)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Archived-row lookup failed: {error}")))?;
        let has_conversion_evidence = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (
                   SELECT 1 FROM exchange_rate_conversion_evidence
                   WHERE table_definition_id = ANY($1)
                      OR custom_rate_table_definition_id = ANY($1)
               )"#,
        )
        .bind(&profile_table_ids)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Conversion-evidence lookup failed: {error}")))?;
        if has_archived_rows || has_conversion_evidence {
            return Err(Status::failed_precondition(
                "The profile cannot be deleted because its tables contain historical data",
            ));
        }
    }
    let has_document_data = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM document_data_runs WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Document-data lookup failed: {error}")))?;
    let has_journal_corrections = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM journal_line_corrections WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Journal-history lookup failed: {error}")))?;
    let has_accounting_periods = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting-period lookup failed: {error}")))?;
    let has_profile_approval = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM accounting_profile_approvals WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting-approval lookup failed: {error}")))?;
    let has_staged_import = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_data_imports WHERE profile_name = $1)",
    )
    .bind(&profile_name)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Staged-import lookup failed: {error}")))?;
    let has_posted_record_history = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_data_post_idempotency
               WHERE profile_name = $1 AND inserted_id IS NOT NULL
           )"#,
    )
    .bind(&profile_name)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Posted-record history lookup failed: {error}")))?;
    if has_document_data
        || has_journal_corrections
        || has_accounting_periods
        || has_profile_approval
        || has_staged_import
        || has_posted_record_history
    {
        return Err(Status::failed_precondition(
            "The profile cannot be deleted because it contains document, import, posted-record, or accounting data",
        ));
    }

    sqlx::query("DELETE FROM profile_account_definitions WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Account catalogue cleanup failed: {error}")))?;
    sqlx::query("DELETE FROM table_scripts WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Table script cleanup failed: {error}")))?;
    sqlx::query("DELETE FROM table_data_post_idempotency WHERE profile_name = $1")
        .bind(&profile_name)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Post history cleanup failed: {error}")))?;
    sqlx::query("DELETE FROM search_index_outbox WHERE profile_name = $1")
        .bind(&profile_name)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Search queue cleanup failed: {error}")))?;
    let removed_profile_grants = sqlx::query_scalar::<_, bool>(
        r#"WITH RECURSIVE removed(role) AS (
               DELETE FROM role_permissions
               WHERE object = 'journal:' || $1
                  OR object = 'exchange-rates:' || $1
                  OR starts_with(object, 'data:' || $1 || '/')
               RETURNING role
           ), affected_roles(name) AS (
               SELECT role FROM removed
               UNION
               SELECT child.name
               FROM roles child
               JOIN affected_roles parent ON child.parent = parent.name
           ), revoked_sessions AS (
               UPDATE users
               SET token_epoch = token_epoch + 1
               WHERE role IN (SELECT name FROM affected_roles)
               RETURNING id
           )
           SELECT EXISTS (SELECT 1 FROM removed)"#,
    )
    .bind(&profile_name)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Profile grant cleanup failed: {error}")))?;
    sqlx::query("DELETE FROM table_definitions WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Table definition cleanup failed: {error}")))?;

    let drop_schema_sql = format!("DROP SCHEMA {} CASCADE", quote_identifier(&profile_name));
    sqlx::query(sqlx::AssertSqlSafe(drop_schema_sql))
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Profile schema deletion failed: {error}")))?;
    sqlx::query("DELETE FROM schemas WHERE id = $1")
        .bind(schema_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Profile metadata deletion failed: {error}")))?;

    schema_change.commit(transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Transaction commit failed: {error}")))?;
    if removed_profile_grants {
        crate::auth::rbac::reload(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Authorization reload failed: {error}")))?;
    }

    Ok(DeleteProfileResponse {
        success: true,
        message: format!("Profile '{profile_name}' was successfully removed"),
        tables_deleted: profile_tables
            .iter()
            .filter(|table| table.table_kind == ManagedTableKind::Dynamic)
            .count() as i32,
    })
}
