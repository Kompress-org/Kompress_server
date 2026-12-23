use common::proto::kompress::table_definition::{
    CatalogFeature, SetColumnLedgerPostingsRequest, SetColumnLedgerPostingsResponse,
};
use tonic::{Code, Status};

use super::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::tables_data::write_transaction;
use crate::catalog::shared::{features::CatalogFeatures, table_resolution::resolve_visible_table};
use crate::db::DatabaseContext;
use crate::ledgers::posting;
use crate::table_definition::managed_table::ManagedTableKind;

struct PostingTable {
    id: i64,
    row_revision: i64,
    table_kind: ManagedTableKind,
    columns: serde_json::Value,
}

pub async fn set_column_ledger_postings(
    db_pool: &DatabaseContext,
    request: SetColumnLedgerPostingsRequest,
) -> Result<SetColumnLedgerPostingsResponse, Status> {
    write_transaction::retry(|| set_column_ledger_postings_attempt(db_pool, request.clone())).await
}

async fn set_column_ledger_postings_attempt(
    db_pool: &DatabaseContext,
    request: SetColumnLedgerPostingsRequest,
) -> Result<SetColumnLedgerPostingsResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.column_id < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-aaaf3e18f081",
        ));
    }
    if request.expected_row_version < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    // The row scan must see writes that committed while the definition lock was waiting.
    let mut tx = write_transaction::begin_read_committed(db_pool).await?;
    let resolved = resolve_visible_table(&mut *tx, &profile_name, &table_name).await?;
    let table = sqlx::query_as!(
        PostingTable,
        r#"SELECT id, row_revision, table_kind AS "table_kind: ManagedTableKind", columns
         FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;

    let source = crate::catalog::shared::table_source::load(&mut *tx, table.id).await?;
    let features = CatalogFeatures::new(table.table_kind, &source.relation, source.storage.as_ref());
    features.require(CatalogFeature::ReplaceDefinition)?;
    features.require(CatalogFeature::WriteRows)?;
    if table.row_revision != request.expected_row_version {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", request.expected_row_version.to_string()),
                ("v1", table.row_revision.to_string()),
            ],
        ));
    }

    let column_id = request.column_id;
    let missing_column = || {
        crate::i18n::status_args(
            Code::InvalidArgument,
            "server-template-d6a164bfcda3",
            &[("v0", column_id.to_string()), ("v1", table_name.clone())],
        )
    };
    let display_name = sqlx::query_scalar!(
        "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1 AND id = $2 AND child_link_column_id IS NULL",
        table.id,
        column_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(&missing_column)?;
    let columns = crate::table_script::validation::read_columns(table.columns)?;
    let mut column = columns
        .iter()
        .find(|column| column.name == display_name)
        .cloned()
        .ok_or_else(missing_column)?;
    column.ledger_postings = request.ledger_postings;
    let declared = posting::declared(&[column], resolved.is_global)?;

    sqlx::query!(
        "DELETE FROM table_definition_ledger_postings WHERE source_column_id = $1",
        column_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    posting::record_declared(&mut tx, table.id, &declared, &columns).await?;
    crate::table_definition::lifecycle_policy::check_live_when_locked(&mut tx, table.id).await?;
    crate::table_script::ledger_sources::validate(&mut tx, resolved.schema_id).await?;
    let reposted_rows =
        posting::repost_column(&mut tx, &resolved.schema_name, table.id, &source, column_id)
            .await?;

    let row_version = sqlx::query_scalar!(
        "UPDATE table_definitions SET columns = columns WHERE id = $1 RETURNING row_revision",
        table.id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    write_transaction::commit_schema(tx, None, schema_change).await?;

    Ok(SetColumnLedgerPostingsResponse {
        row_version,
        reposted_rows,
    })
}
