//! Shared blueprint ownership. The importer takes configuration and table locks
//! before replanning and keeps them through these writes. Preview only reads.
use super::{GLOBAL_SCHEMA_NAME, ManagedTableKind, internal};
use common::alias::canonical_alias;
use serde::Serialize;
use sqlx::{Postgres, Transaction};
use std::collections::BTreeMap;
use tonic::Status;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(super) struct Catalog {
    pub contract: Option<String>,
    pub base_sha256: Option<String>,
    pub row_revision: i64,
    pub columns: Vec<Column>,
    pub profiles: BTreeMap<i64, Vec<i64>>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(super) struct Column {
    pub id: i64,
    pub physical_name: String,
    pub display_name: String,
    pub eligible: bool,
    pub identity: Option<Identity>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(super) struct Identity {
    pub portable_name: String,
    pub canonical_name: String,
    pub base: bool,
}

pub(super) async fn owner(
    tx: &mut Transaction<'_, Postgres>,
    contract: &str,
) -> Result<Option<i64>, Status> {
    // A soft-deleted definition still reserves its contract.
    sqlx::query_scalar("SELECT table_definition_id FROM shared_table_contracts WHERE contract = $1")
        .bind(contract)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("Failed to resolve shared table contract"))
}

pub(super) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Catalog, Status> {
    let (row_revision, contract, base_sha256) =
        sqlx::query_as::<_, (i64, Option<String>, Option<String>)>(
            "SELECT d.row_revision, c.contract, c.base_sha256
             FROM active_table_definitions d
             JOIN schemas s ON s.id = d.schema_id
             LEFT JOIN shared_table_contracts c ON c.table_definition_id = d.id
             WHERE d.id = $1 AND d.is_global AND s.name = $2 AND d.table_kind = $3
               AND d.recipe IS NOT NULL AND d.root_table_definition_id IS NULL
               AND NOT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id)",
        )
        .bind(table_id)
        .bind(GLOBAL_SCHEMA_NAME)
        .bind(ManagedTableKind::Dynamic.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("Failed to read shared table contract"))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-extra-f56ef00fd88b",
                &[("v0", table_id.to_string())],
            )
        })?;

    // Include unclaimed columns to detect alias collisions. Reverse child
    // references are derived from other tables and never part of a claim.
    let rows = sqlx::query_as::<_, (i64, String, String, bool, Option<String>, Option<String>, Option<bool>)>(
        "SELECT c.id, c.physical_name, c.display_name,
                (NOT c.hidden_from_forms AND NOT c.invoice_template_managed
                 AND c.generated_from_physical_column IS NULL AND c.module_required_override IS NULL),
                f.portable_name, f.canonical_name, f.is_base
         FROM table_definition_columns c
         LEFT JOIN shared_table_fields f ON f.column_id = c.id
         WHERE c.table_definition_id = $1 AND c.child_link_column_id IS NULL
         ORDER BY c.ordinal, c.id",
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to read shared table fields"))?;
    let columns = rows
        .into_iter()
        .map(
            |(id, physical_name, display_name, eligible, portable, canonical, base)| {
                let identity = portable.zip(canonical).zip(base).map(
                    |((portable_name, canonical_name), base)| Identity {
                        portable_name,
                        canonical_name,
                        base,
                    },
                );
                Column {
                    id,
                    physical_name,
                    display_name,
                    eligible,
                    identity,
                }
            },
        )
        .collect();

    let profiles = sqlx::query_as::<_, (i64, Vec<i64>)>(
        "SELECT p.schema_id, ARRAY(
             SELECT f.column_id FROM shared_table_profile_fields f
             WHERE f.schema_id = p.schema_id AND f.table_definition_id = p.table_definition_id
             ORDER BY f.ordinal
         )
         FROM shared_table_profiles p WHERE p.table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to read shared table memberships"))?
    .into_iter()
    .collect();
    Ok(Catalog {
        contract,
        base_sha256,
        row_revision,
        columns,
        profiles,
    })
}

pub(super) async fn register(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    contract: &str,
    base_sha256: &str,
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO shared_table_contracts (table_definition_id, contract, base_sha256) VALUES ($1, $2, $3)",
    )
    .bind(table_id)
    .bind(contract)
    .bind(base_sha256)
    .execute(&mut **tx)
    .await
    .map_err(internal("Failed to register shared table contract"))?;
    Ok(())
}

pub(super) async fn claim(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    column_id: i64,
    portable_name: &str,
    base: bool,
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO shared_table_fields (table_definition_id, column_id, portable_name, canonical_name, is_base)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(table_id)
    .bind(column_id)
    .bind(portable_name)
    .bind(canonical_alias(portable_name))
    .bind(base)
    .execute(&mut **tx)
    .await
    .map_err(internal("Failed to register shared field identity"))?;
    Ok(())
}

pub(super) async fn request(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    schema_id: i64,
    column_ids: &[i64],
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO shared_table_profiles (schema_id, table_definition_id)
         VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(schema_id)
    .bind(table_id)
    .execute(&mut **tx)
    .await
    .map_err(internal("Failed to record shared table membership"))?;

    if !column_ids.is_empty() {
        sqlx::query(
            "INSERT INTO shared_table_profile_fields (schema_id, table_definition_id, column_id, ordinal)
             SELECT $1, $2, requested.column_id, requested.ordinality + (
                 SELECT COALESCE(MAX(ordinal), 0) FROM shared_table_profile_fields
                 WHERE schema_id = $1 AND table_definition_id = $2
             )
             FROM unnest($3::bigint[]) WITH ORDINALITY AS requested(column_id, ordinality)
             ON CONFLICT (schema_id, table_definition_id, column_id) DO NOTHING",
        )
        .bind(schema_id)
        .bind(table_id)
        .bind(column_ids)
        .execute(&mut **tx)
        .await
        .map_err(internal("Failed to record shared field memberships"))?;
    }
    Ok(())
}
