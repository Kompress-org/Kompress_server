//! Per-table client-side QR input configuration.
//!
//! Stored in `table_definitions.qr_input_config`; `{}` is disabled with no
//! explicit column mappings. Column names are stored physically so renames keep
//! mappings valid, and translated to/from public display aliases at the API and
//! blueprint boundaries.

use std::collections::{HashMap, HashSet};

pub use common::qr_input_config::{QrFieldKind, QrFieldMapping, TableQrInputConfig};
use common::proto::kompress::table_definition as proto;
use sqlx::{PgExecutor, Postgres, Transaction};
use tonic::{Code, Status};

use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::table_resolution::{ResolvedTable, resolve_visible_table};
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};

fn read_qr_input_config(value: serde_json::Value) -> Result<TableQrInputConfig, Status> {
    serde_json::from_value(value).map_err(|error| {
        crate::error::internal(format!("Failed to parse table QR input config: {error}"))
    })
}

pub async fn load_table_qr_input_config(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<TableQrInputConfig, Status> {
    let value: serde_json::Value =
        sqlx::query_scalar("SELECT qr_input_config FROM table_definitions WHERE id = $1")
            .bind(table_definition_id)
            .fetch_optional(executor)
            .await
            .map_err(crate::error::internal)?
            .unwrap_or_else(|| serde_json::json!({}));
    read_qr_input_config(value)
}

/// Resolves a physical-column [`TableQrInputConfig`] into public display aliases.
/// Any stale mapping pointing to a dropped/unmapped physical column is skipped.
fn to_public_aliases(
    config: TableQrInputConfig,
    columns: &[TableColumnMapping],
) -> TableQrInputConfig {
    let by_physical: HashMap<&str, &str> = columns
        .iter()
        .map(|column| (column.physical_name.as_str(), column.display_name.as_str()))
        .collect();
    let field_mappings = config
        .field_mappings
        .into_iter()
        .filter_map(|mapping| {
            let alias = by_physical.get(mapping.column_name.as_str())?;
            Some(QrFieldMapping {
                qr_field: mapping.qr_field,
                column_name: (*alias).to_owned(),
            })
        })
        .collect();
    TableQrInputConfig {
        enabled: config.enabled,
        field_mappings,
    }
    .normalized()
}

/// Batch-loads non-default QR input configs for catalog tables and resolves their
/// column mappings to public display aliases.
pub(crate) async fn load_table_qr_input_configs_public(
    executor: impl PgExecutor<'_>,
    table_ids: &[i64],
    column_mappings: &HashMap<i64, Vec<TableColumnMapping>>,
) -> Result<HashMap<i64, TableQrInputConfig>, Status> {
    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(i64, serde_json::Value)> = sqlx::query_as(
        "SELECT id, qr_input_config
         FROM table_definitions
         WHERE id = ANY($1::bigint[]) AND deleted = FALSE AND qr_input_config <> '{}'::JSONB",
    )
    .bind(table_ids)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;

    let mut configs = HashMap::with_capacity(rows.len());
    for (table_id, raw) in rows {
        let physical = read_qr_input_config(raw)?;
        if physical.is_default() {
            continue;
        }
        let cols = column_mappings
            .get(&table_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        configs.insert(table_id, to_public_aliases(physical, cols));
    }
    Ok(configs)
}

pub(crate) async fn resolve_qr_input_table(
    executor: impl PgExecutor<'_>,
    profile_name: &str,
    table_name: &str,
) -> Result<ResolvedTable, Status> {
    let profile_name = validate_profile_scope(profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name = validate_table_identifier(table_name, TableIdentifierKind::UserTable)?;
    resolve_visible_table(executor, &profile_name, &table_name).await
}

pub(crate) async fn get_table_qr_input_config_public(
    db_pool: &sqlx::PgPool,
    table: &ResolvedTable,
) -> Result<(TableQrInputConfig, i64), Status> {
    let (value, row_revision): (serde_json::Value, i64) = sqlx::query_as(
        "SELECT qr_input_config, row_revision
         FROM table_definitions
         WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
    )
    .bind(table.schema_id)
    .bind(table.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
    let physical = read_qr_input_config(value)?;
    if physical.field_mappings.is_empty() {
        return Ok((physical, row_revision));
    }
    let mappings = load_table_column_mappings(db_pool, table.table_definition_id, &[])
        .await
        .map_err(crate::error::internal)?;
    Ok((to_public_aliases(physical, &mappings), row_revision))
}

/// Resolves public column aliases in `config` to physical column names and
/// checks that each mapped column is an existing writable column on the table.
async fn resolve_and_validate_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    config: &TableQrInputConfig,
) -> Result<(TableQrInputConfig, TableQrInputConfig), Status> {
    config
        .validate_invariants()
        .map_err(Status::invalid_argument)?;
    if config.field_mappings.is_empty() {
        return Ok((config.clone(), config.clone()));
    }

    let mappings = load_table_column_mappings(&mut **tx, table_definition_id, &[])
        .await
        .map_err(crate::error::internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let by_physical: HashMap<&str, &TableColumnMapping> = mappings
        .iter()
        .map(|column| (column.physical_name.as_str(), column))
        .collect();

    let mut physical_mappings = Vec::with_capacity(config.field_mappings.len());
    let mut public_mappings = Vec::with_capacity(config.field_mappings.len());
    let mut seen_physical = HashSet::with_capacity(config.field_mappings.len());

    for mapping in &config.field_mappings {
        let physical = names.physical(&mapping.column_name)?;
        let Some(column) = by_physical.get(physical) else {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-df5c9b5a10b1",
                &[("v0", format!("{}", mapping.column_name))],
            ));
        };
        if column.generated_from_physical_column.is_some() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-40af1452283a",
                &[("v0", format!("{}", column.display_name))],
            ));
        }
        if !seen_physical.insert(physical.to_owned()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f110073db76d",
                &[("v0", format!("{}", column.display_name))],
            ));
        }
        physical_mappings.push(QrFieldMapping {
            qr_field: mapping.qr_field,
            column_name: physical.to_owned(),
        });
        public_mappings.push(QrFieldMapping {
            qr_field: mapping.qr_field,
            column_name: column.display_name.clone(),
        });
    }

    Ok((
        TableQrInputConfig {
            enabled: config.enabled,
            field_mappings: physical_mappings,
        }
        .normalized(),
        TableQrInputConfig {
            enabled: config.enabled,
            field_mappings: public_mappings,
        }
        .normalized(),
    ))
}

async fn store_qr_input_config(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    config: &TableQrInputConfig,
) -> Result<Option<i64>, Status> {
    let config = config.normalized();
    if load_table_qr_input_config(&mut **tx, table_definition_id).await? == config {
        return Ok(None);
    }
    let payload = if config.is_default() {
        serde_json::json!({})
    } else {
        serde_json::to_value(&config).map_err(crate::error::internal)?
    };
    let revision: i64 = sqlx::query_scalar(
        "UPDATE table_definitions SET qr_input_config = $2 WHERE id = $1 RETURNING row_revision",
    )
    .bind(table_definition_id)
    .bind(payload)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(Some(revision))
}

pub(crate) async fn set_table_qr_input_config_public(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    config: TableQrInputConfig,
    expected_table_revision: i64,
) -> Result<(TableQrInputConfig, i64), Status> {
    if expected_table_revision < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    let resolved = resolve_qr_input_table(&mut *tx, profile_name, table_name).await?;
    let row_revision: i64 = sqlx::query_scalar(
        "SELECT row_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE",
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
    if row_revision != expected_table_revision {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", expected_table_revision.to_string()),
                ("v1", row_revision.to_string()),
            ],
        ));
    }

    let (physical_config, public_config) =
        resolve_and_validate_in_tx(&mut tx, resolved.table_definition_id, &config).await?;
    let table_revision = store_qr_input_config(&mut tx, resolved.table_definition_id, &physical_config)
        .await?
        .unwrap_or(row_revision);
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;
    Ok((public_config, table_revision))
}

/// Drops any QR field mappings that pointed at columns being removed from the table.
pub(crate) async fn prune_removed_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    removed_physical_columns: &[String],
) -> Result<(), Status> {
    if removed_physical_columns.is_empty() {
        return Ok(());
    }
    let mut config = load_table_qr_input_config(&mut **tx, table_definition_id).await?;
    if config.field_mappings.is_empty() {
        return Ok(());
    }
    let before = config.field_mappings.len();
    config.field_mappings.retain(|mapping| {
        !removed_physical_columns
            .iter()
            .any(|removed| removed == &mapping.column_name)
    });
    if config.field_mappings.len() != before {
        store_qr_input_config(tx, table_definition_id, &config).await?;
    }
    Ok(())
}

/// Restores a blueprint-declared QR input config (public aliases) into a freshly
/// created table definition.
pub(crate) async fn restore_qr_input_config_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    declared: &TableQrInputConfig,
) -> Result<(), Status> {
    if declared.is_default() {
        return Ok(());
    }
    let (physical_config, _) =
        resolve_and_validate_in_tx(tx, table_definition_id, declared).await?;
    store_qr_input_config(tx, table_definition_id, &physical_config).await?;
    Ok(())
}

/// Copies QR input configs when duplicating a profile.
pub(crate) async fn copy_qr_input_configs(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    for (source_id, target_id) in table_id_map {
        let config = load_table_qr_input_config(&mut **tx, *source_id).await?;
        if config.is_default() {
            continue;
        }
        store_qr_input_config(tx, *target_id, &config).await?;
    }
    Ok(())
}

pub(crate) fn qr_input_config_from_proto(
    config: Option<proto::TableQrInputConfig>,
) -> Result<TableQrInputConfig, Status> {
    TableQrInputConfig::from_proto(config).map_err(Status::invalid_argument)
}

pub(crate) fn qr_input_config_to_proto(config: &TableQrInputConfig) -> proto::TableQrInputConfig {
    config.to_proto()
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::field_type::FieldType;
    use common::money::MoneyRounding;
    use common::row_currency::RowCurrency;

    fn column_mapping(physical_name: &str, display_name: &str) -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: physical_name.to_owned(),
            display_name: display_name.to_owned(),
            field_type: FieldType::Text,
            rounding: MoneyRounding::None,
            currency: None,
            row_currency: RowCurrency::None,
            generated_from_physical_column: None,
            generated_role: None,
        }
    }

    #[test]
    fn read_qr_input_config_handles_default_and_invalid_json() {
        let default = read_qr_input_config(serde_json::json!({})).unwrap();
        assert_eq!(default, TableQrInputConfig::default());
        let err = read_qr_input_config(serde_json::json!({ "unexpected": true })).unwrap_err();
        assert_eq!(err.code(), Code::Internal);
    }

    #[test]
    fn to_public_aliases_translates_renames_drops_removed_and_normalizes_order() {
        let physical = TableQrInputConfig {
            enabled: true,
            field_mappings: vec![
                QrFieldMapping {
                    qr_field: QrFieldKind::Note,
                    column_name: "c_note".to_owned(),
                },
                QrFieldMapping {
                    qr_field: QrFieldKind::Amount,
                    column_name: "c_amount".to_owned(),
                },
                QrFieldMapping {
                    qr_field: QrFieldKind::Iban,
                    column_name: "c_removed".to_owned(),
                },
            ],
        };
        let columns = vec![
            column_mapping("c_amount", "Total"),
            column_mapping("c_note", "Remarks"),
        ];
        let public = to_public_aliases(physical, &columns);
        assert!(public.enabled);
        assert_eq!(
            public.field_mappings,
            vec![
                QrFieldMapping {
                    qr_field: QrFieldKind::Amount,
                    column_name: "Total".to_owned(),
                },
                QrFieldMapping {
                    qr_field: QrFieldKind::Note,
                    column_name: "Remarks".to_owned(),
                },
            ]
        );
    }

    #[test]
    fn proto_boundary_rejects_invalid_and_round_trips_valid() {
        let bad = proto::TableQrInputConfig {
            enabled: true,
            field_mappings: vec![proto::TableQrFieldMapping {
                qr_field: proto::QrFieldKind::Unspecified as i32,
                column_name: "Total".to_owned(),
            }],
        };
        let err = qr_input_config_from_proto(Some(bad)).unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        let good = TableQrInputConfig {
            enabled: true,
            field_mappings: vec![QrFieldMapping {
                qr_field: QrFieldKind::Iban,
                column_name: "Bank IBAN".to_owned(),
            }],
        };
        let round_tripped =
            qr_input_config_from_proto(Some(qr_input_config_to_proto(&good))).unwrap();
        assert_eq!(round_tripped, good);
    }
}
