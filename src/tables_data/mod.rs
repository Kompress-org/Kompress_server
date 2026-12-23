// src/tables_data/mod.rs

use common::field_type::FieldType;

pub mod audit_events;
pub mod changes;
mod data_menu;
mod direct_navigation;
mod record_status;
pub(crate) use record_status::RetirementView;
mod deletion_blockers;
mod ledger_position;
pub mod grpc;
pub mod idempotency_cleanup;
pub(crate) mod import;
pub(crate) mod navigation_index;
pub(crate) mod operations;
pub(crate) mod record_sync;
pub(crate) mod retry;
pub mod row_locks;
pub(crate) mod status;
pub(crate) mod write_transaction;

pub use operations::lookup_restore::{preview_lookup_restore, restore_lookups};
pub use operations::row_versioning::{row_version_ledger_entry_ids, verify_row_version_digest};
pub use operations::{
    RowLifecycleOutcome, freeze_row, retire_row, seal_row, unfreeze_row, unretire_row,
    save_row_version, delete_table_data, get_adjacent_table_data, get_last_table_data,
    get_last_table_data_for_timezone, get_table_data, get_table_data_by_position,
    get_table_data_by_position_for_timezone, get_table_data_count, get_table_data_for_timezone,
    get_table_data_for_timezone_with_link_access, get_table_data_version_for_timezone,
    get_table_data_version_for_timezone_with_link_access,
    post_table_data, post_table_data_for_timezone, post_table_data_idempotent_for_timezone,
    put_table_data, put_table_data_confirmed_for_actor_timezone,
    put_table_data_confirmed_for_timezone, put_table_data_for_actor_timezone,
    put_table_data_for_timezone, table_update_impact,
};

pub(crate) async fn source_record_ids(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
) -> Result<Vec<i64>, tonic::Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE {} ORDER BY id",
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) async fn source_revisions(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
) -> Result<Vec<(i64, i64, bool)>, tonic::Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, row_revision, deleted FROM {} WHERE {} ORDER BY id",
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) enum SourceFieldKind {
    Text,
    /// A MONEY column in this currency, read as padded money text.
    Money(String),
    Date,
    Instant,
}
pub(crate) enum SourceFieldValue {
    Text(String),
    Date(jiff::civil::Date),
    Instant(jiff::Timestamp),
}
pub(crate) struct SourceRecord {
    pub revision: i64,
    pub deleted: bool,
    pub fields: std::collections::HashMap<String, Option<SourceFieldValue>>,
}

pub(crate) async fn read_source_record(
    connection: &mut sqlx::PgConnection,
    table: i64,
    id: i64,
    fields: &[(String, SourceFieldKind)],
) -> Result<SourceRecord, tonic::Status> {
    use crate::catalog::shared::table_source::{self, quote};
    use crate::column_types::{column_text::column_text, temporal::InstantText};
    use sqlx::Row;
    let source = table_source::load(&mut *connection, table).await?;
    let mut select = vec!["row_revision".to_owned(), "deleted".to_owned()];
    for (physical, kind) in fields {
        let name = quote(physical);
        select.push(match kind {
            SourceFieldKind::Date | SourceFieldKind::Instant | SourceFieldKind::Money(_) => name,
            SourceFieldKind::Text => format!("{name}::TEXT AS {name}"),
        });
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1 AND {}",
        select.join(", "),
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-3114a2544995",
            &[("v0", format!("{}", table)), ("v1", format!("{}", id))],
        )
    })?;
    let mut values = std::collections::HashMap::new();
    for (physical, kind) in fields {
        let value = match kind {
            SourceFieldKind::Date => row
                .try_get::<Option<jiff_sqlx::Date>, _>(physical.as_str())
                .map(|value| value.map(|value| SourceFieldValue::Date(value.to_jiff()))),
            SourceFieldKind::Instant => row
                .try_get::<Option<jiff_sqlx::Timestamp>, _>(physical.as_str())
                .map(|value| value.map(|value| SourceFieldValue::Instant(value.to_jiff()))),
            SourceFieldKind::Text => row
                .try_get::<Option<String>, _>(physical.as_str())
                .map(|value| value.map(SourceFieldValue::Text)),
            SourceFieldKind::Money(currency) => Ok(Some(column_text(
                &row,
                physical,
                physical,
                Some(&common::field_type::FieldType::Money),
                Some(currency.as_str()),
                InstantText::Canonical,
            )?)
            .filter(|text| !text.is_empty())
            .map(SourceFieldValue::Text)),
        }
        .map_err(crate::error::internal)?;
        values.insert(physical.clone(), value);
    }
    Ok(SourceRecord {
        revision: row
            .try_get("row_revision")
            .map_err(crate::error::internal)?,
        deleted: row.try_get("deleted").map_err(crate::error::internal)?,
        fields: values,
    })
}

pub(crate) fn source_string_select(
    columns: &[crate::catalog::shared::column_mapping::TableColumnMapping],
    extra: &[String],
    alias: &str,
    sources: &crate::column_types::row_currency::CurrencySources,
) -> Result<String, tonic::Status> {
    let mut fields = vec![
        format!("{alias}.id::TEXT AS id"),
        format!("{alias}.deleted::TEXT AS deleted"),
        format!("{alias}.row_revision::TEXT AS row_revision"),
        format!("{alias}.version::TEXT AS version"),
        format!("{alias}.created_at AS created_at"),
    ];
    for column in columns {
        if common::system_column::is_internal_column(&column.physical_name) {
            continue;
        }
        let name = crate::catalog::shared::table_source::quote(&column.physical_name);
        fields.push(
            if crate::column_types::column_text::reads_natively(&column.field_type) {
                format!("{alias}.{name} AS {name}")
            } else {
                format!("{alias}.{name}::TEXT AS {name}")
            },
        );
    }
    for physical in extra {
        let name = crate::catalog::shared::table_source::quote(physical);
        fields.push(format!("{alias}.{name}::TEXT AS {name}"));
    }
    fields.extend(crate::column_types::row_currency::currency_select_items(
        columns,
        &format!("{alias}."),
        sources,
    )?);
    Ok(fields.join(", "))
}

pub(crate) fn source_row_strings(
    row: &sqlx::postgres::PgRow,
    columns: &[crate::catalog::shared::column_mapping::TableColumnMapping],
    extra: &[String],
) -> Result<crate::catalog::shared::row_data::PhysicalRow<String>, tonic::Status> {
    use crate::column_types::temporal::InstantText;
    use sqlx::Row;
    let mut values = std::collections::HashMap::new();
    for name in ["id", "deleted", "row_revision", "version"] {
        values.insert(
            name.to_owned(),
            row.try_get::<String, _>(name)
                .map_err(crate::error::internal)?,
        );
    }
    values.insert(
        "created_at".to_owned(),
        crate::column_types::temporal::read_temporal_text(
            row,
            "created_at",
            crate::column_types::temporal::TemporalType::try_from(&common::field_type::FieldType::Instant(
                common::field_type::FieldPrecision::ZERO,
            ))?,
            InstantText::Canonical,
        )?,
    );
    for column in columns {
        if common::system_column::is_internal_column(&column.physical_name) {
            continue;
        }
        let currency = crate::column_types::row_currency::currency_on_row(
            row,
            &column.field_type,
            column.currency.as_deref(),
            &column.row_currency,
        )?;
        let text = crate::column_types::column_text::column_text(
            row,
            &column.physical_name,
            &column.physical_name,
            Some(&column.field_type),
            currency.as_deref(),
            InstantText::Canonical,
        )?;
        values.insert(column.physical_name.clone(), text);
    }
    for name in extra {
        values.insert(
            name.clone(),
            row.try_get::<Option<String>, _>(name.as_str())
                .map_err(crate::error::internal)?
                .unwrap_or_default(),
        );
    }
    Ok(crate::catalog::shared::row_data::PhysicalRow::from_storage(
        values,
    ))
}

pub(crate) async fn source_extra_columns(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
) -> Result<Vec<String>, tonic::Status> {
    let mut names =
        crate::catalog::shared::column_mapping::load_internal_column_names(connection, table_id)
            .await
            .map_err(crate::error::internal)?
            .into_iter()
            .filter(|name| !common::system_column::is_internal_column(name))
            .collect::<Vec<_>>();
    names.sort();
    Ok(names)
}

#[cfg(test)]
mod exact_source_boundary_tests {
    use super::*;
    use crate::catalog::shared::column_mapping::TableColumnMapping;
    use sqlx::{
        Row,
        postgres::{PgConnectOptions, PgPoolOptions},
    };

    async fn active_pool() -> sqlx::PgPool {
        let config = crate::db::DatabaseConfig::from_env()
            .expect("Load the active .env before running source-boundary tests");
        let options = PgConnectOptions::new()
            .host(&config.host)
            .port(config.port)
            .username(&config.username)
            .password(&config.password)
            .database(&config.database_name);
        PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap()
    }

    fn column(physical: &str, field_type: FieldType, currency: Option<&str>) -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: physical.into(),
            display_name: "Renamed alias".into(),
            field_type,
            rounding: common::money::MoneyRounding::None,
            currency: currency.map(str::to_owned),
            row_currency: Default::default(),
            generated_from_physical_column: None,
            generated_role: None,
        }
    }

    #[tokio::test]
    async fn source_rows_preserve_money_temporals_and_internal_link_versions() {
        let pool = active_pool().await;
        let row = sqlx::query(r#"SELECT '1'::TEXT AS id, 'false'::TEXT AS deleted, '2'::TEXT AS row_revision,
            '3'::TEXT AS version, TIMESTAMPTZ '2026-10-12 10:00:00+00' AS created_at,
            9007199254740993.01::NUMERIC AS "1", DATE '2026-10-12' AS "2", '7'::TEXT AS "4_version""#)
            .fetch_one(&pool).await.unwrap();
        let columns = vec![column("1", FieldType::Money, Some("EUR")), column("2", FieldType::Date, None)];
        let values = source_row_strings(&row, &columns, &["4_version".into()]).unwrap();
        assert_eq!(values.get("1").unwrap(), "9007199254740993.01");
        assert_eq!(values.get("2").unwrap(), "2026-10-12");
        assert_eq!(values.get("4_version").unwrap(), "7");
        let invalid = sqlx::query(r#"SELECT '1'::TEXT AS id, 'false'::TEXT AS deleted, '2'::TEXT AS row_revision,
            '3'::TEXT AS version, CURRENT_TIMESTAMP AS created_at, 792281625142643375935439503.36::NUMERIC AS "1""#)
            .fetch_one(&pool).await.unwrap();
        assert!(source_row_strings(&invalid, &[column("1", FieldType::Money, Some("EUR"))], &[]).is_err());
        pool.close().await;
    }

    #[tokio::test]
    async fn source_rows_write_money_padded_to_its_currency() {
        let pool = active_pool().await;
        let row = sqlx::query(r#"SELECT '1'::TEXT AS id, 'false'::TEXT AS deleted, '2'::TEXT AS row_revision,
            '3'::TEXT AS version, CURRENT_TIMESTAMP AS created_at, 10.5::NUMERIC AS "1",
            10.500::NUMERIC AS "2", 10.505::NUMERIC AS "3", NULL::NUMERIC AS "4", 1.0::NUMERIC AS "5""#)
            .fetch_one(&pool).await.unwrap();
        let columns = vec![
            column("1", FieldType::Money, Some("EUR")),
            column("2", FieldType::Money, Some("EUR")),
            column("3", FieldType::Money, Some("EUR")),
            column("4", FieldType::Money, Some("EUR")),
            column("5", FieldType::Numeric, None),
        ];
        let values = source_row_strings(&row, &columns, &[]).unwrap();
        assert_eq!(values.get("1").unwrap(), "10.50");
        assert_eq!(values.get("2").unwrap(), "10.50");
        assert_eq!(values.get("3").unwrap(), "10.505");
        assert_eq!(values.get("4").unwrap(), "");
        assert_eq!(values.get("5").unwrap(), "1.0");
        assert!(source_row_strings(&row, &[column("1", FieldType::Money, None)], &[]).is_err());
        pool.close().await;
    }

    #[tokio::test]
    async fn row_json_numbers_reach_serde_as_exact_strings() {
        let pool = active_pool().await;
        let expression = crate::catalog::shared::table_source::exact_row_json(
            r#"'{"amount":9007199254740993.01,"zero":0,"absent":null,"nested":{"value":2}}'::JSONB"#,
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT {expression} AS data")))
            .fetch_one(&pool)
            .await
            .unwrap();
        let value: serde_json::Value = row.try_get("data").unwrap();
        assert_eq!(value["amount"], "9007199254740993.01");
        assert_eq!(value["zero"], "0");
        assert!(value["absent"].is_null());
        assert!(value["nested"].is_object());
        pool.close().await;
    }
}
