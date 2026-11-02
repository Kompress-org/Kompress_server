//! Moves one money column between a fixed currency and a currency per row.

use common::alias::canonical_alias;
use common::field_type::FieldType;
use common::proto::komp_ac::table_definition::{
    RowCurrencyDefinition, SetMoneyColumnCurrencyRequest, TableDefinitionResponse,
};
use sqlx::{Postgres, Row, Transaction};
use tonic::{Code, Status};

use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::money::normalize_currency_code;
use crate::column_types::row_currency::{
    FillRule, RowCurrency, linked_table_of, resolve_source_column,
};
use crate::db::DatabaseContext;
use crate::table_definition::models::{ColumnDeclaration, DEFAULT_CURRENCY_COLUMN};
use crate::table_validation::config::{default_field_validation, serialize_field_validation};

pub async fn set_money_column_currency(
    db_pool: &DatabaseContext,
    request: SetMoneyColumnCurrencyRequest,
) -> Result<TableDefinitionResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let response = execute(&mut tx, request).await?;
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(response)
}

struct Target {
    table_id: i64,
    relation: String,
    table_name: String,
    schema_name: String,
    mappings: Vec<TableColumnMapping>,
    money: TableColumnMapping,
}

async fn execute(
    tx: &mut Transaction<'_, Postgres>,
    request: SetMoneyColumnCurrencyRequest,
) -> Result<TableDefinitionResponse, Status> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    let table_id = resolved.table_definition_id;
    let table_kind = sqlx::query_as::<_, (crate::table_definition::managed_table::ManagedTableKind,)>(
        "SELECT table_kind FROM table_definitions WHERE id = $1 FOR UPDATE",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .0;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    crate::catalog::shared::features::CatalogFeatures::new(
        table_kind,
        &source.relation,
        source.storage.as_ref(),
    )
    .require(common::proto::komp_ac::table_definition::CatalogFeature::AddColumns)?;
    let accounting = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_accounting_definitions WHERE table_definition_id = $1)",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if accounting {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-row-currency-switch-accounting",
        ));
    }

    let mappings = load_table_column_mappings(&mut **tx, table_id, &[])
        .await
        .map_err(crate::error::internal)?;
    let money = mappings
        .iter()
        .find(|mapping| canonical_alias(&mapping.display_name) == canonical_alias(&request.column))
        .filter(|mapping| mapping.field_type.is_money())
        .cloned()
        .ok_or_else(|| {
            crate::i18n::status(Code::InvalidArgument, "server-row-currency-not-money")
        })?;
    let target = Target {
        table_id,
        relation: source.physical_relation(),
        table_name: resolved.table_name.clone(),
        schema_name: resolved.schema_name.clone(),
        mappings,
        money,
    };
    let sql = match &request.row_currency {
        Some(definition) => to_per_row(tx, &target, definition).await?,
        None => to_fixed(tx, &target, &request.fixed_currency).await?,
    };
    crate::search::enqueue_table_search_reindex(tx, &target.schema_name, &target.table_name)
        .await
        .map_err(crate::error::internal)?;
    Ok(TableDefinitionResponse { success: true, sql })
}

async fn to_per_row(
    tx: &mut Transaction<'_, Postgres>,
    target: &Target,
    definition: &RowCurrencyDefinition,
) -> Result<String, Status> {
    let money = &target.money;
    let Some(fixed) = money.currency.clone() else {
        return Err(crate::i18n::status_args(
            Code::InvalidArgument,
            "server-row-currency-or-fixed",
            &[("v0", money.display_name.clone())],
        ));
    };
    let name = match definition.column.trim() {
        "" => DEFAULT_CURRENCY_COLUMN,
        chosen => chosen,
    };
    let amount = quote_identifier(&money.physical_name);
    let existing = target
        .mappings
        .iter()
        .find(|mapping| canonical_alias(&mapping.display_name) == canonical_alias(name));
    let mut sql = String::new();
    let (currency_column, rows_filter) = match existing {
        Some(existing) if existing.field_type == FieldType::Currency => {
            // Sharing a column: an amount may not silently change its currency.
            let quoted = quote_identifier(&existing.physical_name);
            let conflicting = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (SELECT 1 FROM {} WHERE {amount} IS NOT NULL AND {quoted} IS DISTINCT FROM $1 AND {quoted} IS NOT NULL)",
                target.relation
            )))
            .bind(&fixed)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if conflicting {
                return Err(crate::i18n::status_args(
                    Code::FailedPrecondition,
                    "server-row-currency-switch-mixed",
                    &[("v0", money.display_name.clone()), ("v1", fixed.clone())],
                ));
            }
            (
                existing.physical_name.clone(),
                format!("{amount} IS NOT NULL AND {quoted} IS NULL"),
            )
        }
        Some(_) => {
            return Err(crate::i18n::status_args(
                Code::AlreadyExists,
                "server-template-24c7de2a7783",
                &[("v0", name.to_string()), ("v1", target.table_name.clone())],
            ));
        }
        None => {
            let physical = add_currency_column(tx, target, name, definition, &mut sql).await?;
            (physical, "TRUE".to_string())
        }
    };
    let update = format!(
        "UPDATE {} SET {} = $1 WHERE {rows_filter}",
        target.relation,
        quote_identifier(&currency_column),
    );
    sqlx::query(sqlx::AssertSqlSafe(update.as_str()))
        .bind(&fixed)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query(
        "UPDATE table_definition_columns SET currency = NULL, currency_column = $2 WHERE id = $1",
    )
    .bind(money.id)
    .bind(&currency_column)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    update_stored_columns(tx, target.table_id, |columns| {
        if let Some(column) = columns.iter_mut().find(|column| column.name == money.display_name) {
            column.currency = String::new();
        }
    })
    .await?;
    sql.push_str(&update);
    Ok(sql)
}

/// Creates the currency column and records it, returning its physical name.
async fn add_currency_column(
    tx: &mut Transaction<'_, Postgres>,
    target: &Target,
    name: &str,
    definition: &RowCurrencyDefinition,
    sql: &mut String,
) -> Result<String, Status> {
    let display_name =
        crate::table_definition::operations::post_table_definition::validate_column_alias(name)?;
    let mut fill = FillRule::from_definition(definition)?;
    if let Some(source) = fill.source_mut() {
        let link = target
            .mappings
            .iter()
            .find(|mapping| {
                canonical_alias(&mapping.display_name) == canonical_alias(&source.link_column)
            })
            .ok_or_else(|| {
                crate::i18n::status_args(
                    Code::InvalidArgument,
                    "server-row-currency-source",
                    &[("v0", source.link_column.clone())],
                )
            })?;
        let linked_table = linked_table_of(&mut **tx, target.table_id, &link.physical_name).await?;
        source.source_column =
            resolve_source_column(&mut **tx, linked_table, &source.source_column).await?;
        source.link_column = link.physical_name.clone();
    }
    let row_currency = RowCurrency::Currency { fill };
    let stored = row_currency.stored();

    let row = sqlx::query(
        r#"SELECT COALESCE(MAX(ordinal), 0)::INTEGER AS ordinal,
                  COALESCE(MAX(CASE WHEN physical_name ~ '^[0-9]+$' THEN physical_name::BIGINT END), 0)::BIGINT AS physical
           FROM table_definition_columns
           WHERE table_definition_id = $1"#,
    )
    .bind(target.table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let ordinal: i32 = row.try_get("ordinal").map_err(crate::error::internal)?;
    let physical_number: i64 = row.try_get("physical").map_err(crate::error::internal)?;
    let physical_name = (physical_number + 1).to_string();

    let alter = format!(
        "ALTER TABLE {} ADD COLUMN {} TEXT;\n",
        target.relation,
        quote_identifier(&physical_name),
    );
    sqlx::query(sqlx::AssertSqlSafe(alter.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sql.push_str(&alter);

    sqlx::query(
        r#"INSERT INTO table_definition_columns (
               table_definition_id, ordinal, physical_name, display_name, canonical_display_name,
               field_type, rounding, currency_fill, currency_source_link, currency_source_column
           ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"#,
    )
    .bind(target.table_id)
    .bind(ordinal + 1)
    .bind(&physical_name)
    .bind(&display_name)
    .bind(canonical_alias(&display_name))
    .bind(FieldType::Currency.to_string())
    .bind(common::proto::komp_ac::table_definition::MoneyRounding::None.as_storage_str())
    .bind(stored.fill)
    .bind(stored.source_link)
    .bind(stored.source_column)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;

    let validation =
        default_field_validation(physical_name.clone(), &FieldType::Currency, false);
    sqlx::query(
        r#"INSERT INTO table_validation_rules (table_def_id, data_key, config)
           VALUES ($1, $2, $3)
           ON CONFLICT (table_def_id, data_key) DO NOTHING"#,
    )
    .bind(target.table_id)
    .bind(&physical_name)
    .bind(serialize_field_validation(&validation)?)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;

    update_stored_columns(tx, target.table_id, |columns| {
        columns.push(ColumnDeclaration::new(display_name.clone(), FieldType::Currency));
    })
    .await?;
    Ok(physical_name)
}

async fn to_fixed(
    tx: &mut Transaction<'_, Postgres>,
    target: &Target,
    requested: &str,
) -> Result<String, Status> {
    let money = &target.money;
    let Some(currency_column) = money.row_currency.currency_column() else {
        return Err(crate::i18n::status_args(
            Code::InvalidArgument,
            "server-row-currency-or-fixed",
            &[("v0", money.display_name.clone())],
        ));
    };
    let requested = match requested.trim() {
        "" => None,
        code => Some(normalize_currency_code(code)?),
    };
    let held = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT {}::TEXT FROM {} WHERE {} IS NOT NULL",
        quote_identifier(currency_column),
        target.relation,
        quote_identifier(&money.physical_name),
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let single = match held.as_slice() {
        [] => None,
        [Some(code)] => Some(code.clone()),
        _ => {
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-row-currency-switch-mixed",
                &[
                    ("v0", money.display_name.clone()),
                    ("v1", requested.clone().unwrap_or_default()),
                ],
            ));
        }
    };
    if let (Some(single), Some(requested)) = (&single, &requested)
        && single != requested
    {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-row-currency-switch-mixed",
            &[("v0", money.display_name.clone()), ("v1", requested.clone())],
        ));
    }
    let default_currency = sqlx::query_scalar::<_, Option<String>>(
        "SELECT COALESCE(definition.default_currency, profile.accounting_currency)
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.id = $1",
    )
    .bind(target.table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let currency = super::post_table_definition::resolve_money_currency(
        requested.or(single).as_deref(),
        default_currency.as_deref(),
        &money.display_name,
    )?;
    sqlx::query(
        "UPDATE table_definition_columns SET currency = $2, currency_column = NULL WHERE id = $1",
    )
    .bind(money.id)
    .bind(&currency)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    update_stored_columns(tx, target.table_id, |columns| {
        if let Some(column) = columns.iter_mut().find(|column| column.name == money.display_name) {
            column.currency = currency.clone();
        }
    })
    .await?;

    // The currency column goes with its last amount.
    let shared = target.mappings.iter().any(|mapping| {
        mapping.id != money.id && mapping.row_currency.currency_column() == Some(currency_column)
    });
    if shared {
        return Ok(String::new());
    }
    let Some(column) = target
        .mappings
        .iter()
        .find(|mapping| mapping.physical_name == currency_column)
    else {
        return Ok(String::new());
    };
    let drop = format!(
        "ALTER TABLE {} DROP COLUMN {}",
        target.relation,
        quote_identifier(currency_column),
    );
    sqlx::query(sqlx::AssertSqlSafe(drop.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2")
        .bind(target.table_id)
        .bind(currency_column)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM table_definition_columns WHERE id = $1")
        .bind(column.id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query(
        "UPDATE table_definitions SET row_display_columns = array_remove(row_display_columns, $2) WHERE id = $1",
    )
    .bind(target.table_id)
    .bind(&column.display_name)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    update_stored_columns(tx, target.table_id, |columns| {
        columns.retain(|stored| stored.name != column.display_name);
    })
    .await?;
    Ok(drop)
}

async fn update_stored_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    change: impl FnOnce(&mut Vec<ColumnDeclaration>),
) -> Result<(), Status> {
    let stored = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT columns FROM table_definitions WHERE id = $1",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut columns: Vec<ColumnDeclaration> =
        serde_json::from_value(stored).map_err(crate::error::internal)?;
    change(&mut columns);
    sqlx::query("UPDATE table_definitions SET columns = $2 WHERE id = $1")
        .bind(table_id)
        .bind(serde_json::to_value(&columns).map_err(crate::error::internal)?)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}
