//! Carry closing account balances from one accounting period into the next.
//!
//! Consecutive periods in one profile carry by identical account path until an
//! explicit mapping is configured. Periods in different profiles always use
//! explicit mappings. Preview and period closing share the same calculations
//! so a balance reported as uncovered cannot be silently omitted at close.

use super::PeriodStatus;
use common::proto::komp_ac::accounting::{
    GenerateAccountingTransferRequest, GenerateAccountingTransferResponse,
    ListOpeningBalanceAccountsRequest, ListOpeningBalanceAccountsResponse,
    MapOpeningBalanceAccountRequest, OpeningBalanceAccountMapping, OpeningBalanceStatus,
    UnmapOpeningBalanceAccountRequest, UnmapOpeningBalanceAccountResponse, UnmappedSourceBalance,
    UnmappedSourceDenominationBalance,
};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use crate::column_types::money::{IsoMoney, money_from_decimal, add_money, subtract_money};
use crate::column_types::stored_money::{read_money_pair, read_money_in_currency, read_optional_money_pair};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use tonic::Status;
use uuid::Uuid;

use crate::modules::accounting::relations::{AccountingRelations, resolve_accounting_relations_for_schema_id};
use crate::modules::accounting::AccountPath;
use crate::column_types::money::{parse_decimal_exact, require_iso_currency_code};
use crate::steel::execution;
use crate::modules::accounting::schema::{
    TRANSFER_SOURCE_ACCOUNT_COLUMN, TRANSFER_SOURCE_BOOK_BALANCE_COLUMN,
    TRANSFER_SOURCE_BOOK_CURRENCY_COLUMN, TRANSFER_SOURCE_DENOMINATION_CURRENCY_COLUMN,
    TRANSFER_SOURCE_DENOMINATION_QUANTITY_COLUMN, TRANSFER_SOURCE_PERIOD_COLUMN,
    TRANSFER_TARGET_ACCOUNT_COLUMN, TRANSFER_TARGET_BOOK_BALANCE_COLUMN,
    TRANSFER_TARGET_BOOK_CURRENCY_COLUMN, TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN,
    TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN, TRANSFER_TARGET_PERIOD_COLUMN,
};

#[derive(Clone)]
struct PeriodContext {
    id: i64,
    schema_id: i64,
    start: Date,
    end: Date,
    status: PeriodStatus,
    previous_period_id: Option<i64>,
    profile_name: String,
    currency: String,
    denomination_balances_frozen: bool,
}

enum OpeningCarry {
    None,
    SamePath,
    Mapped(Vec<(Vec<String>, Vec<String>)>),
    Materialized(TransferOpenings),
}

#[derive(Clone, Debug)]
pub(super) struct ClosedBalanceRow {
    pub(super) account_segments: Vec<String>,
    pub(super) balance: IsoMoney,
}

type DenominationBalanceKey = (Vec<String>, String);
#[derive(Clone, Debug)]
pub(super) struct ClosedDenominationBalanceRow {
    pub(super) account_segments: Vec<String>,
    pub(super) balance: IsoMoney,
}


#[derive(Clone, sqlx::FromRow)]
struct AccountingTransferDefinition {
    table_definition_id: i64,
    schema_id: i64,
    profile_name: String,
    table_name: String,
    source_period_physical_column: String,
    source_account_physical_column: String,
    source_book_balance_physical_column: String,
    source_book_currency_physical_column: String,
    source_denomination_quantity_physical_column: String,
    source_denomination_currency_physical_column: String,
    target_period_physical_column: String,
    target_account_physical_column: String,
    target_book_balance_physical_column: String,
    target_book_currency_physical_column: String,
    target_denomination_quantity_physical_column: String,
    target_denomination_currency_physical_column: String,
}

#[derive(Clone)]
struct TransferRow {
    account_segments: Vec<String>,
    source_book_balance: IsoMoney,
    source_book_currency: String,
    source_denomination_quantity: Option<IsoMoney>,
    source_denomination_currency: Option<String>,
    target_period_id: i64,
    target_account_segments: Vec<String>,
    target_book_balance: IsoMoney,
    target_book_currency: String,
    target_denomination_quantity: Option<IsoMoney>,
    target_denomination_currency: Option<String>,
}

#[derive(sqlx::FromRow)]
struct TransferScript {
    id: i64,
    target_column: String,
    script: String,
}

pub(super) struct TransferOpenings {
    pub(super) book: Vec<ClosedBalanceRow>,
    pub(super) denomination: Vec<ClosedDenominationBalanceRow>,
}

struct StoredTransferRow {
    source_period_id: Option<i64>,
    source_account_segments: Option<String>,
    source_book_balance: Option<IsoMoney>,
    source_book_currency: Option<String>,
    source_denomination_quantity: Option<IsoMoney>,
    source_denomination_currency: Option<String>,
    target_period_id: Option<i64>,
    target_account_segments: Option<String>,
    target_book_balance: Option<IsoMoney>,
    target_book_currency: Option<String>,
    target_denomination_quantity: Option<IsoMoney>,
    target_denomination_currency: Option<String>,
}

pub async fn register_accounting_transfer_definition(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    physical_columns: &[String],
) -> Result<(), Status> {
    if physical_columns.len() != 12
        || physical_columns.iter().any(String::is_empty)
        || physical_columns.iter().collect::<BTreeSet<_>>().len() != physical_columns.len()
    {
        return Err(crate::error::internal(
            "Accounting transfer requires twelve distinct physical columns",
        ));
    }
    sqlx::query(
        r#"INSERT INTO table_accounting_transfer_definitions (
               schema_id, table_definition_id,
               source_period_physical_column, source_account_physical_column,
               source_book_balance_physical_column, source_book_currency_physical_column,
               source_denomination_quantity_physical_column,
               source_denomination_currency_physical_column,
               target_period_physical_column, target_account_physical_column,
               target_book_balance_physical_column, target_book_currency_physical_column,
               target_denomination_quantity_physical_column,
               target_denomination_currency_physical_column
           ) VALUES ((SELECT schema_id FROM table_definitions WHERE id = $1), $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)"#,
    )
    .bind(table_definition_id)
    .bind(&physical_columns[0])
    .bind(&physical_columns[1])
    .bind(&physical_columns[2])
    .bind(&physical_columns[3])
    .bind(&physical_columns[4])
    .bind(&physical_columns[5])
    .bind(&physical_columns[6])
    .bind(&physical_columns[7])
    .bind(&physical_columns[8])
    .bind(&physical_columns[9])
    .bind(&physical_columns[10])
    .bind(&physical_columns[11])
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to save accounting transfer definition: {error}"
        ))
    })?;
    Ok(())
}

pub async fn clone_accounting_transfer_definitions(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &std::collections::HashMap<i64, i64>,
) -> Result<(), Status> {
    for (source_id, target_id) in table_id_map {
        let columns = sqlx::query_scalar::<_, Vec<String>>(
            r#"SELECT ARRAY[
                   source_period_physical_column, source_account_physical_column,
                   source_book_balance_physical_column, source_book_currency_physical_column,
                   source_denomination_quantity_physical_column,
                   source_denomination_currency_physical_column,
                   target_period_physical_column, target_account_physical_column,
                   target_book_balance_physical_column, target_book_currency_physical_column,
                   target_denomination_quantity_physical_column,
                   target_denomination_currency_physical_column
               ]
               FROM table_accounting_transfer_definitions
               WHERE table_definition_id = $1"#,
        )
        .bind(*source_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to load copied accounting transfer definition: {error}"
            ))
        })?;
        if let Some(columns) = columns {
            register_accounting_transfer_definition(tx, *target_id, &columns).await?;
        }
    }
    Ok(())
}

pub async fn map_opening_balance_account(
    db_pool: &PgPool,
    request: MapOpeningBalanceAccountRequest,
    created_by_user_id: Uuid,
) -> Result<OpeningBalanceAccountMapping, Status> {
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let source_segments = parsed_segments(&request.source_account, "source account")?;
    let target_segments = parsed_segments(&request.target_account, "target account")?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target = load_period_context(&mut tx, request.target_period_id).await?;
    super::lifecycle::lock_schema_periods_shared(&mut tx, target.schema_id).await?;
    let target = load_period_context(&mut tx, target.id).await?;
    super::lifecycle::ensure_profile_unapproved(&mut tx, target.schema_id, "changed").await?;
    lock_opening_balance_mappings(&mut tx, target.id).await?;
    super::closing::ensure_openings_mutable(&mut tx, target.id).await?;
    ensure_target_is_mutable(&target)?;
    let source_period_id = target.previous_period_id.ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-f9ac254b6e64")
    })?;
    let source = load_period_context(&mut tx, source_period_id).await?;
    if source.currency != target.currency {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-c3a60a15ca82", &[("v0", format!("{}", source.currency)), ("v1", format!("{}", target.currency))]));
    }
    let source_denomination =
        account_denomination_currency(&mut tx, &source, &source_segments).await?;
    let target_denomination =
        account_denomination_currency(&mut tx, &target, &target_segments).await?;
    ensure_matching_denomination_currency(
        &source_segments,
        &source_denomination,
        &target_segments,
        &target_denomination,
    )?;

    crate::modules::accounting::transfer_policy::require_carry(
        &mut tx, target.schema_id, &source.profile_name, &target.profile_name, &source_segments, &target_segments,
    ).await?;

    let existing_target = sqlx::query_as::<_, (Vec<String>, Vec<String>)>(
        r#"SELECT source_account_segments, target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND target_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(&target_segments)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    if let Some((existing_source, _)) = existing_target {
        if existing_source != source_segments {
            return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-9152890fc272"));
        }
        tx.commit().await.map_err(internal_commit)?;
        return load_mapping(db_pool, target.id, &target_segments).await;
    }
    let existing_source = sqlx::query_scalar::<_, Vec<String>>(
        r#"SELECT target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND source_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(&source_segments)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    if existing_source.is_some() {
        return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-2227020f196c"));
    }
    let existing_mappings = sqlx::query_as::<_, (Vec<String>, Vec<String>)>(
        r#"SELECT source_account_segments, target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1"#,
    )
    .bind(target.id)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    if existing_mappings
        .iter()
        .any(|(existing_source, _)| paths_overlap(existing_source, &source_segments))
    {
        return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-70aafc92bb52"));
    }
    if existing_mappings
        .iter()
        .any(|(_, existing_target)| paths_overlap(existing_target, &target_segments))
    {
        return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-e3c670144ae9"));
    }

    sqlx::query(
        r#"INSERT INTO accounting_period_account_mappings (
               target_period_id, source_account_segments, target_account_segments,
               created_by_user_id, schema_id
           ) VALUES ($1, $2, $3, $4, $5)"#,
    )
    .bind(target.id)
    .bind(&source_segments)
    .bind(&target_segments)
    .bind(created_by_user_id)
    .bind(target.schema_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to create account mapping: {error}")))?;
    tx.commit().await.map_err(internal_commit)?;
    load_mapping(db_pool, target.id, &target_segments).await
}

pub async fn unmap_opening_balance_account(
    db_pool: &PgPool,
    request: UnmapOpeningBalanceAccountRequest,
) -> Result<UnmapOpeningBalanceAccountResponse, Status> {
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let target_segments = parsed_segments(&request.target_account, "target account")?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target = load_period_context(&mut tx, request.target_period_id).await?;
    super::lifecycle::lock_schema_periods_shared(&mut tx, target.schema_id).await?;
    let target = load_period_context(&mut tx, target.id).await?;
    super::lifecycle::ensure_profile_unapproved(&mut tx, target.schema_id, "changed").await?;
    lock_opening_balance_mappings(&mut tx, target.id).await?;
    super::closing::ensure_openings_mutable(&mut tx, target.id).await?;
    ensure_target_is_mutable(&target)?;
    let result = sqlx::query(
        r#"DELETE FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND target_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(&target_segments)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to remove account mapping: {error}")))?;
    tx.commit().await.map_err(internal_commit)?;
    Ok(UnmapOpeningBalanceAccountResponse {
        removed: result.rows_affected() == 1,
    })
}

pub async fn list_opening_balance_accounts(
    db_pool: &PgPool,
    request: ListOpeningBalanceAccountsRequest,
) -> Result<ListOpeningBalanceAccountsResponse, Status> {
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target_id = super::closing::opening_period_id(&mut tx, request.target_period_id).await?;
    let target = load_period_context(&mut tx, target_id).await?;
    let rows = sqlx::query_scalar::<_, Vec<String>>(
        r#"SELECT target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1
           ORDER BY target_account_segments"#,
    )
    .bind(target.id)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal_mapping_read)?;
    let (unmapped_source_balances, unmapped_source_denomination_balances) =
        load_unmapped_source_balances(&mut tx, &target).await?;
    tx.commit().await.map_err(internal_commit)?;

    let mut mappings = Vec::with_capacity(rows.len());
    for target_segments in rows {
        mappings.push(load_mapping(db_pool, target.id, &target_segments).await?);
    }
    Ok(ListOpeningBalanceAccountsResponse {
        mappings,
        unmapped_source_balances,
        unmapped_source_denomination_balances,
    })
}

pub async fn generate_accounting_transfer(
    db_pool: &PgPool,
    request: GenerateAccountingTransferRequest,
) -> Result<GenerateAccountingTransferResponse, Status> {
    validate_period_id(request.source_period_id)?;
    validate_period_id(request.target_period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    if request.profile_name.is_empty() || request.table_name.is_empty() {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-350fff861178"));
    }
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to make accounting transfer transaction serializable: {error}"
            ))
        })?;
    let definition = load_accounting_transfer_definition(
        &mut tx,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    super::closing::require_annual(&mut tx, request.source_period_id).await?;
    let source = load_period_context(&mut tx, request.source_period_id).await?;
    let target = load_period_context(&mut tx, request.target_period_id).await?;
    if source.status != PeriodStatus::Closed {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-86db1a614ecd", &[("v0", format!("{}", source.id))]));
    }
    super::lifecycle::lock_schema_periods_shared(&mut tx, target.schema_id).await?;
    let target = load_period_context(&mut tx, target.id).await?;
    super::lifecycle::ensure_profile_unapproved(&mut tx, target.schema_id, "changed").await?;
    lock_opening_balance_mappings(&mut tx, target.id).await?;
    super::closing::ensure_openings_mutable(&mut tx, target.id).await?;
    ensure_target_is_mutable(&target)?;
    if target.previous_period_id != Some(source.id) {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-3ae87a6b9d4a", &[("v0", format!("{}", target.id)), ("v1", format!("{}", source.id))]));
    }
    if definition.schema_id != target.schema_id {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-e36cdbc5e8db", &[("v0", format!("{}", request.profile_name)), ("v1", format!("{}", request.table_name)), ("v2", format!("{}", definition.profile_name)), ("v3", format!("{}", target.id)), ("v4", format!("{}", target.profile_name))]));
    }
    if source.currency != target.currency {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-959f2c5253b0"));
    }
    let mut rows = load_transfer_rows(&mut tx, &source).await?;
    for row in &mut rows {
        row.target_period_id = target.id;
        row.target_account_segments = row.account_segments.clone();
        row.target_book_balance = row.source_book_balance;
        row.target_book_currency = target.currency.clone();
        row.target_denomination_quantity = row.source_denomination_quantity;
        row.target_denomination_currency = row.source_denomination_currency.clone();
    }
    ensure_transfer_not_materialized(&mut tx, &definition, source.id, target.id).await?;
    insert_transfer_rows(&mut tx, &definition, &source, &mut rows).await?;
    tx.commit().await.map_err(internal_commit)?;
    Ok(GenerateAccountingTransferResponse {
        table_definition_id: definition.table_definition_id,
        generated_row_count: i64::try_from(rows.len())
            .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-756c95e609c5"))?,
    })
}

async fn load_accounting_transfer_definition(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
) -> Result<AccountingTransferDefinition, Status> {
    sqlx::query_as::<_, AccountingTransferDefinition>(
        r#"SELECT definition.id AS table_definition_id,
                  definition.schema_id, profile.name AS profile_name,
                  definition.table_name,
                  transfer.source_period_physical_column,
                  transfer.source_account_physical_column,
                  transfer.source_book_balance_physical_column,
                  transfer.source_book_currency_physical_column,
                  transfer.source_denomination_quantity_physical_column,
                  transfer.source_denomination_currency_physical_column,
                  transfer.target_period_physical_column,
                  transfer.target_account_physical_column,
                  transfer.target_book_balance_physical_column,
                  transfer.target_book_currency_physical_column,
                  transfer.target_denomination_quantity_physical_column,
                  transfer.target_denomination_currency_physical_column
           FROM table_accounting_transfer_definitions transfer
           JOIN table_definitions definition
             ON definition.id = transfer.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load accounting transfer definition: {error}"
        ))
    })?
    .ok_or_else(|| {
        crate::i18n::status_args(tonic::Code::NotFound, "server-template-11f53b0d0352", &[("v0", format!("{}", profile_name)), ("v1", format!("{}", table_name))])
    })
}

async fn load_transfer_rows(
    tx: &mut Transaction<'_, Postgres>,
    source: &PeriodContext,
) -> Result<Vec<TransferRow>, Status> {
    let closed_book_rows = load_closed_balance_rows(tx, source).await?;
    let mut aggregates = BTreeMap::new();
    for ClosedBalanceRow { account_segments: segments, balance } in closed_book_rows {
        aggregates.insert(segments, balance);
    }
    let direct_books = direct_account_balances(&aggregates)?;
    let denominations = load_closed_denomination_balance_rows(tx, source).await?;
    let mut denomination_by_path = BTreeMap::<Vec<String>, (String, IsoMoney)>::new();
    for ClosedDenominationBalanceRow { account_segments: segments, balance: quantity } in denominations {
        let currency = quantity.currency().iso_alpha_code.to_string();
        if denomination_by_path
            .insert(segments.clone(), (currency, quantity))
            .is_some()
        {
            return Err(crate::error::data_loss(format!(
                "Source period {} contains multiple denomination rows for account {:?}",
                source.id, segments
            )));
        }
    }
    let paths = direct_books
        .keys()
        .chain(denomination_by_path.keys())
        .cloned()
        .collect::<BTreeSet<_>>();
    let zero = zero_money(&source.currency)?;
    Ok(paths
        .into_iter()
        .map(|account_segments| {
            let denomination = denomination_by_path.get(&account_segments);
            TransferRow {
                source_book_balance: direct_books
                    .get(&account_segments)
                    .copied()
                    .unwrap_or(zero),
                source_book_currency: source.currency.clone(),
                source_denomination_quantity: denomination.map(|(_, quantity)| *quantity),
                source_denomination_currency: denomination
                    .map(|(currency, _)| currency.clone()),
                target_period_id: 0,
                target_account_segments: account_segments.clone(),
                target_book_balance: zero,
                target_book_currency: source.currency.clone(),
                target_denomination_quantity: None,
                target_denomination_currency: None,
                account_segments,
            }
        })
        .collect())
}

async fn ensure_transfer_not_materialized(
    tx: &mut Transaction<'_, Postgres>,
    definition: &AccountingTransferDefinition,
    source_period_id: i64,
    target_period_id: i64,
) -> Result<(), Status> {
    let table = qualified_transfer_table(definition);
    let exists = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        r#"SELECT EXISTS (
               SELECT 1 FROM {table}
               WHERE {source_period} = $1 AND deleted = FALSE
           )"#,
        source_period = quote_identifier(&definition.source_period_physical_column),
    )))
    .bind(source_period_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to inspect accounting transfer rows: {error}"))
    })?;
    if exists {
        Err(crate::i18n::status_args(tonic::Code::AlreadyExists, "server-template-260620fa8c87", &[("v0", format!("{}", source_period_id)), ("v1", format!("{}", target_period_id)), ("v2", format!("{}", definition.profile_name)), ("v3", format!("{}", definition.table_name))]))
    } else {
        Ok(())
    }
}

async fn insert_transfer_rows(
    tx: &mut Transaction<'_, Postgres>,
    definition: &AccountingTransferDefinition,
    source: &PeriodContext,
    rows: &mut [TransferRow],
) -> Result<(), Status> {
    let table = qualified_transfer_table(definition);
    let scripts = sqlx::query_as::<_, TransferScript>(
        r#"SELECT script.id, target_column.physical_name AS target_column, script.script
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1
           ORDER BY script.id"#,
    )
    .bind(definition.table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load accounting transfer scripts: {error}"))
    })?;
    if let Some(script) = scripts
        .iter()
        .find(|script| is_transfer_source_column(transfer_column_role(definition, &script.target_column).unwrap_or_default()))
    {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-0453b78f9ad5", &[("v0", format!("{}", script.target_column))]));
    }

    let insert_sql = format!(
        r#"INSERT INTO {table} (
               {source_period}, {source_account}, {source_book_balance},
               {source_book_currency}, {source_denomination_quantity},
               {source_denomination_currency}, {target_period}, {target_account},
               {target_book_balance}, {target_book_currency},
               {target_denomination_quantity}, {target_denomination_currency}
           ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
           RETURNING id"#,
        source_period = quote_identifier(&definition.source_period_physical_column),
        source_account = quote_identifier(&definition.source_account_physical_column),
        source_book_balance = quote_identifier(&definition.source_book_balance_physical_column),
        source_book_currency = quote_identifier(&definition.source_book_currency_physical_column),
        source_denomination_quantity =
            quote_identifier(&definition.source_denomination_quantity_physical_column),
        source_denomination_currency =
            quote_identifier(&definition.source_denomination_currency_physical_column),
        target_period = quote_identifier(&definition.target_period_physical_column),
        target_account = quote_identifier(&definition.target_account_physical_column),
        target_book_balance = quote_identifier(&definition.target_book_balance_physical_column),
        target_book_currency = quote_identifier(&definition.target_book_currency_physical_column),
        target_denomination_quantity =
            quote_identifier(&definition.target_denomination_quantity_physical_column),
        target_denomination_currency =
            quote_identifier(&definition.target_denomination_currency_physical_column),
    );

    let policy = crate::modules::accounting::transfer_policy::CarryPolicy::load(
        tx, definition.schema_id, Some(&source.profile_name), &definition.profile_name,
    ).await?;
    for row in rows {
        let target_period_id = row.target_period_id;
        let mut values = transfer_row_values(definition, source.id, row)?;
        let mut ledger_effects = Vec::new();
        for script in scripts
            .iter()
            .filter(|script| is_transfer_target_column(transfer_column_role(definition, &script.target_column).unwrap_or_default()))
        {
            let mut row_money_currencies = HashMap::from([
                (definition.source_book_balance_physical_column.clone(), row.source_book_currency.clone()),
                (definition.target_book_balance_physical_column.clone(), row.target_book_currency.clone()),
            ]);
            for (column, currency) in [
                (&definition.source_denomination_quantity_physical_column, &row.source_denomination_currency),
                (&definition.target_denomination_quantity_physical_column, &row.target_denomination_currency),
            ] {
                if let Some(currency) = currency { row_money_currencies.insert(column.clone(), currency.clone()); }
            }
            let context = crate::steel::snapshot::prepare_script_context(
                tx,
                script.id,
                &definition.profile_name,
                &definition.table_name,
                None,
                &values,
                &HashMap::new(),
                &row_money_currencies,
            )
            .await?;
            let result = execution::execute_script_with_reused_engine(
                script.script.clone(),
                "STRINGS",
                context,
            )
            .await
            .map_err(|error| {
                crate::i18n::status_args(tonic::Code::InvalidArgument, "server-template-03b013364b9b", &[("v0", format!("{}", script.target_column)), ("detail1", format!("{}", error))])
            })?;
            let (mut output, effects) = result.into_strings_and_ledger_effects();
            let output = output
                .pop()
                .ok_or_else(|| crate::error::internal("Accounting transfer script returned no value"))?;
            apply_transfer_script_output(row, transfer_column_role(definition, &script.target_column).ok_or_else(|| crate::error::internal("Unknown transfer script target"))?, &output)?;
            values.insert(script.target_column.clone(), output);
            ledger_effects.push((script.id, effects));
        }

        let source_account = serde_json::to_string(&row.account_segments).map_err(|error| {
            crate::error::internal(format!(
                "Failed to serialize accounting transfer source account: {error}"
            ))
        })?;
        let target_account =
            serde_json::to_string(&row.target_account_segments).map_err(|error| {
                crate::error::internal(format!(
                    "Failed to serialize accounting transfer target account: {error}"
                ))
            })?;
        validate_transfer_money(row)?;
        policy.require_mapping(&row.account_segments, &row.target_account_segments)?;
        if row.target_period_id != target_period_id {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-e09eadf13595"));
        }
        let inserted_id =
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert_sql.clone()))
            .bind(source.id)
            .bind(source_account)
            .bind(*row.source_book_balance.amount())
            .bind(row.source_book_balance.currency().iso_alpha_code)
            .bind(row.source_denomination_quantity.map(|money| *money.amount()))
            .bind(row.source_denomination_quantity.map(|money| money.currency().iso_alpha_code))
            .bind(row.target_period_id)
            .bind(target_account)
            .bind(*row.target_book_balance.amount())
            .bind(row.target_book_balance.currency().iso_alpha_code)
            .bind(row.target_denomination_quantity.map(|money| *money.amount()))
            .bind(row.target_denomination_quantity.map(|money| money.currency().iso_alpha_code))
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to materialize accounting transfer: {error}"))
            })?;
        for (script_id, effects) in ledger_effects {
            crate::quantity_ledger::reconcile_script_effects(
                tx,
                &definition.profile_name,
                definition.table_definition_id,
                inserted_id,
                script_id,
                &values,
                &effects.quantity,
            )
            .await?;
            crate::boolean_ledger::reconcile_script_effects(
                tx,
                &definition.profile_name,
                definition.table_definition_id,
                inserted_id,
                script_id,
                &values,
                &effects.boolean,
            )
            .await?;
        }
    }
    Ok(())
}

fn transfer_column_role(definition: &AccountingTransferDefinition, physical: &str) -> Option<&'static str> {
    [
        (definition.source_period_physical_column.as_str(), TRANSFER_SOURCE_PERIOD_COLUMN),
        (definition.source_account_physical_column.as_str(), TRANSFER_SOURCE_ACCOUNT_COLUMN),
        (definition.source_book_balance_physical_column.as_str(), TRANSFER_SOURCE_BOOK_BALANCE_COLUMN),
        (definition.source_book_currency_physical_column.as_str(), TRANSFER_SOURCE_BOOK_CURRENCY_COLUMN),
        (definition.source_denomination_quantity_physical_column.as_str(), TRANSFER_SOURCE_DENOMINATION_QUANTITY_COLUMN),
        (definition.source_denomination_currency_physical_column.as_str(), TRANSFER_SOURCE_DENOMINATION_CURRENCY_COLUMN),
        (definition.target_period_physical_column.as_str(), TRANSFER_TARGET_PERIOD_COLUMN),
        (definition.target_account_physical_column.as_str(), TRANSFER_TARGET_ACCOUNT_COLUMN),
        (definition.target_book_balance_physical_column.as_str(), TRANSFER_TARGET_BOOK_BALANCE_COLUMN),
        (definition.target_book_currency_physical_column.as_str(), TRANSFER_TARGET_BOOK_CURRENCY_COLUMN),
        (definition.target_denomination_quantity_physical_column.as_str(), TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN),
        (definition.target_denomination_currency_physical_column.as_str(), TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN),
    ].into_iter().find_map(|(column, role)| (column == physical).then_some(role))
}

fn validate_transfer_money(row: &TransferRow) -> Result<(), Status> {
    for (money, currency) in [
        (Some(row.source_book_balance), Some(row.source_book_currency.as_str())),
        (Some(row.target_book_balance), Some(row.target_book_currency.as_str())),
        (row.source_denomination_quantity, row.source_denomination_currency.as_deref()),
        (row.target_denomination_quantity, row.target_denomination_currency.as_deref()),
    ] {
        match (money, currency) {
            (None, None) => {}
            (Some(money), Some(currency)) if money.currency().iso_alpha_code == currency => {}
            _ => return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-3193b62917c5")),
        }
    }
    Ok(())
}

fn transfer_row_values(
    definition: &AccountingTransferDefinition,
    source_period_id: i64,
    row: &TransferRow,
) -> Result<crate::catalog::shared::row_data::PhysicalRow<String>, Status> {
    let source_account = serde_json::to_string(&row.account_segments)
        .map_err(|error| crate::error::internal(format!("Failed to serialize source account: {error}")))?;
    let target_account = serde_json::to_string(&row.target_account_segments)
        .map_err(|error| crate::error::internal(format!("Failed to serialize target account: {error}")))?;
    Ok(crate::catalog::shared::row_data::PhysicalRow::from_storage(HashMap::from([
        (definition.source_period_physical_column.clone(), source_period_id.to_string()),
        (definition.source_account_physical_column.clone(), source_account),
        (
            definition.source_book_balance_physical_column.clone(),
            row.source_book_balance.amount().normalize().to_string(),
        ),
        (
            definition.source_book_currency_physical_column.clone(),
            row.source_book_currency.clone(),
        ),
        (
            definition.source_denomination_quantity_physical_column.clone(),
            row.source_denomination_quantity
                .map(|value| value.amount().normalize().to_string())
                .unwrap_or_default(),
        ),
        (
            definition.source_denomination_currency_physical_column.clone(),
            row.source_denomination_currency.clone().unwrap_or_default(),
        ),
        (definition.target_period_physical_column.clone(), row.target_period_id.to_string()),
        (definition.target_account_physical_column.clone(), target_account),
        (
            definition.target_book_balance_physical_column.clone(),
            row.target_book_balance.amount().normalize().to_string(),
        ),
        (
            definition.target_book_currency_physical_column.clone(),
            row.target_book_currency.clone(),
        ),
        (
            definition.target_denomination_quantity_physical_column.clone(),
            row.target_denomination_quantity
                .map(|value| value.amount().normalize().to_string())
                .unwrap_or_default(),
        ),
        (
            definition.target_denomination_currency_physical_column.clone(),
            row.target_denomination_currency.clone().unwrap_or_default(),
        ),
    ])))
}

fn apply_transfer_script_output(
    row: &mut TransferRow,
    target_column: &str,
    output: &str,
) -> Result<(), Status> {
    match target_column {
        TRANSFER_TARGET_PERIOD_COLUMN => {
            row.target_period_id = output.parse().map_err(|_| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-7de44377ccdf")
            })?;
        }
        TRANSFER_TARGET_ACCOUNT_COLUMN => {
            row.target_account_segments =
                parse_transfer_account(Some(output), TRANSFER_TARGET_ACCOUNT_COLUMN)?;
        }
        TRANSFER_TARGET_BOOK_BALANCE_COLUMN => {
            row.target_book_balance = money_from_decimal(parse_decimal_exact(output).map_err(Status::invalid_argument)?, &row.target_book_currency)
                .map_err(Status::invalid_argument)?;
        }
        TRANSFER_TARGET_BOOK_CURRENCY_COLUMN => {
            require_iso_currency_code(output).map_err(Status::invalid_argument)?;
            if output != row.target_book_currency { return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-66199f3446a6")); }
            row.target_book_currency = output.to_string();
        }
        TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN => {
            row.target_denomination_quantity = if output.is_empty() {
                None
            } else {
                Some(money_from_decimal(parse_decimal_exact(output).map_err(Status::invalid_argument)?,
                    row.target_denomination_currency.as_deref().ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-97a490ff7790"))?)
                    .map_err(Status::invalid_argument)?)
            };
        }
        TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN => {
            row.target_denomination_currency = if output.is_empty() {
                None
            } else {
                require_iso_currency_code(output).map_err(Status::invalid_argument)?;
                if row.target_denomination_quantity.is_some() && row.target_denomination_currency.as_deref() != Some(output) {
                    return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-66199f3446a6"));
                }
                Some(output.to_string())
            };
        }
        _ => {}
    }
    Ok(())
}

fn is_transfer_source_column(column: &str) -> bool {
    matches!(
        column,
        TRANSFER_SOURCE_PERIOD_COLUMN
            | TRANSFER_SOURCE_ACCOUNT_COLUMN
            | TRANSFER_SOURCE_BOOK_BALANCE_COLUMN
            | TRANSFER_SOURCE_BOOK_CURRENCY_COLUMN
            | TRANSFER_SOURCE_DENOMINATION_QUANTITY_COLUMN
            | TRANSFER_SOURCE_DENOMINATION_CURRENCY_COLUMN
    )
}

fn is_transfer_target_column(column: &str) -> bool {
    matches!(
        column,
        TRANSFER_TARGET_PERIOD_COLUMN
            | TRANSFER_TARGET_ACCOUNT_COLUMN
            | TRANSFER_TARGET_BOOK_BALANCE_COLUMN
            | TRANSFER_TARGET_BOOK_CURRENCY_COLUMN
            | TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN
            | TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN
    )
}

fn qualified_transfer_table(definition: &AccountingTransferDefinition) -> String {
    format!(
        "{}.{}",
        quote_identifier(&definition.profile_name),
        quote_identifier(&definition.table_name)
    )
}

/// Predecessor accounts whose balance no mapping carries forward.
///
/// Only meaningful once the target period carries balances by explicit mapping.
/// While it still inherits by account path every predecessor balance arrives on
/// its own, so nothing can be left behind and the list is empty.
async fn load_unmapped_source_balances(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
) -> Result<
    (
        Vec<UnmappedSourceBalance>,
        Vec<UnmappedSourceDenominationBalance>,
    ),
    Status,
> {
    let Some(source_period_id) = target.previous_period_id else {
        return Ok((Vec::new(), Vec::new()));
    };
    let source = load_period_context(tx, source_period_id).await?;
    if !uses_explicit_mappings(tx, target.id, target.schema_id, source.schema_id).await? {
        return Ok((Vec::new(), Vec::new()));
    }
    let mapped_sources = sqlx::query_scalar::<_, Vec<String>>(
        r#"SELECT source_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1"#,
    )
    .bind(target.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_mapping_read)?;

    let aggregate_balances = account_aggregate_balances(tx, source.clone()).await?;
    let aggregates_by_currency = BTreeMap::from([(source.currency.clone(), aggregate_balances)]);
    let uncovered_balances = uncovered_direct_balances(&aggregates_by_currency, &mapped_sources)?;
    let mut unmapped = Vec::new();
    for (segments, currency, balance) in uncovered_balances {
        unmapped.push(UnmappedSourceBalance {
            source_period_id: source.id,
            source_profile_name: source.profile_name.clone(),
            source_account: external_account(segments)?,
            currency,
            unmapped_balance: money_text(balance),
            status: if source.status == PeriodStatus::Closed {
                OpeningBalanceStatus::Final.into()
            } else {
                OpeningBalanceStatus::Provisional.into()
            },
        });
    }
    let denomination_balances = account_denomination_balances(tx, source.clone()).await?;
    let mut unmapped_denominations = Vec::new();
    for ((segments, denomination_currency), balance) in
        uncovered_denomination_balances(&denomination_balances, &mapped_sources)
    {
        unmapped_denominations.push(UnmappedSourceDenominationBalance {
            source_period_id: source.id,
            source_profile_name: source.profile_name.clone(),
            source_account: external_account(segments)?,
            denomination_currency,
            unmapped_quantity: money_text(balance),
            status: if source.status == PeriodStatus::Closed {
                OpeningBalanceStatus::Final.into()
            } else {
                OpeningBalanceStatus::Provisional.into()
            },
        });
    }
    Ok((unmapped, unmapped_denominations))
}

/// Aggregate closing balance for every account path, including descendants.
///
/// Open periods are calculated with one grouped activity query per period and
/// rolled up in Rust. This avoids recursively querying once per account path.
async fn account_aggregate_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
) -> Result<BTreeMap<Vec<String>, IsoMoney>, Status> {
    account_aggregate_balances_with_completeness(tx, period, false).await
}

async fn account_aggregate_balances_with_completeness(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
    require_complete: bool,
) -> Result<BTreeMap<Vec<String>, IsoMoney>, Status> {
    let mut cursor = period;
    let mut open_periods = Vec::new();
    let mut visited = BTreeSet::new();
    let mut aggregate_balances = BTreeMap::new();

    loop {
        if !visited.insert(cursor.id) {
            return Err(crate::error::internal(format!(
                "Accounting period chain contains a cycle at period {}",
                cursor.id
            )));
        }
        if cursor.status == PeriodStatus::Closed {
            aggregate_balances = load_closed_aggregate_balances(tx, &cursor).await?;
            break;
        }

        let Some(previous_period_id) = cursor.previous_period_id else {
            let paths = known_account_paths(tx, &cursor).await?;
            let initial = load_materialized_transfer_openings(tx, &cursor, None, &paths).await?;
            if initial.is_some() { ensure_no_legacy_opening_activity(tx, &cursor).await?; }
            open_periods.push((cursor, initial.map(OpeningCarry::Materialized).unwrap_or(OpeningCarry::None)));
            break;
        };
        let previous = load_period_context(tx, previous_period_id).await?;
        if previous.currency != cursor.currency {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-c3a60a15ca82", &[("v0", format!("{}", previous.currency)), ("v1", format!("{}", cursor.currency))]));
        }
        let known_target_paths = known_account_paths(tx, &cursor).await?;
        if let Some(transfer) =
            load_materialized_transfer_openings(tx, &cursor, Some(&previous), &known_target_paths).await?
        {
            open_periods.push((cursor, OpeningCarry::Materialized(transfer)));
            break;
        }
        let by_mapping =
            uses_explicit_mappings(tx, cursor.id, cursor.schema_id, previous.schema_id).await?;
        if by_mapping {
            let mappings = load_account_mappings(tx, cursor.id).await?;
            let has_mappings = !mappings.is_empty();
            open_periods.push((cursor, OpeningCarry::Mapped(mappings)));
            if !has_mappings && !require_complete {
                break;
            }
        } else {
            open_periods.push((cursor, OpeningCarry::SamePath));
        }
        cursor = previous;
    }

    for (period, carry) in open_periods.into_iter().rev() {
        aggregate_balances = calculate_open_period_balances(
            tx,
            &period,
            carry,
            &aggregate_balances,
            require_complete,
        )
        .await?;
    }
    Ok(aggregate_balances)
}

/// Exact-account foreign-currency quantities. These never roll up into parent
/// accounts because a hierarchy may contain several denomination currencies.
async fn account_denomination_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
) -> Result<BTreeMap<DenominationBalanceKey, IsoMoney>, Status> {
    account_denomination_balances_with_completeness(tx, period, false).await
}

async fn account_denomination_balances_with_completeness(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
    require_complete: bool,
) -> Result<BTreeMap<DenominationBalanceKey, IsoMoney>, Status> {
    let mut cursor = period;
    let mut open_periods = Vec::new();
    let mut visited = BTreeSet::new();
    let mut balances = BTreeMap::new();

    loop {
        if !visited.insert(cursor.id) {
            return Err(crate::error::internal(format!(
                "Accounting period chain contains a cycle at period {}",
                cursor.id
            )));
        }
        if cursor.status == PeriodStatus::Closed {
            balances = load_closed_denomination_balance_rows(tx, &cursor)
                .await?
                .into_iter()
                .map(|row| ((row.account_segments, row.balance.currency().iso_alpha_code.to_string()), row.balance))
                .collect();
            break;
        }

        let Some(previous_period_id) = cursor.previous_period_id else {
            let paths = known_account_paths(tx, &cursor).await?;
            let initial = load_materialized_transfer_openings(tx, &cursor, None, &paths).await?;
            if initial.is_some() { ensure_no_legacy_opening_activity(tx, &cursor).await?; }
            open_periods.push((cursor, initial.map(OpeningCarry::Materialized).unwrap_or(OpeningCarry::None)));
            break;
        };
        let previous = load_period_context(tx, previous_period_id).await?;
        let known_target_paths = known_account_paths(tx, &cursor).await?;
        if let Some(transfer) =
            load_materialized_transfer_openings(tx, &cursor, Some(&previous), &known_target_paths).await?
        {
            open_periods.push((cursor, OpeningCarry::Materialized(transfer)));
            break;
        }
        if uses_explicit_mappings(tx, cursor.id, cursor.schema_id, previous.schema_id).await? {
            let mappings = load_account_mappings(tx, cursor.id).await?;
            let has_mappings = !mappings.is_empty();
            open_periods.push((cursor, OpeningCarry::Mapped(mappings)));
            if !has_mappings && !require_complete {
                break;
            }
        } else {
            open_periods.push((cursor, OpeningCarry::SamePath));
        }
        cursor = previous;
    }

    for (period, carry) in open_periods.into_iter().rev() {
        balances = calculate_open_period_denomination_balances(
            tx,
            &period,
            carry,
            &balances,
            require_complete,
        )
        .await?;
    }
    Ok(balances)
}

async fn calculate_open_period_denomination_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    carry: OpeningCarry,
    previous_balances: &BTreeMap<DenominationBalanceKey, IsoMoney>,
    require_complete: bool,
) -> Result<BTreeMap<DenominationBalanceKey, IsoMoney>, Status> {
    validate_carry_policy(tx, period, &carry, previous_balances.iter()
        .filter(|(_, balance)| !balance.is_zero()).map(|((path, _), _)| path.clone())).await?;
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let accounts = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        &period.profile_name,
    )
    .await?;
    let account_paths = crate::modules::accounting::accounts::tracking::load_account_paths(&mut **tx, &accounts).await?;
    let account_currencies = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT id, denomination_currency FROM {} WHERE deleted = FALSE",
        accounts.table()
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account currencies: {error}")))?
    .into_iter()
    .collect::<BTreeMap<_, _>>();
    let paths_to_currencies = account_paths
        .iter()
        .map(|(id, path)| {
            let currency = account_currencies.get(id).ok_or_else(|| {
                crate::error::internal(format!("Account {id} is missing its denomination currency"))
            })?;
            Ok((path.clone(), currency.clone()))
        })
        .collect::<Result<BTreeMap<_, _>, Status>>()?;
    let mut balances = BTreeMap::new();
    let root_period = matches!(&carry, OpeningCarry::None);

    match carry {
        OpeningCarry::None => {}
        OpeningCarry::SamePath => {
            for ((segments, currency), balance) in previous_balances {
                ensure_target_denomination(segments, currency, &paths_to_currencies)?;
                add_denomination_balance(
                    &mut balances,
                    &(segments.clone(), currency.clone()),
                    *balance,
                )?;
            }
        }
        OpeningCarry::Mapped(mappings) => {
            if require_complete {
                let mapped_sources = mappings
                    .iter()
                    .map(|(source, _)| source.clone())
                    .collect::<Vec<_>>();
                let uncovered = uncovered_denomination_balances(
                    previous_balances,
                    &mapped_sources,
                );
                if let Some(((segments, currency), balance)) = uncovered.first() {
                    return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-719d955a8af3", &[("v0", format!("{}", period.id)), ("v1", format!("{}", uncovered.len())), ("v2", format!("{:?}", segments)), ("v3", format!("{}", balance.amount().normalize())), ("v4", format!("{}", currency))]));
                }
            }
            for ((source_segments, currency), balance) in previous_balances {
                let Some(target_segments) = translated_target_path(source_segments, &mappings)
                else {
                    continue;
                };
                ensure_target_denomination(
                    &target_segments,
                    currency,
                    &paths_to_currencies,
                )?;
                add_denomination_balance(
                    &mut balances,
                    &(target_segments, currency.clone()),
                    *balance,
                )?;
            }
        }
        OpeningCarry::Materialized(transfer) => {
            for ClosedDenominationBalanceRow { account_segments: segments, balance } in transfer.denomination {
                let currency = balance.currency().iso_alpha_code.to_string();
                ensure_target_denomination(
                    &segments,
                    &currency,
                    &paths_to_currencies,
                )?;
                add_denomination_balance(
                    &mut balances,
                    &(segments, currency),
                    balance,
                )?;
            }
        }
    }

    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id,
                  COALESCE(line.original_currency, journal.currency) AS currency,
                  COALESCE(SUM(CASE line.side
                      WHEN 'debit' THEN COALESCE(line.original_amount, line.amount)
                      WHEN 'credit' THEN -COALESCE(line.original_amount, line.amount)
                  END), 0) AS balance
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE journal.period_start >= $1 AND journal.period_end <= $2
             AND journal.closed_at IS NOT NULL
             AND line.deleted = FALSE
           GROUP BY line.account_ref,
                    COALESCE(line.original_currency, journal.currency)"#,
        relations.journal_lines(),
        relations.general_ledger(),
    )))
    .bind(period.start.to_sqlx())
    .bind(period.end.to_sqlx())
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to aggregate source denomination activity: {error}"
        ))
    })?;
    for row in rows {
        let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
        let balance = read_money_pair(&row, "balance", "currency")?;
        let currency = balance.currency().iso_alpha_code.to_string();
        if currency == period.currency {
            continue;
        }
        let segments = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!(
                "Account {account_id} from denomination activity is missing from the account hierarchy"
            ))
        })?;
        ensure_target_denomination(segments, &currency, &paths_to_currencies)?;
        add_denomination_balance(
            &mut balances,
            &(segments.clone(), currency),
            balance,
        )?;
    }
    if root_period {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT line.account_ref AS account_id,
                      COALESCE(line.original_currency, journal.currency) AS currency,
                      COALESCE(SUM(CASE line.side
                          WHEN 'debit' THEN COALESCE(line.original_amount, line.amount)
                          WHEN 'credit' THEN -COALESCE(line.original_amount, line.amount)
                      END), 0) AS balance
               FROM {} line
               JOIN {} journal ON journal.id = line.journal_entry_id
               WHERE journal.period_end < $1
                 AND journal.closed_at IS NOT NULL
                 AND line.deleted = FALSE
               GROUP BY line.account_ref,
                        COALESCE(line.original_currency, journal.currency)"#,
            relations.journal_lines(),
            relations.general_ledger(),
        )))
        .bind(period.start.to_sqlx())
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to aggregate source opening denomination activity: {error}"
            ))
        })?;
        for row in rows {
            let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
            let balance = read_money_pair(&row, "balance", "currency")?;
            let currency = balance.currency().iso_alpha_code.to_string();
            if currency == period.currency {
                continue;
            }
            let segments = account_paths.get(&account_id).ok_or_else(|| {
                crate::error::internal(format!(
                    "Account {account_id} from opening denomination activity is missing from the account hierarchy"
                ))
            })?;
            ensure_target_denomination(segments, &currency, &paths_to_currencies)?;
            add_denomination_balance(
                &mut balances,
                &(segments.clone(), currency),
                balance,
            )?;
        }
    }
    Ok(balances)
}

fn add_denomination_balance(
    balances: &mut BTreeMap<DenominationBalanceKey, IsoMoney>,
    key: &DenominationBalanceKey,
    amount: IsoMoney,
) -> Result<(), Status> {
    require_iso_currency_code(&key.1).map_err(crate::error::internal)?;
    if amount.currency().iso_alpha_code != key.1 { return Err(crate::error::data_loss("Denomination key does not match money currency")); }
    let current = balances.entry(key.clone()).or_insert(IsoMoney::from_decimal(Decimal::ZERO, amount.currency()));
    *current = add_money(*current, amount).map_err(crate::error::internal)?;
    Ok(())
}

fn translated_target_path(
    source_segments: &[String],
    mappings: &[(Vec<String>, Vec<String>)],
) -> Option<Vec<String>> {
    mappings.iter().find_map(|(source_prefix, target_prefix)| {
        source_segments
            .strip_prefix(source_prefix.as_slice())
            .map(|suffix| {
                target_prefix
                    .iter()
                    .cloned()
                    .chain(suffix.iter().cloned())
                    .collect()
            })
    })
}

fn ensure_target_denomination(
    target_segments: &[String],
    expected_currency: &str,
    paths_to_currencies: &BTreeMap<Vec<String>, String>,
) -> Result<(), Status> {
    let target_currency = paths_to_currencies.get(target_segments).ok_or_else(|| {
        crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-b2ba04a65374", &[("v0", format!("{:?}", target_segments))])
    })?;
    ensure_matching_denomination_currency(
        target_segments,
        expected_currency,
        target_segments,
        target_currency,
    )
}

async fn load_closed_aggregate_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<BTreeMap<Vec<String>, IsoMoney>, Status> {
    Ok(load_closed_balance_rows(tx, period)
        .await?
        .into_iter()
        .map(|row| (row.account_segments, row.balance))
        .collect())
}

async fn load_closed_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    let rows = sqlx::query(
        r#"SELECT account_segments, currency, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1
           ORDER BY currency, account_segments"#,
    )
    .bind(period.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load source account balances: {error}")))?;
    let rows = rows.into_iter().map(|row| read_closed_book_balance(&row, &period.currency))
        .collect::<Result<Vec<_>, Status>>()?;
    ensure_closed_balance_currency(period.id, &period.currency, &rows)?;
    Ok(rows)
}

async fn load_effective_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    match period.status {
        PeriodStatus::Closed => load_closed_balance_rows(tx, period).await,
        PeriodStatus::Open => Ok(account_aggregate_balances_with_completeness(
            tx,
            period.clone(),
            true,
        )
        .await?
        .into_iter()
        .filter(|(_, balance)| !balance.is_zero())
        .map(|(account_segments, balance)| ClosedBalanceRow { account_segments, balance })
        .collect()),
    }
}

async fn load_closed_denomination_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedDenominationBalanceRow>, Status> {
    if !period.denomination_balances_frozen {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-4453e2d8d73e", &[("v0", format!("{}", period.id))]));
    }
    let rows = sqlx::query(
        r#"SELECT account_segments, denomination_currency, closing_quantity
           FROM accounting_period_denomination_balances
           WHERE period_id = $1
           ORDER BY denomination_currency, account_segments"#,
    )
    .bind(period.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load source denomination balances: {error}"
        ))
    })?;
    rows.into_iter().map(|row| read_closed_denomination_balance(&row)).collect()
}

fn read_closed_book_balance(row: &sqlx::postgres::PgRow, currency: &str) -> Result<ClosedBalanceRow, Status> {
    Ok(ClosedBalanceRow {
        account_segments: row.try_get("account_segments").map_err(row_error)?,
        balance: read_money_in_currency(row, "closing_balance", "currency", currency)?,
    })
}

fn read_closed_denomination_balance(row: &sqlx::postgres::PgRow) -> Result<ClosedDenominationBalanceRow, Status> {
    Ok(ClosedDenominationBalanceRow {
        account_segments: row.try_get("account_segments").map_err(row_error)?,
        balance: read_money_pair(row, "closing_quantity", "denomination_currency")?,
    })
}

async fn load_effective_denomination_balance_rows(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<Vec<ClosedDenominationBalanceRow>, Status> {
    match period.status {
        PeriodStatus::Closed => load_closed_denomination_balance_rows(tx, period).await,
        PeriodStatus::Open => Ok(account_denomination_balances_with_completeness(
            tx,
            period.clone(),
            true,
        )
        .await?
        .into_iter()
        .filter(|(_, balance)| !balance.is_zero())
        .map(|((account_segments, _), balance)| ClosedDenominationBalanceRow { account_segments, balance })
        .collect()),
    }
}

async fn known_account_paths(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<BTreeSet<Vec<String>>, Status> {
    let accounts = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        &period.profile_name,
    )
    .await?;
    Ok(crate::modules::accounting::accounts::tracking::load_account_paths(&mut **tx, &accounts)
        .await?
        .into_values()
        .collect())
}

fn ensure_closed_balance_currency(
    period_id: i64,
    expected_currency: &str,
    rows: &[ClosedBalanceRow],
) -> Result<(), Status> {
    let expected = require_iso_currency_code(expected_currency).map_err(crate::error::internal)?;
    if let Some(row) = rows.iter().find(|row| row.balance.currency() != expected) {
        let segments = &row.account_segments;
        let stored_currency = row.balance.currency().iso_alpha_code;
        return Err(crate::error::data_loss(format!(
            "Accounting period {period_id} contains balance {:?} in {stored_currency}, but its profile book currency is {expected_currency}",
            segments
        )));
    }
    Ok(())
}

async fn load_account_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
) -> Result<Vec<(Vec<String>, Vec<String>)>, Status> {
    let target_period_id = super::closing::opening_period_id(tx, target_period_id).await?;
    sqlx::query_as(
        r#"SELECT source_account_segments, target_account_segments
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1"#,
    )
    .bind(target_period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_mapping_read)
}

async fn calculate_open_period_balances(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    carry: OpeningCarry,
    previous_aggregates: &BTreeMap<Vec<String>, IsoMoney>,
    require_complete: bool,
) -> Result<BTreeMap<Vec<String>, IsoMoney>, Status> {
    validate_carry_policy(tx, period, &carry, direct_account_balances(previous_aggregates)?.into_iter()
        .filter(|(_, balance)| !balance.is_zero()).map(|(path, _)| path)).await?;
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let accounts = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        &period.profile_name,
    )
    .await?;
    let account_paths = crate::modules::accounting::accounts::tracking::load_account_paths(&mut **tx, &accounts).await?;
    let zero = zero_money(&period.currency)?;
    let mut direct_balances = account_paths
        .values()
        .cloned()
        .map(|segments| (segments, zero))
        .collect::<BTreeMap<_, _>>();
    let root_period = matches!(&carry, OpeningCarry::None);

    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id, journal.currency,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0)
                  - COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS balance
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE journal.period_start >= $1 AND journal.period_end <= $2
             AND journal.closed_at IS NOT NULL
             AND line.deleted = FALSE
           GROUP BY line.account_ref, journal.currency"#,
        relations.journal_lines(),
        relations.general_ledger(),
    )))
    .bind(period.start.to_sqlx())
    .bind(period.end.to_sqlx())
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to aggregate source period activity: {error}"))
    })?;
    for row in rows {
        let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
        let balance = read_money_in_currency(&row, "balance", "currency", &period.currency)?;
        let segments = account_paths.get(&account_id).ok_or_else(|| {
            crate::error::internal(format!(
                "Account {account_id} from source period activity is missing from the account hierarchy"
            ))
        })?;
        add_money_balance(&mut direct_balances, segments, balance)?;
    }
    if root_period {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT line.account_ref AS account_id, journal.currency,
                      COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0)
                      - COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS balance
               FROM {} line
               JOIN {} journal ON journal.id = line.journal_entry_id
               WHERE journal.period_end < $1
                 AND journal.closed_at IS NOT NULL
                 AND line.deleted = FALSE
               GROUP BY line.account_ref, journal.currency"#,
            relations.journal_lines(),
            relations.general_ledger(),
        )))
        .bind(period.start.to_sqlx())
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to aggregate source opening activity: {error}"
            ))
        })?;
        for row in rows {
            let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
            let balance = read_money_in_currency(&row, "balance", "currency", &period.currency)?;
            let segments = account_paths.get(&account_id).ok_or_else(|| {
                crate::error::internal(format!(
                    "Account {account_id} from opening activity is missing from the account hierarchy"
                ))
            })?;
            add_money_balance(&mut direct_balances, segments, balance)?;
        }
    }

    match carry {
        OpeningCarry::None => {}
        OpeningCarry::SamePath => {
            for (segments, opening) in direct_account_balances(previous_aggregates)? {
                add_money_balance(&mut direct_balances, &segments, opening)?;
            }
        }
        OpeningCarry::Mapped(mappings) => {
            let previous_direct_balances = direct_account_balances(previous_aggregates)?;
            if require_complete {
                let uncovered = previous_direct_balances
                    .iter()
                    .filter(|(segments, balance)| {
                        !balance.is_zero()
                            && translated_target_path(segments, &mappings).is_none()
                    })
                    .collect::<Vec<_>>();
                if let Some((segments, balance)) = uncovered.first() {
                    return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-0c36284a5756", &[("v0", format!("{}", period.id)), ("v1", format!("{}", uncovered.len())), ("v2", format!("{:?}", segments)), ("v3", format!("{}", balance.amount().normalize())), ("v4", format!("{}", period.currency))]));
                }
            }
            for (source_segments, opening) in previous_direct_balances {
                let Some(target_segments) = translated_target_path(&source_segments, &mappings)
                else {
                    continue;
                };
                add_money_balance(&mut direct_balances, &target_segments, opening)?;
            }
        }
        OpeningCarry::Materialized(transfer) => {
            let aggregates = transfer.book
                .into_iter()
                .map(|row| {
                    let segments = row.account_segments;
                    let balance = row.balance;
                    let currency = balance.currency().iso_alpha_code;
                    if currency != period.currency {
                        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-a7d6355f3dfa", &[("v0", format!("{}", period.id)), ("v1", format!("{}", currency)), ("v2", format!("{}", period.currency))]));
                    }
                    Ok((segments, balance))
                })
                .collect::<Result<BTreeMap<_, _>, Status>>()?;
            for (segments, opening) in direct_account_balances(&aggregates)? {
                add_money_balance(&mut direct_balances, &segments, opening)?;
            }
        }
    }

    roll_up_direct_balances(&direct_balances)
}

/// Removes immediate-child aggregates so a parent reports only value posted
/// directly to that parent. This prevents both double reporting and omission
/// when an account received postings before subaccounts were added beneath it.
fn direct_account_balances(
    aggregate_balances: &BTreeMap<Vec<String>, IsoMoney>,
) -> Result<BTreeMap<Vec<String>, IsoMoney>, Status> {
    let mut direct_balances = aggregate_balances.clone();
    for (child_segments, child_balance) in aggregate_balances {
        if child_segments.len() < 2 {
            continue;
        }
        let parent_segments = &child_segments[..child_segments.len() - 1];
        let parent_balance = direct_balances.get_mut(parent_segments).ok_or_else(|| {
            crate::error::internal(format!(
                "Aggregate account balance {:?} is missing its parent {:?}",
                child_segments, parent_segments
            ))
        })?;
        *parent_balance = subtract_money(*parent_balance, *child_balance).map_err(crate::error::internal)?;
    }
    Ok(direct_balances)
}

fn uncovered_direct_balances(
    aggregates_by_currency: &BTreeMap<String, BTreeMap<Vec<String>, IsoMoney>>,
    mapped_sources: &[Vec<String>],
) -> Result<Vec<(Vec<String>, String, IsoMoney)>, Status> {
    let mut uncovered = Vec::new();
    for (currency, aggregate_balances) in aggregates_by_currency {
        for (segments, balance) in direct_account_balances(aggregate_balances)? {
            if balance.is_zero()
                || mapped_sources
                    .iter()
                    .any(|mapped_source| segments.starts_with(mapped_source))
            {
                continue;
            }
            uncovered.push((segments, currency.clone(), balance));
        }
    }
    Ok(uncovered)
}

fn uncovered_denomination_balances(
    balances: &BTreeMap<DenominationBalanceKey, IsoMoney>,
    mapped_sources: &[Vec<String>],
) -> Vec<(DenominationBalanceKey, IsoMoney)> {
    balances
        .iter()
        .filter(|((segments, _), balance)| {
            !balance.is_zero()
                && !mapped_sources
                    .iter()
                    .any(|mapped_source| segments.starts_with(mapped_source))
        })
        .map(|(key, balance)| (key.clone(), *balance))
        .collect()
}

fn add_money_balance(
    balances: &mut BTreeMap<Vec<String>, IsoMoney>,
    segments: &[String],
    amount: IsoMoney,
) -> Result<(), Status> {
    let balance = balances.get_mut(segments).ok_or_else(|| {
        crate::error::internal(format!("Account {:?} is missing from the account hierarchy", segments))
    })?;
    *balance = add_money(*balance, amount).map_err(crate::error::internal)?;
    Ok(())
}

fn roll_up_direct_balances(
    direct_balances: &BTreeMap<Vec<String>, IsoMoney>,
) -> Result<BTreeMap<Vec<String>, IsoMoney>, Status> {
    let mut aggregate_balances = direct_balances
        .iter()
        .map(|(segments, money)| (segments.clone(), IsoMoney::from_decimal(Decimal::ZERO, money.currency())))
        .collect::<BTreeMap<_, _>>();
    for (segments, balance) in direct_balances {
        for depth in 1..=segments.len() {
            add_money_balance(&mut aggregate_balances, &segments[..depth], *balance)?;
        }
    }
    Ok(aggregate_balances)
}

async fn load_mapping(
    db_pool: &PgPool,
    target_period_id: i64,
    target_segments: &[String],
) -> Result<OpeningBalanceAccountMapping, Status> {
    let mut tx = db_pool.begin().await.map_err(internal_start)?;
    let target = load_period_context(&mut tx, target_period_id).await?;
    let source_period_id = target.previous_period_id.ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-f9ac254b6e64")
    })?;
    let source = load_period_context(&mut tx, source_period_id).await?;
    let row = sqlx::query(
        r#"SELECT source_account_segments, target_account_segments,
                  created_at, created_by_user_id
           FROM accounting_period_account_mappings
           WHERE target_period_id = $1 AND target_account_segments = $2"#,
    )
    .bind(target.id)
    .bind(target_segments)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal_mapping_read)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-886f6c75555d"))?;
    let source_segments: Vec<String> = row.try_get("source_account_segments").map_err(row_error)?;
    let stored_target_segments: Vec<String> =
        row.try_get("target_account_segments").map_err(row_error)?;
    let source_denomination =
        account_denomination_currency(&mut tx, &source, &source_segments).await?;
    let target_denomination =
        account_denomination_currency(&mut tx, &target, &stored_target_segments).await?;
    ensure_matching_denomination_currency(
        &source_segments,
        &source_denomination,
        &stored_target_segments,
        &target_denomination,
    )?;
    let (opening_balance, source_is_final) =
        ending_balance(&mut tx, source.clone(), source_segments.clone()).await?;
    let (period_debit, period_credit) =
        period_activity(&mut tx, &target, &stored_target_segments, false).await?;
    let denomination_opening_balance = account_denomination_balances(&mut tx, source.clone())
        .await?
        .get(&(source_segments.clone(), source_denomination.clone()))
        .copied()
        .unwrap_or(zero_money(&source_denomination)?);
    let (denomination_period_debit, denomination_period_credit) =
        period_denomination_activity(
            &mut tx,
            &target,
            &stored_target_segments,
            &target_denomination,
            false,
        )
        .await?;
    let created_at = row
        .try_get::<jiff_sqlx::Timestamp, _>("created_at")
        .map_err(row_error)?
        .to_jiff()
        .to_string();
    let created_by_user_id: Uuid = row.try_get("created_by_user_id").map_err(row_error)?;
    tx.commit().await.map_err(internal_commit)?;
    Ok(OpeningBalanceAccountMapping {
        target_period_id: target.id,
        source_period_id: source.id,
        source_profile_name: source.profile_name,
        source_account: external_account(source_segments)?,
        target_profile_name: target.profile_name,
        target_account: external_account(stored_target_segments)?,
        currency: target.currency,
        opening_balance: money_text(opening_balance),
        period_debit: money_text(period_debit),
        period_credit: money_text(period_credit),
        current_balance: money_text(add_money(opening_balance, period_debit).and_then(|value| subtract_money(value, period_credit)).map_err(Status::out_of_range)?),
        status: if source_is_final {
            OpeningBalanceStatus::Final.into()
        } else {
            OpeningBalanceStatus::Provisional.into()
        },
        created_at,
        created_by_user_id: created_by_user_id.to_string(),
        denomination_currency: target_denomination,
        denomination_opening_quantity: money_text(denomination_opening_balance),
        denomination_period_debit_quantity: money_text(denomination_period_debit),
        denomination_period_credit_quantity: money_text(denomination_period_credit),
        denomination_current_quantity: money_text(
            add_money(denomination_opening_balance, denomination_period_debit).and_then(|value| subtract_money(value, denomination_period_credit)).map_err(Status::out_of_range)?,
        ),
    })
}

async fn ending_balance(
    tx: &mut Transaction<'_, Postgres>,
    period: PeriodContext,
    account_segments: Vec<String>,
) -> Result<(IsoMoney, bool), Status> {
    let source_is_final = period.status == PeriodStatus::Closed;
    let mut balance = zero_money(&period.currency)?;
    let mut cursor = period;
    let mut segments = account_segments;
    let mut open_periods = Vec::new();
    let mut visited = BTreeSet::new();

    loop {
        if !visited.insert(cursor.id) {
            return Err(crate::error::internal(format!(
                "Accounting period chain contains a cycle at period {}",
                cursor.id
            )));
        }
        if cursor.status == PeriodStatus::Closed {
            balance = load_closed_balance_rows(tx, &cursor)
                .await?
                .into_iter()
                .find(|row| row.account_segments == segments)
                .map(|row| row.balance)
                .unwrap_or(zero_money(&cursor.currency)?);
            break;
        }

        open_periods.push((cursor.clone(), segments.clone()));
        let Some(previous_period_id) = cursor.previous_period_id else {
            break;
        };
        let previous = load_period_context(tx, previous_period_id).await?;
        let by_mapping =
            uses_explicit_mappings(tx, cursor.id, cursor.schema_id, previous.schema_id).await?;
        let previous_segments = if by_mapping {
            sqlx::query_scalar::<_, Vec<String>>(
                r#"SELECT source_account_segments
                   FROM accounting_period_account_mappings
                   WHERE target_period_id = $1 AND target_account_segments = $2"#,
            )
            .bind(cursor.id)
            .bind(&segments)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal_mapping_read)?
        } else {
            Some(segments.clone())
        };
        let Some(previous_segments) = previous_segments else {
            break;
        };
        cursor = previous;
        segments = previous_segments;
    }

    for (period, segments) in open_periods.into_iter().rev() {
        ensure_account_exists(tx, &period, &segments).await?;
        let (debit, credit) = period_activity(tx, &period, &segments, true).await?;
        balance = add_money(balance, debit).and_then(|value| subtract_money(value, credit)).map_err(Status::out_of_range)?;
    }
    Ok((balance, source_is_final))
}

async fn validate_carry_policy(
    tx: &mut Transaction<'_, Postgres>, target: &PeriodContext, carry: &OpeningCarry,
    paths: impl Iterator<Item = Vec<String>>,
) -> Result<(), Status> {
    if matches!(carry, OpeningCarry::None | OpeningCarry::Materialized(_)) { return Ok(()); }
    let source_id = target.previous_period_id.ok_or_else(|| crate::error::internal("Opening carry has no predecessor"))?;
    let source = load_period_context(tx, source_id).await?;
    let policy = crate::modules::accounting::transfer_policy::CarryPolicy::load(
        tx, target.schema_id, Some(&source.profile_name), &target.profile_name,
    ).await?;
    for path in paths {
        let destination = match carry {
            OpeningCarry::SamePath => Some(path.clone()),
            OpeningCarry::Mapped(mappings) => translated_target_path(&path, mappings),
            _ => None,
        };
        if let Some(destination) = destination { policy.require_mapping(&path, &destination)?; }
    }
    Ok(())
}

fn validate_stored_transfer_policy(
    policy: &crate::modules::accounting::transfer_policy::CarryPolicy,
    row: &StoredTransferRow,
) -> Result<(), Status> {
    let target = parse_transfer_account(row.target_account_segments.as_deref(), "target_account_segments")?;
    policy.require_destination(&target)?;
    if row.source_account_segments.is_some() {
        let source = parse_transfer_account(row.source_account_segments.as_deref(), "source_account_segments")?;
        policy.require_mapping(&source, &target)?;
    }
    Ok(())
}

pub(crate) async fn guard_transfer_write<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: crate::capabilities::contracts::RowPhase,
    context: &crate::capabilities::contracts::RowContext<'_, O>,
) -> Result<(), Status> {
    use crate::capabilities::contracts::{RowMutation, RowPhase};
    let column = sqlx::query_scalar::<_, String>(
        "SELECT target_period_physical_column FROM table_accounting_transfer_definitions WHERE table_definition_id = $1",
    )
    .bind(context.table.table_definition_id).fetch_optional(&mut **tx).await.map_err(row_error)?;
    let Some(column) = column else { return Ok(()); };
    super::lifecycle::lock_schema_periods_shared(tx, context.table.schema_id).await?;
    super::lifecycle::ensure_profile_unapproved(tx, context.table.schema_id, "changed").await?;
    let periods = sqlx::query_as::<_, (i64, PeriodStatus)>("SELECT id, status FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL")
        .bind(context.table.schema_id).fetch_all(&mut **tx).await.map_err(row_error)?;
    let [(period_id, status)] = periods.as_slice() else {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-352c871e6c45"));
    };
    super::closing::ensure_openings_mutable(tx, *period_id).await?;
    if *status != PeriodStatus::Open {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-c332d86ede12"));
    }
    if phase == RowPhase::AfterWrite && context.mutation != RowMutation::Delete {
        let target = sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {} WHERE id = $1", quote_identifier(&column), context.table.qualified_table
        )))
        .bind(context.record_id).fetch_one(&mut **tx).await.map_err(row_error)?;
        if target != Some(*period_id) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-7c0398a96a94"));
        }
        let target = load_period_context(tx, *period_id).await?;
        let source = match target.previous_period_id {
            Some(id) => Some(load_period_context(tx, id).await?),
            None => None,
        };
        let policy = crate::modules::accounting::transfer_policy::CarryPolicy::load(
            tx, target.schema_id, source.as_ref().map(|period| period.profile_name.as_str()), &target.profile_name,
        ).await?;
        let definition = load_accounting_transfer_definition(tx, context.table.profile_name, context.table.table_name).await?;
        for row in load_stored_transfer_rows(tx, &definition, *period_id, context.record_id).await? {
            validate_stored_transfer_policy(&policy, &row)?;
        }
    }
    Ok(())
}

pub(super) async fn has_transfer_records(tx: &mut Transaction<'_, Postgres>, schema_id: i64, period_id: i64) -> Result<bool, Status> {
    let tables = sqlx::query_as::<_, (String, String, String)>(
        "SELECT profile.name, definition.table_name, transfer.target_period_physical_column
         FROM table_accounting_transfer_definitions transfer
         JOIN table_definitions definition ON definition.id = transfer.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.schema_id = $1",
    )
    .bind(schema_id).fetch_all(&mut **tx).await.map_err(row_error)?;
    for (profile, table, target) in tables {
        let exists = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {}.{} WHERE {} = $1)",
            quote_identifier(&profile), quote_identifier(&table), quote_identifier(&target)
        )))
        .bind(period_id).fetch_one(&mut **tx).await.map_err(row_error)?;
        if exists { return Ok(true); }
    }
    Ok(false)
}

async fn ensure_no_legacy_opening_activity(tx: &mut Transaction<'_, Postgres>, target: &PeriodContext) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, target.schema_id).await?;
    let exists = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} journal JOIN {} line ON line.journal_entry_id = journal.id WHERE journal.period_end < $1 AND line.deleted = FALSE)",
        relations.general_ledger(), relations.journal_lines()
    )))
    .bind(target.start.to_sqlx()).fetch_one(&mut **tx).await.map_err(row_error)?;
    if exists {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-551cf0a98c03"));
    }
    Ok(())
}

pub(super) async fn initial_openings(tx: &mut Transaction<'_, Postgres>, period_id: i64, paths: &BTreeSet<Vec<String>>) -> Result<Option<TransferOpenings>, Status> {
    let period_id = super::closing::opening_period_id(tx, period_id).await?;
    let target = load_period_context(tx, period_id).await?;
    let opening = load_materialized_transfer_openings(tx, &target, None, paths).await?;
    if opening.is_some() { ensure_no_legacy_opening_activity(tx, &target).await?; }
    Ok(opening)
}

async fn load_materialized_transfer_openings(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
    source: Option<&PeriodContext>,
    known_target_paths: &BTreeSet<Vec<String>>,
) -> Result<Option<TransferOpenings>, Status> {
    let opening_id = super::closing::opening_period_id(tx, target.id).await?;
    let opening_target = load_period_context(tx, opening_id).await?;
    let target = &opening_target;
    let definitions = sqlx::query_as::<_, AccountingTransferDefinition>(
        r#"SELECT definition.id AS table_definition_id,
                  definition.schema_id, profile.name AS profile_name,
                  definition.table_name,
                  transfer.source_period_physical_column,
                  transfer.source_account_physical_column,
                  transfer.source_book_balance_physical_column,
                  transfer.source_book_currency_physical_column,
                  transfer.source_denomination_quantity_physical_column,
                  transfer.source_denomination_currency_physical_column,
                  transfer.target_period_physical_column,
                  transfer.target_account_physical_column,
                  transfer.target_book_balance_physical_column,
                  transfer.target_book_currency_physical_column,
                  transfer.target_denomination_quantity_physical_column,
                  transfer.target_denomination_currency_physical_column
           FROM table_accounting_transfer_definitions transfer
           JOIN table_definitions definition
             ON definition.id = transfer.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE definition.schema_id = $1"#,
    )
    .bind(target.schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to find accounting transfer tables: {error}"
        ))
    })?;

    let mut selected = None;
    for definition in definitions {
        let rows = load_stored_transfer_rows(tx, &definition, target.id, None).await?;
        if rows.is_empty() {
            if let Some(source) = source
                && transfer_source_is_materialized(tx, &definition, source.id).await? {
                return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-c39105b53430", &[("v0", format!("{}", source.id)), ("v1", format!("{}", definition.profile_name)), ("v2", format!("{}", definition.table_name)), ("v3", format!("{}", target.id))]));
            }
            continue;
        }
        if selected.is_some() {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-76fdd4d24d54", &[("v0", format!("{}", target.id))]));
        }
        selected = Some((definition, rows));
    }
    let Some((definition, rows)) = selected else {
        return Ok(None);
    };

    let expected_rows = if let Some(source) = source {
        if source.status != PeriodStatus::Closed {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-7cdf647bd5b8", &[("v0", format!("{}", source.profile_name))]));
        }
        load_transfer_rows(tx, source).await?
    } else {
        Vec::new()
    };
    let expected = expected_rows
        .into_iter()
        .map(|row| (row.account_segments.clone(), row))
        .collect::<BTreeMap<_, _>>();
    let policy = crate::modules::accounting::transfer_policy::CarryPolicy::load(
        tx, target.schema_id, source.map(|period| period.profile_name.as_str()), &target.profile_name,
    ).await?;
    let target_currencies = load_account_denomination_currencies(tx, target).await?;
    let mut seen_sources = BTreeSet::new();
    let zero = zero_money(&target.currency)?;
    let mut direct_book = known_target_paths
        .iter()
        .cloned()
        .map(|segments| (segments, zero))
        .collect::<BTreeMap<_, _>>();
    let mut denomination = BTreeMap::<DenominationBalanceKey, IsoMoney>::new();
    let mut book_total = zero;
    let mut denomination_totals = BTreeMap::<String, IsoMoney>::new();

    for row in rows {
        if row.target_period_id != Some(target.id) {
            return Err(crate::error::data_loss(format!(
                "ACCOUNTING_TRANSFER table '{}.{}' contains a row with the wrong target period",
                definition.profile_name, definition.table_name
            )));
        }
        let target_segments = parse_transfer_account(
            row.target_account_segments.as_deref(),
            "target_account_segments",
        )?;
        validate_stored_transfer_policy(&policy, &row)?;
        if !known_target_paths.contains(&target_segments) {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-b98664013186", &[("v0", format!("{:?}", target_segments))]));
        }
        let target_book = row.target_book_balance.ok_or_else(|| {
            crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-1cf49ce10d21", &[("v0", format!("{:?}", target_segments))])
        })?;
        let target_book_currency = row.target_book_currency.as_deref().ok_or_else(|| {
            crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-49c6061e246b", &[("v0", format!("{:?}", target_segments))])
        })?;
        if target_book_currency != target.currency {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-586e1770181b", &[("v0", format!("{:?}", target_segments)), ("v1", format!("{}", target_book_currency)), ("v2", format!("{}", target.id)), ("v3", format!("{}", target.currency))]));
        }
        add_money_balance(&mut direct_book, &target_segments, target_book)?;
        book_total = add_money(book_total, target_book).map_err(crate::error::internal)?;

        match (
            row.target_denomination_quantity,
            row.target_denomination_currency.as_deref(),
        ) {
            (Some(quantity), Some(currency)) => {
                let account_currency = target_currencies.get(&target_segments).ok_or_else(|| {
                    crate::error::internal(format!(
                        "Target account {:?} is missing its denomination currency",
                        target_segments
                    ))
                })?;
                ensure_matching_denomination_currency(
                    &target_segments,
                    currency,
                    &target_segments,
                    account_currency,
                )?;
                add_denomination_balance(
                    &mut denomination,
                    &(target_segments.clone(), currency.to_string()),
                    quantity,
                )?;
                let total = denomination_totals
                    .entry(currency.to_string())
                    .or_insert(IsoMoney::from_decimal(Decimal::ZERO, quantity.currency()));
                *total = add_money(*total, quantity).map_err(crate::error::internal)?;
            }
            (None, None) => {}
            _ => {
                return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-47a2b0dfc9bc", &[("v0", format!("{:?}", target_segments))]));
            }
        }

        let source_fields_present = [
            row.source_period_id.is_some(),
            row.source_account_segments.is_some(),
            row.source_book_balance.is_some(),
            row.source_book_currency.is_some(),
        ];
        if source_fields_present.iter().any(|present| *present) {
            if source_fields_present.iter().any(|present| !*present) {
                return Err(crate::error::data_loss(
                    "Accounting transfer row contains an incomplete automatic source",
                ));
            }
            if row.source_period_id != source.map(|period| period.id) {
                return Err(crate::error::data_loss(
                    "Accounting transfer automatic source period was modified",
                ));
            }
            let source_segments = parse_transfer_account(
                row.source_account_segments.as_deref(),
                "source_account_segments",
            )?;
            if !seen_sources.insert(source_segments.clone()) {
                return Err(crate::error::data_loss(format!(
                    "Accounting transfer contains source account {:?} more than once",
                    source_segments
                )));
            }
            let expected_row = expected.get(&source_segments).ok_or_else(|| {
                crate::error::data_loss(format!(
                    "Accounting transfer contains unexpected source account {:?}",
                    source_segments
                ))
            })?;
            if row.source_book_balance != Some(expected_row.source_book_balance)
                || row.source_book_currency.as_deref()
                    != Some(expected_row.source_book_currency.as_str())
                || row.source_denomination_quantity
                    != expected_row.source_denomination_quantity
                || row.source_denomination_currency
                    != expected_row.source_denomination_currency
            {
                return Err(crate::error::data_loss(format!(
                    "Opening balance records for {:?} no longer match the previous profile. Review their source balances in Records",
                    source_segments
                )));
            }
            if expected_row
                .source_denomination_quantity
                .is_some_and(|quantity| !quantity.is_zero())
                && row.target_denomination_quantity.is_none()
            {
                return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-662857409b72", &[("v0", format!("{:?}", source_segments))]));
            }
        } else if row.source_denomination_quantity.is_some()
            || row.source_denomination_currency.is_some()
        {
            return Err(crate::error::data_loss(
                "Accounting transfer adjustment row contains a partial automatic source",
            ));
        }
    }

    if seen_sources.len() != expected.len() {
        let missing = expected
            .keys()
            .find(|segments| !seen_sources.contains(*segments))
            .cloned()
            .unwrap_or_default();
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-6c74e365d17d", &[("v0", format!("{:?}", missing))]));
    }
    if !book_total.is_zero() {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-baa1b27e57f7", &[("v0", format!("{}", book_total.amount().normalize())), ("v1", format!("{}", target.currency))]));
    }
    if let Some((currency, total)) = denomination_totals
        .iter()
        .find(|(_, total)| !total.is_zero())
    {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-ba3954f69cee", &[("v0", format!("{}", total.amount().normalize())), ("v1", format!("{}", currency))]));
    }

    let rolled_book = roll_up_direct_balances(&direct_book)?
        .into_iter()
        .filter(|(_, balance)| !balance.is_zero())
        .map(|(account_segments, balance)| ClosedBalanceRow { account_segments, balance })
        .collect();
    let denomination = denomination
        .into_iter()
        .filter(|(_, quantity)| !quantity.is_zero())
        .map(|((account_segments, _), balance)| ClosedDenominationBalanceRow { account_segments, balance })
        .collect();
    Ok(Some(TransferOpenings {
        book: rolled_book,
        denomination,
    }))
}

async fn transfer_source_is_materialized(
    tx: &mut Transaction<'_, Postgres>,
    definition: &AccountingTransferDefinition,
    source_period_id: i64,
) -> Result<bool, Status> {
    let table = qualified_transfer_table(definition);
    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        r#"SELECT EXISTS (
               SELECT 1 FROM {table}
               WHERE {source_period} = $1 AND deleted = FALSE
           )"#,
        source_period = quote_identifier(&definition.source_period_physical_column),
    )))
    .bind(source_period_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to inspect accounting transfer source rows: {error}"
        ))
    })
}

async fn load_stored_transfer_rows(
    tx: &mut Transaction<'_, Postgres>,
    definition: &AccountingTransferDefinition,
    target_period_id: i64,
    record_id: Option<i64>,
) -> Result<Vec<StoredTransferRow>, Status> {
    let table = qualified_transfer_table(definition);
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT {source_period} AS source_period_id,
                  {source_account} AS source_account_segments,
                  {source_book_balance} AS source_book_balance,
                  {source_book_currency} AS source_book_currency,
                  {source_denomination_quantity} AS source_denomination_quantity,
                  {source_denomination_currency} AS source_denomination_currency,
                  {target_period} AS target_period_id,
                  {target_account} AS target_account_segments,
                  {target_book_balance} AS target_book_balance,
                  {target_book_currency} AS target_book_currency,
                  {target_denomination_quantity} AS target_denomination_quantity,
                  {target_denomination_currency} AS target_denomination_currency
           FROM {table}
           WHERE {target_period} = $1 AND deleted = FALSE AND ($2::bigint IS NULL OR id = $2)
           ORDER BY id"#,
        source_period = quote_identifier(&definition.source_period_physical_column),
        source_account = quote_identifier(&definition.source_account_physical_column),
        source_book_balance =
            quote_identifier(&definition.source_book_balance_physical_column),
        source_book_currency =
            quote_identifier(&definition.source_book_currency_physical_column),
        source_denomination_quantity =
            quote_identifier(&definition.source_denomination_quantity_physical_column),
        source_denomination_currency =
            quote_identifier(&definition.source_denomination_currency_physical_column),
        target_period = quote_identifier(&definition.target_period_physical_column),
        target_account = quote_identifier(&definition.target_account_physical_column),
        target_book_balance = quote_identifier(&definition.target_book_balance_physical_column),
        target_book_currency = quote_identifier(&definition.target_book_currency_physical_column),
        target_denomination_quantity =
            quote_identifier(&definition.target_denomination_quantity_physical_column),
        target_denomination_currency =
            quote_identifier(&definition.target_denomination_currency_physical_column),
    )))
    .bind(target_period_id)
    .bind(record_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load accounting transfer rows: {error}"))
    })?;
    rows.into_iter().map(|row| {
        let source_book_balance = read_optional_money_pair(&row, "source_book_balance", "source_book_currency")?;
        let source_denomination_quantity = read_optional_money_pair(&row, "source_denomination_quantity", "source_denomination_currency")?;
        let target_book_balance = read_optional_money_pair(&row, "target_book_balance", "target_book_currency")?;
        let target_denomination_quantity = read_optional_money_pair(&row, "target_denomination_quantity", "target_denomination_currency")?;
        Ok(StoredTransferRow {
            source_period_id: row.try_get("source_period_id").map_err(row_error)?,
            source_account_segments: row.try_get("source_account_segments").map_err(row_error)?,
            target_period_id: row.try_get("target_period_id").map_err(row_error)?,
            target_account_segments: row.try_get("target_account_segments").map_err(row_error)?,
            source_book_balance,
            source_book_currency: source_book_balance.map(|money| money.currency().iso_alpha_code.to_string()),
            source_denomination_quantity,
            source_denomination_currency: source_denomination_quantity.map(|money| money.currency().iso_alpha_code.to_string()),
            target_book_balance,
            target_book_currency: target_book_balance.map(|money| money.currency().iso_alpha_code.to_string()),
            target_denomination_quantity,
            target_denomination_currency: target_denomination_quantity.map(|money| money.currency().iso_alpha_code.to_string()),
        })
    }).collect()
}

fn parse_transfer_account(value: Option<&str>, field: &str) -> Result<Vec<String>, Status> {
    let value = value.ok_or_else(|| {
        crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-1d2aef67dab8", &[("v0", format!("{}", field))])
    })?;
    let segments = serde_json::from_str::<Vec<String>>(value).map_err(|error| {
        crate::error::data_loss(format!(
            "Accounting transfer {field} is not a valid account path: {error}"
        ))
    })?;
    validated_segments(segments, field)
}

async fn load_account_denomination_currencies(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
) -> Result<BTreeMap<Vec<String>, String>, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let table = accounts_table(tx, relations.profile_name()).await?;
    sqlx::query_as::<_, (Vec<String>, String)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT string_to_array(full_path, '/'), denomination_currency
           FROM {table}
           WHERE deleted = FALSE"#,
    )))
    .fetch_all(&mut **tx)
    .await
    .map(|rows| rows.into_iter().collect())
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load target account denomination currencies: {error}"
        ))
    })
}

/// Produces the complete opening-balance rows a period calculation receives
/// from its predecessor. Explicit transfers are rejected while any nonzero
/// predecessor balance remains uncovered.
pub(super) async fn period_opening_balances(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    target_schema_id: i64,
    previous_period_id: i64,
    known_target_paths: &BTreeSet<Vec<String>>,
) -> Result<Vec<ClosedBalanceRow>, Status> {
    let target_period_id = super::closing::opening_period_id(tx, target_period_id).await?;
    let target = load_period_context(tx, target_period_id).await?;
    if target.schema_id != target_schema_id {
        return Err(crate::error::internal(format!(
            "Target period {target_period_id} changed profile while carrying balances forward"
        )));
    }
    let previous = load_period_context(tx, previous_period_id).await?;
    if previous.currency != target.currency {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-c3a60a15ca82", &[("v0", format!("{}", previous.currency)), ("v1", format!("{}", target.currency))]));
    }
    if let Some(transfer) =
        load_materialized_transfer_openings(tx, &target, Some(&previous), known_target_paths).await?
    {
        return Ok(transfer.book);
    }
    let by_mapping = uses_explicit_mappings(
        tx,
        target_period_id,
        target_schema_id,
        previous.schema_id,
    )
    .await?;
    let previous_rows = load_effective_balance_rows(tx, &previous).await?;
    let mappings = if by_mapping { load_account_mappings(tx, target_period_id).await? } else { Vec::new() };
    let carry = if by_mapping { OpeningCarry::Mapped(mappings.clone()) } else { OpeningCarry::SamePath };
    let aggregates = previous_rows.iter().map(|row| (row.account_segments.clone(), row.balance)).collect();
    validate_carry_policy(tx, &target, &carry, direct_account_balances(&aggregates)?.into_iter()
        .filter(|(_, balance)| !balance.is_zero()).map(|(path, _)| path)).await?;
    if !by_mapping {
        return Ok(previous_rows);
    }

    let mapped_sources = mappings
        .iter()
        .map(|(source_segments, _)| source_segments.clone())
        .collect::<Vec<_>>();
    let mut aggregates_by_currency = BTreeMap::new();
    for ClosedBalanceRow { account_segments: segments, balance } in previous_rows {
        let currency = balance.currency().iso_alpha_code.to_string();
        aggregates_by_currency
            .entry(currency.clone())
            .or_insert_with(BTreeMap::new)
            .insert(segments.clone(), balance);
    }
    let uncovered = uncovered_direct_balances(&aggregates_by_currency, &mapped_sources)?;
    if let Some((segments, currency, balance)) = uncovered.first() {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-final-64df07650f3f", &[("v0", format!("{}", target_period_id)), ("v1", format!("{}", previous_period_id)), ("v2", format!("{}", uncovered.len())), ("v3", format!("{:?}", segments)), ("v4", format!("{}", balance.amount().normalize())), ("v5", format!("{}", currency))]));
    }

    for (source_segments, target_segments) in &mappings {
        if !known_target_paths.contains(target_segments.as_slice()) {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-b0cca04cca4e", &[("v0", format!("{:?}", target_segments))]));
        }
        let source_denomination =
            account_denomination_currency(tx, &previous, &source_segments).await?;
        let target_denomination =
            account_denomination_currency(tx, &target, &target_segments).await?;
        ensure_matching_denomination_currency(
            &source_segments,
            &source_denomination,
            &target_segments,
            &target_denomination,
        )?;
    }

    let direct_by_currency = aggregates_by_currency
        .iter()
        .map(|(currency, aggregates)| {
            Ok((currency.clone(), direct_account_balances(aggregates)?))
        })
        .collect::<Result<BTreeMap<_, _>, Status>>()?;
    let mut carried_direct = BTreeMap::<String, BTreeMap<Vec<String>, IsoMoney>>::new();
    for (currency, direct_balances) in direct_by_currency {
        for (source_segments, balance) in direct_balances {
            let Some(target_segments) = translated_target_path(&source_segments, &mappings) else {
                continue;
            };
            if !known_target_paths.contains(&target_segments) {
                return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-8ff281dc369e", &[("v0", format!("{:?}", source_segments)), ("v1", format!("{:?}", target_segments))]));
            }
            carried_direct
                .entry(currency.clone())
                .or_default()
                .insert(target_segments, balance);
        }
    }
    let mut carried = BTreeMap::<(Vec<String>, String), IsoMoney>::new();
    for (currency, direct_balances) in carried_direct {
        for (segments, balance) in roll_up_direct_balances(&direct_balances)? {
            carried.insert((segments, currency.clone()), balance);
        }
    }
    Ok(carried
        .into_iter()
        .map(|((account_segments, _), balance)| ClosedBalanceRow { account_segments, balance })
        .collect())
}

/// Produces exact-account foreign-currency opening quantities for a period
/// calculation. Values are copied unchanged; carry-forward never converts them.
pub(super) async fn period_opening_denomination_balances(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    target_schema_id: i64,
    previous_period_id: i64,
    known_target_paths: &BTreeSet<Vec<String>>,
) -> Result<Vec<ClosedDenominationBalanceRow>, Status> {
    let target_period_id = super::closing::opening_period_id(tx, target_period_id).await?;
    let target = load_period_context(tx, target_period_id).await?;
    if target.schema_id != target_schema_id {
        return Err(crate::error::internal(format!(
            "Target period {target_period_id} changed profile while carrying denomination balances forward"
        )));
    }
    let previous = load_period_context(tx, previous_period_id).await?;
    if let Some(transfer) =
        load_materialized_transfer_openings(tx, &target, Some(&previous), known_target_paths).await?
    {
        return Ok(transfer.denomination);
    }
    let previous_rows = load_effective_denomination_balance_rows(tx, &previous).await?;
    let by_mapping = uses_explicit_mappings(
        tx,
        target_period_id,
        target_schema_id,
        previous.schema_id,
    )
    .await?;
    let mappings = if by_mapping { load_account_mappings(tx, target_period_id).await? } else { Vec::new() };
    let carry = if by_mapping { OpeningCarry::Mapped(mappings.clone()) } else { OpeningCarry::SamePath };
    validate_carry_policy(tx, &target, &carry, previous_rows.iter()
        .filter(|row| !row.balance.is_zero()).map(|row| row.account_segments.clone())).await?;
    if !by_mapping {
        for row in &previous_rows {
            ensure_known_target_denomination(tx, &target, &row.account_segments, row.balance.currency().iso_alpha_code).await?;
        }
        return Ok(previous_rows);
    }

    let mapped_sources = mappings
        .iter()
        .map(|(source, _)| source.clone())
        .collect::<Vec<_>>();
    let previous_balances = previous_rows
        .iter()
        .map(|row| ((row.account_segments.clone(), row.balance.currency().iso_alpha_code.to_string()), row.balance))
        .collect::<BTreeMap<_, _>>();
    let uncovered = uncovered_denomination_balances(&previous_balances, &mapped_sources);
    if let Some(((segments, currency), balance)) = uncovered.first() {
        return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-final-a3c2a79d9865", &[("v0", format!("{}", target_period_id)), ("v1", format!("{}", previous_period_id)), ("v2", format!("{}", uncovered.len())), ("v3", format!("{:?}", segments)), ("v4", format!("{}", balance.amount().normalize())), ("v5", format!("{}", currency))]));
    }

    let mut carried = BTreeMap::<DenominationBalanceKey, IsoMoney>::new();
    for ClosedDenominationBalanceRow { account_segments: source_segments, balance } in previous_rows {
        let currency = balance.currency().iso_alpha_code.to_string();
        let Some(target_segments) = translated_target_path(&source_segments, &mappings) else {
            continue;
        };
        if !known_target_paths.contains(&target_segments) {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-cec597eafbf1", &[("v0", format!("{:?}", source_segments)), ("v1", format!("{:?}", target_segments))]));
        }
        ensure_known_target_denomination(tx, &target, &target_segments, &currency).await?;
        add_denomination_balance(
            &mut carried,
            &(target_segments, currency),
            balance,
        )?;
    }
    Ok(carried
        .into_iter()
        .map(|((account_segments, _), balance)| ClosedDenominationBalanceRow { account_segments, balance })
        .collect())
}

async fn ensure_known_target_denomination(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
    segments: &[String],
    expected_currency: &str,
) -> Result<(), Status> {
    let target_currency = account_denomination_currency(tx, target, segments).await?;
    ensure_matching_denomination_currency(
        segments,
        expected_currency,
        segments,
        &target_currency,
    )
}

/// Whether a period takes its opening balances from explicit mappings rather
/// than inheriting them by account path.
///
/// A predecessor in another profile leaves no choice, since the two profiles
/// have unrelated account trees. Within one profile the period inherits by path
/// until the first mapping is recorded, and from then on carries only what is
/// mapped. The period close and every live balance preview must agree on this,
/// so both read it from here.
async fn uses_explicit_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
    target_schema_id: i64,
    source_schema_id: i64,
) -> Result<bool, Status> {
    if source_schema_id != target_schema_id {
        return Ok(true);
    }
    has_opening_balance_mappings(tx, target_period_id).await
}

async fn has_opening_balance_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM accounting_period_account_mappings
               WHERE target_period_id = $1
           )"#,
    )
    .bind(target_period_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal_mapping_read)
}

async fn period_activity(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    account_segments: &[String],
    closed_only: bool,
) -> Result<(IsoMoney, IsoMoney), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let account_id = account_id_for_path(tx, &relations, account_segments).await?;
    let accounts = accounts_table(tx, &period.profile_name).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"WITH RECURSIVE descendants AS (
               SELECT id FROM {accounts} WHERE id = $1 AND deleted = FALSE
               UNION ALL
               SELECT child.id
               FROM {accounts} child
               JOIN descendants parent ON child.parent_account_id = parent.id
               WHERE child.deleted = FALSE
           )
           SELECT array_remove(array_agg(DISTINCT journal.currency), NULL) AS currencies,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0) AS debit,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS credit
           FROM {lines} line
           JOIN {ledger} journal ON journal.id = line.journal_entry_id
           WHERE line.account_ref IN (SELECT id FROM descendants)
             AND line.deleted = FALSE
             AND journal.period_start >= $2 AND journal.period_end <= $3
             AND (NOT $4 OR journal.closed_at IS NOT NULL)"#,
        accounts = accounts,
        lines = relations.journal_lines(),
        ledger = relations.general_ledger(),
    )))
    .bind(account_id)
    .bind(period.start.to_sqlx())
    .bind(period.end.to_sqlx())
    .bind(closed_only)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to calculate account activity: {error}")))?;
    let currencies = row.try_get::<Option<Vec<String>>, _>("currencies").map_err(row_error)?.unwrap_or_default();
    if currencies.iter().any(|currency| currency != &period.currency) {
        return Err(crate::error::data_loss("Account activity uses a different book currency"));
    }
    Ok((
        crate::column_types::stored_money::read_money(&row, "debit", &period.currency)?,
        crate::column_types::stored_money::read_money(&row, "credit", &period.currency)?,
    ))
}

async fn period_denomination_activity(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    account_segments: &[String],
    denomination_currency: &str,
    closed_only: bool,
) -> Result<(IsoMoney, IsoMoney), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let account_id = account_id_for_path(tx, &relations, account_segments).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT COALESCE(SUM(COALESCE(line.original_amount, line.amount))
                      FILTER (WHERE line.side = 'debit'), 0) AS debit,
                  COALESCE(SUM(COALESCE(line.original_amount, line.amount))
                      FILTER (WHERE line.side = 'credit'), 0) AS credit,
                  ARRAY_REMOVE(ARRAY_AGG(DISTINCT
                      COALESCE(line.original_currency, journal.currency)), NULL)
                      AS currencies
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE line.account_ref = $1
             AND line.deleted = FALSE
             AND journal.period_start >= $2 AND journal.period_end <= $3
             AND (NOT $4 OR journal.closed_at IS NOT NULL)"#,
        relations.journal_lines(),
        relations.general_ledger(),
    )))
    .bind(account_id)
    .bind(period.start.to_sqlx())
    .bind(period.end.to_sqlx())
    .bind(closed_only)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to calculate account denomination activity: {error}"
        ))
    })?;
    let currencies = row
        .try_get::<Option<Vec<String>>, _>("currencies")
        .map_err(row_error)?
        .unwrap_or_default();
    if let Some(currency) = currencies
        .iter()
        .find(|currency| currency.as_str() != denomination_currency)
    {
        return Err(crate::error::data_loss(format!(
            "Account {:?} is denominated in {denomination_currency}, but contains journal activity in {currency}",
            account_segments
        )));
    }
    Ok((
        crate::column_types::stored_money::read_money(&row, "debit", denomination_currency)?,
        crate::column_types::stored_money::read_money(&row, "credit", denomination_currency)?,
    ))
}

async fn ensure_account_exists(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    segments: &[String],
) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    account_id_for_path(tx, &relations, segments)
        .await
        .map(|_| ())
}

async fn account_denomination_currency(
    tx: &mut Transaction<'_, Postgres>,
    period: &PeriodContext,
    segments: &[String],
) -> Result<String, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, period.schema_id).await?;
    let table = accounts_table(tx, relations.profile_name()).await?;
    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"SELECT denomination_currency
           FROM {table}
           WHERE full_path = $1 AND deleted = FALSE"#,
    )))
    .bind(segments.join("/"))
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to locate account currency: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(tonic::Code::NotFound, "server-template-7894e98db4af", &[("v0", format!("{:?}", segments)), ("v1", format!("{}", relations.profile_name()))])
    })
}

fn ensure_matching_denomination_currency(
    source_segments: &[String],
    source_currency: &str,
    target_segments: &[String],
    target_currency: &str,
) -> Result<(), Status> {
    require_iso_currency_code(source_currency).map_err(crate::error::internal)?;
    require_iso_currency_code(target_currency).map_err(crate::error::internal)?;
    if source_currency == target_currency {
        return Ok(());
    }
    Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-42010a96b7da", &[("v0", format!("{:?}", source_segments)), ("v1", format!("{}", source_currency)), ("v2", format!("{:?}", target_segments)), ("v3", format!("{}", target_currency))]))
}

async fn account_id_for_path(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    segments: &[String],
) -> Result<i64, Status> {
    let table = accounts_table(tx, relations.profile_name()).await?;
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id
           FROM {table}
           WHERE full_path = $1 AND deleted = FALSE"#,
    )))
    .bind(segments.join("/"))
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to locate account: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(tonic::Code::NotFound, "server-template-7894e98db4af", &[("v0", format!("{:?}", segments)), ("v1", format!("{}", relations.profile_name()))])
    })
}

async fn load_period_context(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<PeriodContext, Status> {
    let row = sqlx::query(
        r#"SELECT period.id, period.schema_id, period.period_start, period.period_end,
                  period.status, period.previous_period_id, schema_meta.name AS profile_name,
                  schema_meta.accounting_currency,
                  period.denomination_balances_frozen
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
    )
    .bind(period_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| crate::i18n::status_args(tonic::Code::NotFound, "server-template-c29b65925082", &[("v0", format!("{}", period_id))]))?;
    let currency = row
        .try_get::<Option<String>, _>("accounting_currency")
        .map_err(row_error)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-eb7e445f716e"))?;
    require_iso_currency_code(&currency).map_err(crate::error::internal)?;
    let profile_name: String = row.try_get("profile_name").map_err(row_error)?;
    crate::capabilities::runtime::selection::require_enabled_on(&mut **tx, &profile_name, "accounting").await?;
    Ok(PeriodContext {
        id: row.try_get("id").map_err(row_error)?,
        schema_id: row.try_get("schema_id").map_err(row_error)?,
        start: row
            .try_get::<jiff_sqlx::Date, _>("period_start")
            .map_err(row_error)?
            .to_jiff(),
        end: row
            .try_get::<jiff_sqlx::Date, _>("period_end")
            .map_err(row_error)?
            .to_jiff(),
        status: row.try_get("status").map_err(row_error)?,
        previous_period_id: row.try_get("previous_period_id").map_err(row_error)?,
        profile_name,
        currency,
        denomination_balances_frozen: row
            .try_get("denomination_balances_frozen")
            .map_err(row_error)?,
    })
}

fn ensure_target_is_mutable(target: &PeriodContext) -> Result<(), Status> {
    if target.status == PeriodStatus::Open {
        Ok(())
    } else {
        Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-650c1a31dbc1", &[("v0", format!("{}", target.id))]))
    }
}

pub(super) async fn lock_opening_balance_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_period_id: i64,
) -> Result<(), Status> {
    let lock_name = format!("opening-balance-mappings:{target_period_id}");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock account mappings: {error}")))?;
    Ok(())
}

fn parsed_segments(account: &str, field: &str) -> Result<Vec<String>, Status> {
    AccountPath::parse(account)
        .map(|path| path.segments().to_vec())
        .map_err(|error| crate::i18n::status_args(tonic::Code::InvalidArgument, "server-extra-a20d6afb7c2e", &[("v0", format!("{}", field)), ("detail1", format!("{}", error))]))
}

fn validated_segments(segments: Vec<String>, field: &str) -> Result<Vec<String>, Status> {
    AccountPath::from_segments(segments)
        .map(|path| path.segments().to_vec())
        .map_err(|error| crate::i18n::status_args(tonic::Code::InvalidArgument, "server-extra-a20d6afb7c2e", &[("v0", format!("{}", field)), ("detail1", format!("{}", error))]))
}

fn external_account(segments: Vec<String>) -> Result<String, Status> {
    AccountPath::from_segments(segments)
        .map(|path| path.as_external())
        .map_err(crate::error::internal)
}

fn paths_overlap(left: &[String], right: &[String]) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

fn validate_period_id(period_id: i64) -> Result<(), Status> {
    if period_id > 0 {
        Ok(())
    } else {
        Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-557d463c59d2"))
    }
}

async fn accounts_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<String, Status> {
    let accounts = crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx, profile_name,
    ).await?;
    Ok(accounts.table().to_string())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

fn zero_money(currency: &str) -> Result<IsoMoney, Status> {
    money_from_decimal(Decimal::ZERO, currency).map_err(crate::error::internal)
}

fn money_text(value: IsoMoney) -> String {
    value.amount().normalize().to_string()
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read opening balance data: {error}"))
}

fn internal_start(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to start opening balance transaction: {error}"
    ))
}

fn internal_commit(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to commit opening balance transaction: {error}"
    ))
}

fn internal_mapping_read(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read account mappings: {error}"))
}

#[cfg(test)]
mod tests;
