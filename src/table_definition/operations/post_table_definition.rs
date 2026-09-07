use crate::db::DatabaseContext;
// src/table_definition/operations/post_table_definition.rs

use crate::accounting::{
    CUSTOM_EXCHANGE_RATES_TABLE_NAME, JOURNAL_LINES_TABLE_NAME, LEDGER_ACCOUNTS_TABLE_NAME,
    provision_accounts_system_table, provision_journal_system_table,
    register_accounting_definition, register_accounting_transfer_definition,
};
use crate::catalog::object_naming::{MAX_IDENTIFIER_LENGTH, MAX_TABLE_NAME_LENGTH};
use crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::column_types::money::normalize_currency_code;
use crate::document_data::provision_enabled_invoice_templates_system_table;
use crate::quantity_ledger::{QUANTITY_LEDGER_TABLE_NAME, provision_quantity_ledger_system_table};
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};
use crate::table_definition::models::{
    ACCOUNT_FIELD_TYPE, ACCOUNTING_CREDIT_COLUMN, ACCOUNTING_DEBIT_COLUMN, ACCOUNTING_NAME_COLUMN,
    ACCOUNTING_TAX_POINT_DATE_COLUMN, ACCOUNTING_TRANSFER_COLUMNS, ACCOUNTING_TRANSFER_FIELD_TYPE,
    GeneratedAliases, expand_generated_columns, has_account_column, has_accounting_column,
    has_accounting_transfer_column, is_accounting_transfer_generated_type, link_target,
    is_ledger_backed, map_field_type, validate_ledger_configuration,
};
use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use common::proto::komp_ac::table_definition::{
    PostTableDefinitionRequest, TableDefinitionResponse,
};
use common::search::JOURNAL_TABLE_NAME;
use common::alias::{canonical_alias, canonical_table_name};
use common::system_column::{
    ACCOUNT_API_COLUMN, is_system_column, system_column_name_list, system_column_names,
};
use sqlx::{Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

pub(crate) const TABLE_SCOPE_LOCK_NAMESPACE: i32 = 20_260_812;
pub(crate) const PROFILE_ACCOUNTING_LOCK_NAMESPACE: i32 = TABLE_SCOPE_LOCK_NAMESPACE + 1;

#[derive(Debug)]
pub(crate) struct PreparedTableDefinition {
    profile_name: String,
    global: bool,
    table_name: String,
    stored_columns: Vec<ColumnDefinition>,
    sql_columns: Vec<SqlColumnDefinition>,
    indexes: Vec<String>,
    /// Linked table name and the column naming the link, in column order.
    links: Vec<(String, String)>,
    /// Currency the profile keeps its books in. Individual MONEY columns may use
    /// any currency, and amounts convert to this one when they reach the ledger.
    accounting_currency: Option<String>,
    rate_settings: Option<crate::exchange_rates::settings::PreparedProfileRateSettings>,
    row_display_columns: Vec<String>,
    accounting: bool,
    /// What ACCOUNTING's generated columns ended up being called. Only read
    /// when `accounting` is set, and equal to the default names unless the
    /// request aliased them.
    accounting_columns: AccountingColumnNames,
    accounting_transfer: bool,
    /// The user-owned column whose text value defines an account path.
    account_column: Option<String>,
}

/// The names ACCOUNTING's generated columns carry in this table.
///
/// The posting definition is registered against physical columns, which are
/// found by display name -- so once an alias renames one, this is what says
/// which column is the debit and which is the credit.
#[derive(Debug)]
struct AccountingColumnNames {
    name: String,
    tax_point_date: String,
    debit: String,
    credit: String,
    account: String,
}

impl AccountingColumnNames {
    fn resolve(aliases: &GeneratedAliases) -> Self {
        Self {
            name: aliases.of(ACCOUNTING_NAME_COLUMN).to_string(),
            tax_point_date: aliases.of(ACCOUNTING_TAX_POINT_DATE_COLUMN).to_string(),
            debit: aliases.of(ACCOUNTING_DEBIT_COLUMN).to_string(),
            credit: aliases.of(ACCOUNTING_CREDIT_COLUMN).to_string(),
            account: aliases.of(ACCOUNT_API_COLUMN).to_string(),
        }
    }
}

type SqlColumnDefinition = ManagedColumnDefinition;

pub(crate) fn validate_identifier_format(s: &str, identifier_type: &str) -> Result<(), Status> {
    if s.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} cannot be empty",
            identifier_type
        )));
    }

    if s.starts_with('_') {
        return Err(Status::invalid_argument(format!(
            "{} cannot start with underscore",
            identifier_type
        )));
    }

    if s.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        return Err(Status::invalid_argument(format!(
            "{} cannot start with a number",
            identifier_type
        )));
    }

    let invalid_chars: Vec<char> = s
        .chars()
        .filter(|c| !c.is_ascii_lowercase() && !c.is_ascii_digit() && *c != '_')
        .collect();

    if !invalid_chars.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} contains invalid characters: {:?}. Only lowercase letters, numbers, and underscores are allowed",
            identifier_type, invalid_chars
        )));
    }

    if s.chars().any(|c| c.is_ascii_uppercase()) {
        return Err(Status::invalid_argument(format!(
            "{} contains uppercase letters. Only lowercase letters are allowed",
            identifier_type
        )));
    }

    Ok(())
}

/// A table may not be named after a system column, which would be ambiguous
/// wherever a table and a column are named side by side.
///
/// The `_id` suffix is free: it was reserved when a link's column was built as
/// `<linked_table>_id`, and nothing derives a column name from a table name any
/// more.
fn is_invalid_table_name(table_name: &str) -> bool {
    is_system_column(&common::alias::canonical_table_name(table_name))
}

pub(crate) fn is_reserved_schema(schema_name: &str) -> bool {
    let lower = schema_name.to_lowercase();
    lower == "public" || lower == "information_schema" || lower.starts_with("pg_")
}

pub(crate) fn validate_user_profile(s: &str) -> Result<String, Status> {
    let name = validate_exact_identifier(s, "Profile name")?;
    if name.eq_ignore_ascii_case(GLOBAL_SCHEMA_NAME) || is_reserved_schema(&name) {
        return Err(Status::invalid_argument("Profile name is reserved and cannot be used"));
    }
    Ok(name)
}

pub(crate) fn validate_exact_identifier(s: &str, identifier_type: &str) -> Result<String, Status> {
    if s != s.trim() {
        return Err(Status::invalid_argument(format!(
            "{} cannot have leading or trailing whitespace",
            identifier_type
        )));
    }

    validate_identifier_format(s, identifier_type)?;

    if s.len() > MAX_IDENTIFIER_LENGTH {
        return Err(Status::invalid_argument(format!(
            "{} '{}' exceeds the {} character limit.",
            identifier_type, s, MAX_IDENTIFIER_LENGTH
        )));
    }

    Ok(s.to_string())
}

/// Validates a profile used to resolve an existing table. The internal global
/// scope is selectable by structural tools even though it is intentionally not
/// a valid user-created profile name.
pub(crate) fn validate_profile_scope(s: &str) -> Result<String, Status> {
    if s == GLOBAL_SCHEMA_NAME {
        Ok(s.to_string())
    } else {
        validate_exact_identifier(s, "profile_name")
    }
}

/// Validates a column alias.
///
/// Unlike a table name, an alias may end in `_id`. Nothing generates a column
/// name from a table name any more -- a link is named by its ordinal
/// physically and by whatever the user called it to everyone else -- so the
/// suffix collides with nothing. The generated aliases that do end in `_id`
/// (`source_period_id`, `target_period_id`) are protected by the duplicate
/// column-name check and by `UNIQUE (table_definition_id, canonical_display_name)`.
pub(crate) fn validate_column_alias(alias: &str) -> Result<String, Status> {
    let alias = crate::catalog::aliasing::validate_visible_alias(alias, "Column alias")?;
    let canonical = canonical_alias(&alias);
    if canonical.is_empty() {
        return Err(Status::invalid_argument(
            "Column alias must contain a letter, number, punctuation mark, or non-emoji symbol",
        ));
    }
    if canonical != ACCOUNT_API_COLUMN && is_system_column(&canonical) {
        return Err(Status::invalid_argument(format!(
            "Column alias cannot be a system column name: {}",
            system_column_names()
                .map(|name| format!("'{name}'"))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    Ok(alias)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableIdentifierKind {
    UserTable,
    Reference { label: &'static str },
}

pub(crate) fn validate_table_identifier(
    table_name: &str,
    kind: TableIdentifierKind,
) -> Result<String, Status> {
    let identifier_type = match kind {
        TableIdentifierKind::UserTable => "Table name",
        TableIdentifierKind::Reference { label } => label,
    };
    if table_name.is_empty() {
        return Err(Status::invalid_argument(format!("{} cannot be empty", identifier_type)));
    }
    if table_name != table_name.trim() {
        return Err(Status::invalid_argument(format!(
            "{} cannot have leading or trailing whitespace",
            identifier_type
        )));
    }
    if !table_name.chars().all(|character| {
        character.is_ascii_alphanumeric() || matches!(character, '_' | '-')
    }) {
        return Err(Status::invalid_argument(format!(
            "{} contains invalid characters. Only ASCII letters, numbers, underscores, and hyphens are allowed",
            identifier_type
        )));
    }
    if !table_name
        .chars()
        .next()
        .is_some_and(|character| character.is_ascii_alphanumeric())
        || !table_name
            .chars()
            .last()
            .is_some_and(|character| character.is_ascii_alphanumeric())
    {
        return Err(Status::invalid_argument(format!(
            "{} must start and end with a letter or number",
            identifier_type
        )));
    }

    // A table name is also the prefix of every index name built on the table,
    // so it has to leave room for the longest of them rather than spending the
    // whole identifier limit on itself.
    if table_name.len() > MAX_TABLE_NAME_LENGTH {
        return Err(Status::invalid_argument(format!(
            "{} '{}' exceeds the {} character limit. A table name is shorter than other identifiers because the indexes on its columns are named after it.",
            identifier_type, table_name, MAX_TABLE_NAME_LENGTH
        )));
    }

    let canonical = common::alias::canonical_table_name(table_name);
    if kind == TableIdentifierKind::UserTable
        && matches!(
            canonical.as_str(),
            JOURNAL_TABLE_NAME
                | JOURNAL_LINES_TABLE_NAME
                | QUANTITY_LEDGER_TABLE_NAME
                | LEDGER_ACCOUNTS_TABLE_NAME
        )
    {
        return Err(Status::invalid_argument(format!(
            "Table name '{}' is reserved",
            table_name
        )));
    }

    if is_invalid_table_name(table_name) {
        return Err(Status::invalid_argument(format!(
            "{} cannot be a system column name: {}",
            identifier_type,
            system_column_name_list()
        )));
    }

    Ok(table_name.to_string())
}

pub(crate) fn prepare_table_definition(
    request: PostTableDefinitionRequest,
) -> Result<PreparedTableDefinition, Status> {
    let global = request.global;
    prepare_table_definition_with_scope(request, global)
}

fn prepare_table_definition_with_scope(
    request: PostTableDefinitionRequest,
    global: bool,
) -> Result<PreparedTableDefinition, Status> {
    let accounting_currency = request.accounting_currency.clone();
    let rate_source_id = request.rate_source_id.clone();
    let foreign_currencies = request.foreign_currencies.clone();
    let mut row_display_columns = request.row_display_columns.clone();
    // What the generated columns will be called. Resolved once, up front, so
    // every check below reads the name the table will really carry.
    let aliases = GeneratedAliases::new(&request.generated_aliases)?;
    let profile_name = if global {
        GLOBAL_SCHEMA_NAME.to_string()
    } else {
        validate_user_profile(&request.profile_name)?
    };

    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }

    let table_name = validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if canonical_table_name(&table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
        if global {
            return Err(Status::invalid_argument(
                "custom_exchange_rates must belong to one profile",
            ));
        }
        validate_custom_exchange_rate_columns(&request.columns)?;
    }

    let accounting = has_accounting_column(&request.columns);
    let account = has_account_column(&request.columns);
    let accounting_transfer = has_accounting_transfer_column(&request.columns);
    if global
        && (account
            || accounting
            || accounting_transfer
            || request.columns.iter().any(is_ledger_backed))
    {
        return Err(Status::invalid_argument(
            "Global tables cannot use account, accounting, or ledger-backed columns",
        ));
    }
    if account && (accounting || accounting_transfer) {
        return Err(Status::invalid_argument(
            "ACCOUNTING features can only be used after the profile's ACCOUNT table has been created",
        ));
    }
    let account_columns = request
        .columns
        .iter()
        .filter(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE))
        .collect::<Vec<_>>();
    if account_columns.len() > 1 {
        return Err(Status::invalid_argument(
            "A table can contain only one ACCOUNT column",
        ));
    }
    let account_column = account_columns.first().map(|column| column.name.clone());
    if accounting {
        // Asking for the definition row as a display column means asking for
        // the column it generates to stand for it -- under whatever that column
        // ended up being called.
        for column in &mut row_display_columns {
            if column == "accounting" {
                *column = aliases.of(ACCOUNTING_NAME_COLUMN).to_string();
            }
        }
    }
    if request
        .columns
        .iter()
        .filter(|column| column.field_type.eq_ignore_ascii_case("accounting"))
        .count()
        > 1
    {
        return Err(Status::invalid_argument(
            "A table can contain only one ACCOUNTING definition",
        ));
    }
    if request
        .columns
        .iter()
        .filter(|column| {
            column
                .field_type
                .eq_ignore_ascii_case(ACCOUNTING_TRANSFER_FIELD_TYPE)
        })
        .count()
        > 1
    {
        return Err(Status::invalid_argument(
            "A table can contain only one ACCOUNTING_TRANSFER definition",
        ));
    }
    for definition_name in ["accounting", ACCOUNTING_TRANSFER_FIELD_TYPE] {
        if request.indexes.iter().any(|index| index == definition_name)
            && request.columns.iter().any(|column| {
                column.name == definition_name
                    && column.field_type.eq_ignore_ascii_case(definition_name)
            })
        {
            return Err(Status::invalid_argument(format!(
                "Definition row '{}' cannot be indexed",
                definition_name
            )));
        }
    }
    if let Some(account_column) = &account_column
        && request.indexes.iter().any(|index| index == account_column)
    {
        return Err(Status::invalid_argument(
            "The ACCOUNT column is unique and indexed automatically",
        ));
    }
    for column in &request.columns {
        validate_ledger_configuration(column)?;
    }
    let mut requested_column_names = request
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    if accounting {
        requested_column_names.remove("accounting");
        requested_column_names.extend(
            [
                ACCOUNTING_NAME_COLUMN,
                ACCOUNTING_TAX_POINT_DATE_COLUMN,
                ACCOUNTING_DEBIT_COLUMN,
                ACCOUNTING_CREDIT_COLUMN,
                ACCOUNT_API_COLUMN,
            ]
            .into_iter()
            .map(|generated_name| aliases.of(generated_name).to_string()),
        );
    }
    if accounting_transfer {
        requested_column_names.remove(ACCOUNTING_TRANSFER_FIELD_TYPE);
        requested_column_names.extend(ACCOUNTING_TRANSFER_COLUMNS.into_iter().map(str::to_string));
    }
    let columns = expand_generated_columns(request.columns, &aliases)?;
    // A link is a column like any other, so it is picked out of the column list
    // rather than declared beside it. Two links to one table are simply two
    // columns, which is what lets an invoice name a supplier and a buyer.
    let mut links = Vec::new();
    let mut seen_columns = HashSet::new();
    let mut stored_columns = Vec::new();
    let mut sql_columns = Vec::new();
    for (idx, expanded) in columns.into_iter().enumerate() {
        let generated_from = expanded.generated_from.clone();
        let generated_role = expanded.generated_role;
        let col_def = expanded.definition;
        let col_name = if is_accounting_transfer_generated_type(&col_def.field_type) {
            validate_exact_identifier(&col_def.name, "Column name")?
        } else {
            validate_column_alias(&col_def.name)?
        };
        // The account link keeps its own physical name rather than an ordinal,
        // so it has to be recognised by what it is -- which is the column named
        // by the alias, when one renamed it.
        let accounting_account = accounting && col_name == aliases.of(ACCOUNT_API_COLUMN);

        if !seen_columns.insert(canonical_alias(&col_name)) {
            return Err(Status::invalid_argument(format!(
                "Duplicate column name '{}'",
                col_name
            )));
        }

        map_field_type(&col_def.field_type)?;

        if let Some(linked_table_name) = link_target(&col_def.field_type) {
            if canonical_table_name(&linked_table_name) == canonical_table_name(&table_name) {
                return Err(Status::invalid_argument(format!(
                    "Link '{}' cannot point at the table being created",
                    col_name
                )));
            }
            if canonical_table_name(&linked_table_name) == LEDGER_ACCOUNTS_TABLE_NAME && !accounting_account {
                return Err(Status::invalid_argument(
                    "The account relationship is built into ACCOUNTING and cannot be declared as a link",
                ));
            }
            links.push((linked_table_name, col_name.clone()));
        }

        let is_money = col_def.field_type.eq_ignore_ascii_case("money");
        let rounding = MoneyRounding::try_from(col_def.rounding)
            .map_err(|_| Status::invalid_argument("Invalid money rounding value"))?;
        if !is_money && rounding != MoneyRounding::None {
            return Err(Status::invalid_argument(format!(
                "Money settings can only be applied to MONEY column '{}'",
                col_name
            )));
        }
        let currency = if is_money {
            if col_def.currency.is_empty() {
                return Err(Status::invalid_argument(format!(
                    "Currency is required for MONEY column '{}'",
                    col_name
                )));
            }
            Some(normalize_currency_code(&col_def.currency)?)
        } else {
            if !col_def.currency.is_empty() {
                return Err(Status::invalid_argument(format!(
                    "Currency can only be applied to MONEY column '{}'",
                    col_name
                )));
            }
            None
        };
        let required = col_def.required
            || col_def.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE)
            || (canonical_table_name(&table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME && col_name != "note")
            || (accounting
                && (col_name == aliases.of(ACCOUNTING_TAX_POINT_DATE_COLUMN)
                    || col_name == aliases.of(ACCOUNT_API_COLUMN)));
        sql_columns.push(SqlColumnDefinition {
            ordinal: (idx + 1) as i32,
            display_name: col_name.clone(),
            // Resolved from a display name to the parent's physical column
            // below, once every column has one.
            generated_from_display_name: generated_from,
            generated_role,
            physical_name: if accounting_account {
                "account_id".to_string()
            } else {
                (idx + 1).to_string()
            },
            field_type: col_def.field_type.clone(),
            rounding,
            currency,
            required,
            quantity_ledger: col_def.quantity_ledger,
            boolean_ledger: col_def.boolean_ledger,
        });
        stored_columns.push(ColumnDefinition {
            name: col_name,
            field_type: col_def.field_type,
            rounding: rounding.into(),
            quantity_ledger: col_def.quantity_ledger,
            currency: col_def.currency,
            required,
            boolean_ledger: col_def.boolean_ledger,
            linked_value: None,
        });
    }

    // "id" is no longer spelled out: an empty list already says a row is
    // identified by its id alone, so naming it is a contradiction.
    let mut seen_display_columns = HashSet::new();
    for column in &row_display_columns {
        if column == "id" {
            return Err(Status::invalid_argument(
                "Row display columns cannot include 'id'; leave them empty to \
                 identify rows by id alone",
            ));
        }
        if !requested_column_names.contains(column) {
            return Err(Status::invalid_argument(format!(
                "Row display column '{}' does not exist in the table definition",
                column
            )));
        }
        if !seen_display_columns.insert(column.clone()) {
            return Err(Status::invalid_argument(format!(
                "Row display column '{}' is listed more than once",
                column
            )));
        }
    }

    let accounting_currency = if accounting_currency.is_empty() {
        None
    } else {
        Some(normalize_currency_code(&accounting_currency)?)
    };
    let rate_settings = match (accounting_currency.as_deref(), rate_source_id.as_str()) {
        (Some(accounting_currency), source_id) if !source_id.is_empty() => Some(
            crate::exchange_rates::settings::prepare_profile_rate_settings(
                accounting_currency,
                source_id,
                &foreign_currencies,
            )?,
        ),
        (None, "") if foreign_currencies.is_empty() => None,
        (Some(_), "") => None,
        _ => {
            return Err(Status::invalid_argument(
                "accounting_currency and rate_source_id must be supplied together",
            ));
        }
    };

    let mut seen_indexes = HashSet::new();
    let mut indexes = Vec::new();
    for idx in request.indexes {
        let idx_name = validate_column_alias(&idx)?;

        if !seen_indexes.insert(idx_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate index '{}'",
                idx_name
            )));
        }

        if links.iter().any(|(_, name)| name == &idx_name) {
            return Err(Status::invalid_argument(format!(
                "Link '{}' is indexed automatically",
                idx_name
            )));
        }

        if !requested_column_names.contains(&idx_name) {
            return Err(Status::invalid_argument(format!(
                "Index column '{}' not found",
                idx_name
            )));
        }

        indexes.push(idx_name);
    }

    Ok(PreparedTableDefinition {
        profile_name,
        global,
        table_name,
        stored_columns,
        sql_columns,
        indexes,
        links,
        accounting_currency,
        rate_settings,
        row_display_columns,
        accounting,
        accounting_columns: AccountingColumnNames::resolve(&aliases),
        accounting_transfer,
        account_column,
    })
}

pub async fn post_table_definition(
    db_pool: &DatabaseContext,
    request: PostTableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    if canonical_table_name(&request.table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
        return Err(Status::failed_precondition(
            "custom_exchange_rates must be created with CreateCustomExchangeRatesTable",
        ));
    }
    if request
        .columns
        .iter()
        .any(super::link_column_projection::has_linked_value)
    {
        return super::link_column_projection::post_table_definition(db_pool, request).await;
    }
    let prepared = prepare_table_definition(request)?;

    save_table_definition(db_pool, prepared).await
}

async fn save_table_definition(
    db_pool: &DatabaseContext,
    prepared: PreparedTableDefinition,
) -> Result<TableDefinitionResponse, Status> {
    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to start transaction: {}", e)))?;

    match execute_table_definition(&mut tx, prepared).await {
        Ok(response) => {
            schema_change.commit(tx).await.map_err(|e| {
                crate::error::internal(format!("Failed to commit transaction: {}", e))
            })?;
            Ok(response)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

pub(crate) async fn execute_table_definition(
    tx: &mut Transaction<'_, Postgres>,
    prepared: PreparedTableDefinition,
) -> Result<TableDefinitionResponse, Status> {
    let PreparedTableDefinition {
        profile_name,
        global,
        table_name,
        stored_columns,
        sql_columns,
        indexes,
        links,
        accounting_currency,
        rate_settings,
        row_display_columns,
        accounting,
        accounting_columns,
        accounting_transfer,
        account_column,
    } = prepared;
    let uses_quantity_ledger = sql_columns.iter().any(|column| column.quantity_ledger);

    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(TABLE_SCOPE_LOCK_NAMESPACE)
        .bind(canonical_table_name(&table_name))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock table scope: {error}")))?;

    let existing_schema = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Schema lookup failed: {}", e)))?;

    let schema_id = existing_schema;

    let conflicting_scope = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definitions definition
               JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
               WHERE definition.canonical_table_name = $1
                 AND definition.deleted = FALSE
                 AND definition.is_global <> $2
           )"#,
    )
    .bind(canonical_table_name(&table_name))
    .bind(global)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table-scope lookup failed: {error}")))?;
    if conflicting_scope {
        return Err(Status::already_exists(format!(
            "Table '{table_name}' already exists in the other table scope"
        )));
    }

    let profile_is_new = schema_id.is_none();
    let schema_id = match schema_id {
        Some(schema_id) => schema_id,
        None => {
            let schema_id = sqlx::query_scalar::<_, i64>(
                "INSERT INTO schemas (name, accounting_currency) VALUES ($1, $2)
                 ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
                 RETURNING id",
            )
            .bind(&profile_name)
            .bind((!global).then_some(accounting_currency.as_deref()).flatten())
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Schema error: {}", e)))?;
            schema_id
        }
    };
    // Record the future books' currency with the profile so accounting can be
    // provisioned lazily when its ACCOUNT catalogue is eventually created.
    if !global && profile_is_new && rate_settings.is_none() {
        return Err(Status::invalid_argument(format!(
            "Creating profile '{profile_name}' requires accounting_currency and an initial rate source"
        )));
    }
    if !global && profile_is_new {
        crate::exchange_rates::settings::insert_initial_currencies(
            tx,
            schema_id,
            rate_settings.as_ref().ok_or_else(|| {
                crate::error::internal("Validated profile rate settings are missing")
            })?,
        )
        .await?;
        provision_enabled_invoice_templates_system_table(tx, schema_id, &profile_name).await?;
    }
    if !global && account_column.is_some() {
        provision_journal_system_table(
            tx,
            schema_id,
            &profile_name,
            accounting_currency.as_deref(),
        )
        .await?;
        provision_accounts_system_table(tx, schema_id, &profile_name).await?;
    }
    if !global && (profile_is_new || uses_quantity_ledger) {
        provision_quantity_ledger_system_table(tx, schema_id, &profile_name).await?;
    }
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(PROFILE_ACCOUNTING_LOCK_NAMESPACE)
        .bind(&profile_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to lock profile accounting definition: {error}"
            ))
        })?;
    if accounting || accounting_transfer {
        crate::accounting::require_account_catalog(tx, schema_id).await?;
    }
    if accounting {
        let exists = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (
                   SELECT 1 FROM table_accounting_definitions accounting_definition
                   JOIN table_definitions definition
                     ON definition.id = accounting_definition.table_definition_id
                   WHERE definition.schema_id = $1
               )"#,
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Accounting definition lookup failed: {error}"))
        })?;
        if exists {
            return Err(Status::already_exists(
                "A profile can contain only one ACCOUNTING definition",
            ));
        }
    }
    // ACCOUNTING's account link targets the managed accounts table provisioned
    // when the profile's ACCOUNT catalogue was created.
    let mut resolved_links = Vec::new();
    for (linked_table_name, link_name) in links {
        let linked_table = sqlx::query_scalar::<_, i64>(
            r#"SELECT definition.id
               FROM table_definitions definition
               WHERE definition.canonical_table_name = $2
                 AND definition.deleted = FALSE
                 AND (definition.schema_id = $1 OR (definition.is_global = TRUE AND $3 = FALSE))
               ORDER BY definition.is_global ASC
               LIMIT 1"#,
        )
        .bind(schema_id)
        .bind(canonical_table_name(&linked_table_name))
        .bind(global)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Linked table lookup failed: {}", e)))?;
        let linked_id = linked_table.ok_or_else(|| {
            Status::not_found(format!("Linked table {} not found", linked_table_name))
        })?;
        resolved_links.push((linked_id, link_name));
    }
    let managed_table = ManagedTableDefinition {
        schema_id,
        global,
        profile_name,
        table_name,
        stored_columns,
        columns: sql_columns,
        indexes,
        links: resolved_links,
        accounting_transfer,
        row_display_columns,
        table_kind: ManagedTableKind::Dynamic,
    };
    let created_table = create_managed_table(tx, &managed_table).await?;

    if canonical_table_name(&managed_table.table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
        crate::exchange_rates::constrain_custom_rate_table(
            tx,
            &managed_table.profile_name,
            created_table.table_definition_id,
        )
        .await?;
    }

    if let Some(account_column) = &account_column {
        crate::accounting::register_account_catalog(
            tx,
            schema_id,
            &managed_table.profile_name,
            created_table.table_definition_id,
            &managed_table.table_name,
            account_column,
        )
        .await?;
    }

    if accounting {
        let physical_column = |display_name: &str| {
            managed_table
                .columns
                .iter()
                .find(|column| column.display_name == display_name)
                .map(|column| column.physical_name.as_str())
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Generated accounting column '{}' is missing",
                        display_name
                    ))
                })
        };
        register_accounting_definition(
            tx,
            created_table.table_definition_id,
            physical_column(&accounting_columns.name)?,
            physical_column(&accounting_columns.account)?,
            physical_column(&accounting_columns.tax_point_date)?,
            physical_column(&accounting_columns.debit)?,
            physical_column(&accounting_columns.credit)?,
        )
        .await?;
    }

    if accounting_transfer {
        let physical_columns = ACCOUNTING_TRANSFER_COLUMNS
            .iter()
            .map(|display_name| {
                managed_table
                    .columns
                    .iter()
                    .find(|column| column.display_name == *display_name)
                    .map(|column| column.physical_name.clone())
                    .ok_or_else(|| {
                        crate::error::internal(format!(
                            "Generated accounting transfer column '{}' is missing",
                            display_name
                        ))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        register_accounting_transfer_definition(
            tx,
            created_table.table_definition_id,
            &physical_columns,
        )
        .await?;
    }

    crate::accounting::periods::revaluation::validate_catalogue(tx, &managed_table.profile_name, created_table.table_definition_id).await?;
    Ok(TableDefinitionResponse {
        success: true,
        sql: format!(
            "{}\n{}",
            created_table.create_sql,
            created_table.index_sql.join("\n")
        ),
    })
}

fn validate_custom_exchange_rate_columns(columns: &[ColumnDefinition]) -> Result<(), Status> {
    const REQUIRED_COLUMNS: [(&str, &str); 6] = [
        ("rate_date", "date"),
        ("accounting_currency", "text"),
        ("accounting_units", "numeric"),
        ("foreign_currency", "text"),
        ("foreign_units", "numeric"),
        ("note", "text"),
    ];
    if columns.len() != REQUIRED_COLUMNS.len()
        || REQUIRED_COLUMNS.iter().any(|(name, field_type)| {
            !columns.iter().any(|column| {
                column.name == *name && column.field_type.eq_ignore_ascii_case(field_type)
            })
        })
    {
        return Err(Status::invalid_argument(
            "custom_exchange_rates must define exactly the direct quote fields and note",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::komp_ac::table_definition::GeneratedColumnAlias;

    #[test]
    fn existing_table_scope_accepts_only_the_internal_global_profile() {
        assert_eq!(
            validate_profile_scope(GLOBAL_SCHEMA_NAME).unwrap(),
            GLOBAL_SCHEMA_NAME
        );
        assert_eq!(validate_profile_scope("billing").unwrap(), "billing");
        assert!(validate_profile_scope("_private").is_err());
    }

    #[test]
    fn user_profiles_cannot_claim_the_builtin_global_name() {
        for name in ["global", "Global", "GLOBAL"] {
            assert!(validate_user_profile(name).is_err());
        }
        assert_eq!(validate_user_profile("billing").unwrap(), "billing");
        let mut request = money_request();
        request.profile_name = "global".into();
        assert!(prepare_table_definition(request.clone()).is_err());
        request.global = true;
        assert!(prepare_table_definition(request).is_ok());
    }

    fn money_request() -> PostTableDefinitionRequest {
        PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_columns: Vec::new(),
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "money".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn money_definition_uses_unconstrained_numeric_and_currency() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "money".into(),
                rounding: MoneyRounding::HalfUp.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                linked_value: None,
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].currency.as_deref(), Some("EUR"));
        assert_eq!(
            map_field_type(&prepared.sql_columns[0].field_type).unwrap(),
            "NUMERIC"
        );
        assert_eq!(prepared.sql_columns[0].rounding, MoneyRounding::HalfUp);
    }

    #[test]
    fn column_names_are_display_aliases_when_creating_a_table() {
        let display_name = "Číslo faktúry (€)";
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            columns: vec![ColumnDefinition {
                name: display_name.into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            indexes: vec![display_name.into()],
            row_display_columns: vec![display_name.into()],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].physical_name, "1");
        assert_eq!(prepared.sql_columns[0].display_name, display_name);
        assert_eq!(prepared.stored_columns[0].name, display_name);
        assert_eq!(prepared.indexes, [display_name]);
        assert_eq!(prepared.row_display_columns, [display_name]);
    }

    #[test]
    fn required_link_is_preserved_in_table_definition() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            columns: vec![ColumnDefinition {
                name: "customer".into(),
                field_type: "link(customer)".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: true,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert!(prepared.sql_columns[0].required);
        assert!(prepared.stored_columns[0].required);
    }

    #[test]
    fn account_is_a_required_bigint_reference_with_a_public_name() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "chart".into(),
            columns: vec![ColumnDefinition {
                name: "c_uctu".into(),
                field_type: ACCOUNT_FIELD_TYPE.into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.account_column.as_deref(), Some("c_uctu"));
        assert_eq!(prepared.sql_columns.len(), 2);
        assert_eq!(prepared.stored_columns.len(), 2);
        assert_eq!(prepared.stored_columns[1].name, "Account currency");
        assert_eq!(prepared.stored_columns[1].field_type, "account_currency");
        assert!(!prepared.stored_columns[1].required);
        assert_eq!(prepared.sql_columns[0].field_type, ACCOUNT_FIELD_TYPE);
        assert_eq!(
            map_field_type(&prepared.sql_columns[0].field_type).unwrap(),
            "BIGINT"
        );
        assert!(prepared.sql_columns[0].required);
        assert!(prepared.stored_columns[0].required);
    }

    #[test]
    fn account_and_accounting_cannot_be_bootstrapped_in_one_table() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "chart".into(),
            columns: vec![
                ColumnDefinition {
                    name: "code".into(),
                    field_type: ACCOUNT_FIELD_TYPE.into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "accounting".into(),
                    field_type: "accounting".into(),
                    currency: "EUR".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(
            error
                .message()
                .contains("after the profile's ACCOUNT table")
        );
    }

    fn custom_rate_columns() -> Vec<ColumnDefinition> {
        vec![
            ColumnDefinition {
                name: "rate_date".into(),
                field_type: "date".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "accounting_currency".into(),
                field_type: "text".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "accounting_units".into(),
                field_type: "numeric".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "foreign_currency".into(),
                field_type: "text".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "foreign_units".into(),
                field_type: "numeric".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "note".into(),
                field_type: "text".into(),
                ..Default::default()
            },
        ]
    }

    #[test]
    fn administrator_defined_custom_rates_have_the_fixed_public_shape() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: CUSTOM_EXCHANGE_RATES_TABLE_NAME.into(),
            columns: custom_rate_columns(),
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns.len(), 6);
        for expected in custom_rate_columns() {
            let column = prepared.sql_columns.iter()
                .find(|column| column.display_name == expected.name)
                .expect("custom-rate column must exist");
            assert_eq!(column.field_type, expected.field_type);
            assert_eq!(column.required, expected.name != "note", "{} required flag", expected.name);
        }
    }

    #[test]
    fn custom_rates_reject_the_wrong_shape_and_global_scope() {
        let malformed = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: CUSTOM_EXCHANGE_RATES_TABLE_NAME.into(),
            columns: vec![ColumnDefinition {
                name: "currency".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(malformed.code(), tonic::Code::InvalidArgument);
        assert!(malformed.message().contains("must define exactly"));

        let global = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: GLOBAL_SCHEMA_NAME.into(),
            table_name: CUSTOM_EXCHANGE_RATES_TABLE_NAME.into(),
            columns: custom_rate_columns(),
            global: true,
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(global.code(), tonic::Code::InvalidArgument);
        assert!(global.message().contains("must belong to one profile"));
    }

    #[test]
    fn accounting_currency_is_independent_of_the_tables_own_money_currency() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                currency: "USD".into(),
                ..money_request().columns[0].clone()
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].currency.as_deref(), Some("USD"));
        assert_eq!(prepared.accounting_currency.as_deref(), Some("EUR"));
    }

    #[test]
    fn money_columns_in_one_table_can_use_different_currencies() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            columns: vec![
                ColumnDefinition {
                    name: "receivable".into(),
                    currency: "EUR".into(),
                    ..money_request().columns[0].clone()
                },
                ColumnDefinition {
                    name: "settlement".into(),
                    currency: "USD".into(),
                    ..money_request().columns[0].clone()
                },
            ],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].currency.as_deref(), Some("EUR"));
        assert_eq!(prepared.sql_columns[1].currency.as_deref(), Some("USD"));
    }

    #[test]
    fn a_table_without_money_columns_still_states_the_accounting_currency() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "label".into(),
                field_type: "TEXT".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.accounting_currency.as_deref(), Some("EUR"));
    }

    #[test]
    fn accounting_currency_must_be_a_known_iso_code() {
        for currency in ["eur", " EUR", "AAA", "EURO"] {
            assert!(
                prepare_table_definition(PostTableDefinitionRequest {
                    accounting_currency: currency.into(),
                    ..money_request()
                })
                .is_err(),
                "unexpectedly accepted {currency:?}"
            );
        }
    }

    #[test]
    fn money_definition_requires_currency() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            columns: vec![ColumnDefinition {
                currency: String::new(),
                ..money_request().columns[0].clone()
            }],
            ..money_request()
        })
        .err()
        .unwrap();
        assert_eq!(
            error.message(),
            "Currency is required for MONEY column 'total'"
        );
    }

    /// An alias renames the generated column everywhere the table describes
    /// itself: the column list, the display columns, and the posting
    /// definition's view of which column is which.
    #[test]
    fn accounting_columns_are_created_under_their_aliases() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            // The definition row stands for the column it generates, so this
            // has to follow that column to its new name.
            row_display_columns: vec!["accounting".into()],
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                linked_value: None,
            }],
            generated_aliases: vec![
                GeneratedColumnAlias {
                    generated_name: ACCOUNTING_NAME_COLUMN.into(),
                    alias: "popis".into(),
                },
                GeneratedColumnAlias {
                    generated_name: ACCOUNTING_DEBIT_COLUMN.into(),
                    alias: "md".into(),
                },
                GeneratedColumnAlias {
                    generated_name: ACCOUNT_API_COLUMN.into(),
                    alias: "ucet".into(),
                },
            ],
            ..Default::default()
        })
        .unwrap();

        assert!(prepared.accounting);
        assert_eq!(prepared.row_display_columns, vec!["popis".to_string()]);
        assert_eq!(prepared.accounting_columns.name, "popis");
        assert_eq!(prepared.accounting_columns.debit, "md");
        assert_eq!(prepared.accounting_columns.credit, ACCOUNTING_CREDIT_COLUMN);

        // The account link keeps its own physical name and its FK, which are
        // what it is rather than what it is called.
        assert_eq!(
            prepared.links,
            vec![(LEDGER_ACCOUNTS_TABLE_NAME.to_string(), "ucet".to_string())]
        );
        let account = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == "ucet")
            .expect("the account link is created under its alias");
        assert_eq!(account.physical_name, "account_id");
        assert_eq!(account.field_type, "link(ledger_accounts)");
        assert!(account.required, "a row must still name its account");

        // Required-ness follows the column, not the default name.
        let tax_point_date = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == ACCOUNTING_TAX_POINT_DATE_COLUMN)
            .expect("the tax point date keeps its name here");
        assert!(tax_point_date.required);
    }

    /// The aliases are what the posting definition is registered against, so a
    /// name that is not really generated has to fail before anything is
    /// created rather than silently leaving the default in place.
    #[test]
    fn an_alias_for_a_column_accounting_does_not_generate_is_refused() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                linked_value: None,
            }],
            generated_aliases: vec![GeneratedColumnAlias {
                generated_name: "balance".into(),
                alias: "zostatok".into(),
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(
            error.message().contains("No column named 'balance'"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn accounting_needs_no_manual_account_link() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_columns: vec!["name".into()],
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert!(prepared.accounting);
        assert_eq!(
            prepared.links,
            vec![(
                LEDGER_ACCOUNTS_TABLE_NAME.to_string(),
                ACCOUNT_API_COLUMN.to_string()
            )]
        );
        let account = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == ACCOUNT_API_COLUMN)
            .expect("ACCOUNTING must generate an account link");
        assert_eq!(account.physical_name, "account_id");
        assert_eq!(account.field_type, "link(ledger_accounts)");
        assert!(account.required);
        let tax_point_date = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == ACCOUNTING_TAX_POINT_DATE_COLUMN)
            .expect("ACCOUNTING must generate a tax point date");
        assert_eq!(tax_point_date.field_type, "date");
        assert!(tax_point_date.required);
    }

    #[test]
    fn accounting_transfer_prepares_twelve_managed_columns() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "period_transfers".into(),
            columns: vec![ColumnDefinition {
                name: "accounting_transfer".into(),
                field_type: "accounting_transfer".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert!(prepared.accounting_transfer);
        assert_eq!(prepared.stored_columns.len(), 12);
        assert_eq!(
            prepared
                .stored_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ACCOUNTING_TRANSFER_COLUMNS
        );
    }

    #[test]
    fn creation_only_definition_rows_cannot_be_indexed() {
        for (definition_name, currency) in
            [("accounting", "EUR"), (ACCOUNTING_TRANSFER_FIELD_TYPE, "")]
        {
            let error = prepare_table_definition(PostTableDefinitionRequest {
                profile_name: "default".into(),
                table_name: "journal_rows".into(),
                columns: vec![ColumnDefinition {
                    name: definition_name.into(),
                    field_type: definition_name.into(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: currency.into(),
                    required: false,
                    linked_value: None,
                }],
                indexes: vec![definition_name.into()],
                ..Default::default()
            })
            .unwrap_err();

            assert_eq!(
                error.message(),
                format!("Definition row '{}' cannot be indexed", definition_name)
            );
        }
    }

    #[test]
    fn accounting_rejects_a_manually_configured_accounts_link() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_columns: vec!["name".into()],
            columns: vec![
                ColumnDefinition {
                    name: "accounting".into(),
                    field_type: "accounting".into(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: "EUR".to_string(),
                    required: false,
                    linked_value: None,
                },
                ColumnDefinition {
                    name: "ucet".into(),
                    field_type: "link(ledger_accounts)".into(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                    required: false,
                    linked_value: None,
                },
            ],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "The account relationship is built into ACCOUNTING and cannot be declared as a link"
        );
    }

    #[test]
    fn accepts_an_existing_user_column_as_the_row_display_column() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.row_display_columns, ["name"]);
    }

    #[test]
    fn accepts_several_display_columns_in_the_order_given() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into(), "ico".into()],
            columns: vec![
                ColumnDefinition {
                    name: "ico".into(),
                    field_type: "text".into(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                    required: false,
                    linked_value: None,
                },
                ColumnDefinition {
                    name: "name".into(),
                    field_type: "text".into(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                    required: false,
                    linked_value: None,
                },
            ],
            ..Default::default()
        })
        .unwrap();

        // Selection order, not column order: it is what the label reads as.
        assert_eq!(prepared.row_display_columns, ["name", "ico"]);
    }

    #[test]
    fn rejects_id_among_the_display_columns() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["id".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert!(error.message().contains("cannot include 'id'"));
    }

    #[test]
    fn rejects_a_display_column_listed_twice() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into(), "name".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert!(error.message().contains("listed more than once"));
    }

    /// `journal_id` is an ordinary name. It reads back as a result-set alias
    /// inside journal queries, which never see a user column's alias, and a
    /// user column is stored under its ordinal either way.
    #[test]
    fn accepts_journal_id_as_a_stored_user_column() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_columns: Vec::new(),
            columns: vec![ColumnDefinition {
                name: "journal_id".into(),
                field_type: "bigint".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].display_name, "journal_id");
        assert_eq!(prepared.sql_columns[0].physical_name, "1");
    }

    #[test]
    fn reserves_the_journal_search_table_name() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: JOURNAL_TABLE_NAME.into(),
            row_display_columns: Vec::new(),
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.message(), "Table name 'general_ledger' is reserved");
    }

    #[test]
    fn rejects_a_missing_row_display_column() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["missing".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "Row display column 'missing' does not exist in the table definition"
        );
    }

    fn link_column(name: &str, linked_table: &str) -> ColumnDefinition {
        ColumnDefinition {
            name: name.into(),
            field_type: format!("link({linked_table})"),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
            required: false,
            linked_value: None,
        }
    }

    /// An invoice needs a supplier and a buyer, both naming a company in
    /// `adresar`. Each is a column, so naming them apart is all it takes.
    #[test]
    fn a_table_can_link_to_the_same_table_twice() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "faktura".into(),
            columns: vec![
                link_column("dodavatel", "adresar"),
                link_column("odberatel", "adresar"),
            ],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(
            prepared.links,
            vec![
                ("adresar".to_string(), "dodavatel".to_string()),
                ("adresar".to_string(), "odberatel".to_string()),
            ]
        );
    }

    /// A link is physically named by its ordinal like every other column, which
    /// is what leaves the name free to be an alias the user can rename.
    #[test]
    fn a_link_is_named_by_its_ordinal_and_aliased_by_its_name() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "faktura".into(),
            columns: vec![link_column("dodavatel", "adresar")],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].physical_name, "1");
        assert_eq!(prepared.sql_columns[0].display_name, "dodavatel");
        assert_eq!(prepared.sql_columns[0].field_type, "link(adresar)");
    }

    /// Two columns cannot share a name, and a link is a column, so this is the
    /// same rule that already governs the rest of them.
    #[test]
    fn two_links_cannot_share_one_name() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "faktura".into(),
            columns: vec![
                link_column("dodavatel", "adresar"),
                link_column("dodavatel", "sklad"),
            ],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.message(), "Duplicate column name 'dodavatel'");
    }

    #[test]
    fn a_table_cannot_link_to_itself() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "faktura".into(),
            columns: vec![link_column("predchodca", "faktura")],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "Link 'predchodca' cannot point at the table being created"
        );
    }

    /// Links are indexed when they are created, so asking for one again is a
    /// mistake worth reporting rather than a duplicate index to build.
    #[test]
    fn a_link_cannot_be_indexed_by_hand() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "faktura".into(),
            columns: vec![link_column("dodavatel", "adresar")],
            indexes: vec!["dodavatel".into()],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.message(), "Link 'dodavatel' is indexed automatically");
    }
}
