use crate::tables_data::write_transaction;
use crate::db::DatabaseContext;
// src/table_definition/operations/post_table_definition.rs

use crate::catalog::shared::object_naming::{MAX_IDENTIFIER_LENGTH, MAX_TABLE_NAME_LENGTH};
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::column_types::money::normalize_currency_code;
use crate::ledgers::numeric::{QUANTITY_LEDGER_TABLE_NAME, provision_quantity_ledger_system_table};
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};
use crate::table_definition::models::{
    ColumnDeclaration, GeneratedAliases, TableDefinitionRequest,
    expand_generated_columns_with_modules, is_ledger_backed, validate_ledger_configuration,
    validate_unique_configuration,
};
use common::alias::{canonical_alias, canonical_table_name};
use common::proto::kompress::table_definition::MoneyRounding;
use common::proto::kompress::table_definition::{
    PostTableDefinitionRequest, TableDefinitionResponse,
};
use common::system_column::{is_system_column, system_column_name_list, system_column_names};
use sqlx::{Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

pub(crate) const TABLE_SCOPE_LOCK_NAMESPACE: i32 = 20_260_812;

#[derive(Debug)]
pub(crate) struct PreparedTableDefinition {
    profile_name: String,
    global: bool,
    table_name: String,
    default_currency: Option<String>,
    stored_columns: Vec<ColumnDeclaration>,
    sql_columns: Vec<SqlColumnDefinition>,
    indexes: Vec<String>,
    unique_groups: Vec<common::proto::kompress::table_definition::UniqueGroup>,
    /// Linked table name and the column naming the link, in column order.
    links: Vec<(String, String)>,
    row_display_columns: Vec<String>,
    capability_state: Vec<crate::capabilities::ModuleDefinition>,
    required_modules: Vec<&'static str>,
    prepared_modules: Vec<&'static str>,
    ledger_postings: Vec<crate::ledgers::posting::DeclaredPosting>,
    table_kind: ManagedTableKind,
    pub(super) recipe_columns: Vec<common::proto::kompress::table_definition::ColumnDefinition>,
    recipe_aliases: Vec<common::proto::kompress::table_definition::GeneratedColumnAlias>,
}

impl PreparedTableDefinition {
    /// Creates the table as a system table whose rows stay editable.
    pub(crate) fn system_editable(mut self) -> Self {
        self.table_kind = ManagedTableKind::SystemEditable;
        self
    }
}

type SqlColumnDefinition = ManagedColumnDefinition;

pub(crate) fn validate_identifier_format(s: &str, identifier_type: &str) -> Result<(), Status> {
    if s.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-771394918cac",
            &[("v0", format!("{}", identifier_type))],
        ));
    }

    if s.starts_with('_') {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-fc35d4162989",
            &[("v0", format!("{}", identifier_type))],
        ));
    }

    if s.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-31f41663aac2",
            &[("v0", format!("{}", identifier_type))],
        ));
    }

    let invalid_chars: Vec<char> = s
        .chars()
        .filter(|c| !c.is_ascii_lowercase() && !c.is_ascii_digit() && *c != '_')
        .collect();

    if !invalid_chars.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-16269c449b23",
            &[
                ("v0", format!("{}", identifier_type)),
                ("v1", format!("{:?}", invalid_chars)),
            ],
        ));
    }

    if s.chars().any(|c| c.is_ascii_uppercase()) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3570e8f20791",
            &[("v0", format!("{}", identifier_type))],
        ));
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    Ok(name)
}

pub(crate) fn validate_exact_identifier(s: &str, identifier_type: &str) -> Result<String, Status> {
    if s != s.trim() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c5651b5ba5c6",
            &[("v0", format!("{}", identifier_type))],
        ));
    }

    validate_identifier_format(s, identifier_type)?;

    if s.len() > MAX_IDENTIFIER_LENGTH {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-aa679e2c75e2",
            &[
                ("v0", format!("{}", identifier_type)),
                ("v1", format!("{}", s)),
                ("v2", format!("{}", MAX_IDENTIFIER_LENGTH)),
            ],
        ));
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
    let alias = crate::catalog::shared::aliasing::validate_visible_alias(alias, "Column alias")?;
    let canonical = canonical_alias(&alias);
    if canonical.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-fd82c9aaced2",
        ));
    }
    if is_system_column(&canonical)
        && !crate::capabilities::registry().allows_system_column_alias(&canonical)
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ee0e6f2e1256",
            &[(
                "v0",
                format!(
                    "{}",
                    system_column_names()
                        .map(|name| format!("'{name}'"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )],
        ));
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
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-771394918cac",
            &[("v0", format!("{}", identifier_type))],
        ));
    }
    if table_name != table_name.trim() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c5651b5ba5c6",
            &[("v0", format!("{}", identifier_type))],
        ));
    }
    if !table_name
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-113405ff0423",
            &[("v0", format!("{}", identifier_type))],
        ));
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
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d832080603c1",
            &[("v0", format!("{}", identifier_type))],
        ));
    }

    let max_length = match kind {
        TableIdentifierKind::UserTable => MAX_TABLE_NAME_LENGTH,
        TableIdentifierKind::Reference { .. } => MAX_IDENTIFIER_LENGTH,
    };
    if table_name.len() > max_length {
        let explanation = if kind == TableIdentifierKind::UserTable {
            " A table name is shorter than other identifiers because the indexes on its columns are named after it."
        } else {
            ""
        };
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-66bdc3b1036e",
            &[
                ("v0", format!("{}", identifier_type)),
                ("v1", format!("{}", table_name)),
                ("v2", format!("{}", max_length)),
                ("v3", format!("{}", explanation)),
            ],
        ));
    }

    let canonical = common::alias::canonical_table_name(table_name);
    if kind == TableIdentifierKind::UserTable
        && (canonical == QUANTITY_LEDGER_TABLE_NAME
            || crate::capabilities::registry().reserved_table(&canonical))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ce92e6fe66de",
            &[("v0", format!("{}", table_name))],
        ));
    }

    if is_invalid_table_name(table_name) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d51fe90bc2a6",
            &[
                ("v0", format!("{}", identifier_type)),
                ("v1", format!("{}", system_column_name_list())),
            ],
        ));
    }

    Ok(table_name.to_string())
}

pub(crate) fn resolve_money_currency(
    explicit: Option<&str>,
    default_currency: Option<&str>,
    column_name: &str,
) -> Result<String, Status> {
    let currency = explicit.or(default_currency).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-927d43609d25",
            &[("v0", format!("{}", column_name))],
        )
    })?;
    normalize_currency_code(currency)
}

/// Turns each currency source's column, named as the linked table shows it, into
/// that table's physical column.
async fn resolve_currency_sources(
    tx: &mut Transaction<'_, Postgres>,
    columns: &mut [SqlColumnDefinition],
    links: &[(i64, String)],
) -> Result<(), Status> {
    let link_tables = columns
        .iter()
        .filter_map(|column| {
            let (table, _) = links.iter().find(|(_, name)| *name == column.display_name)?;
            Some((column.physical_name.clone(), *table))
        })
        .collect::<std::collections::HashMap<_, _>>();
    for column in columns.iter_mut() {
        let Some(source) = column.row_currency.source_mut() else {
            continue;
        };
        let linked_table = link_tables.get(&source.link_column).ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-row-currency-source",
                &[("v0", source.link_column.clone())],
            )
        })?;
        source.source_column = crate::column_types::row_currency::resolve_source_column(
            &mut **tx,
            *linked_table,
            &source.source_column,
        )
        .await?;
    }
    Ok(())
}

pub(crate) fn prepare_table_definition(
    request: TableDefinitionRequest,
    modules: &crate::capabilities::CapabilityRegistry,
) -> Result<PreparedTableDefinition, Status> {
    let global = request.global;
    prepare_table_definition_with_scope(request, global, modules)
}

fn prepare_table_definition_with_scope(
    mut request: TableDefinitionRequest,
    global: bool,
    modules: &crate::capabilities::CapabilityRegistry,
) -> Result<PreparedTableDefinition, Status> {
    let recipe_columns = request.columns.iter().map(ColumnDeclaration::to_request).collect::<Vec<_>>();
    let recipe_aliases = request.generated_aliases.clone();
    let default_currency = if request.accounting_currency.is_empty() {
        None
    } else {
        Some(normalize_currency_code(&request.accounting_currency)?)
    };
    // What the generated columns will be called. Resolved once, up front, so
    // every check below reads the name the table will really carry.
    let aliases = GeneratedAliases::new(&request.generated_aliases)?;
    let profile_name = if global {
        GLOBAL_SCHEMA_NAME.to_string()
    } else {
        validate_user_profile(&request.profile_name)?
    };

    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }

    let table_name =
        validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    let required_modules = crate::capabilities::registry().definition_modules(&request);
    modules.require_modules(&required_modules)?;
    let capability_state = modules.prepare_definition(&mut request, global)?;
    let row_display_columns = request.row_display_columns.clone();
    if global && request.columns.iter().any(is_ledger_backed) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-dea7d479fa5c",
        ));
    }
    for column in &request.columns {
        validate_ledger_configuration(column)?;
        validate_unique_configuration(column)?;
    }
    let mut requested_column_names = request
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    modules.definition_column_names(&capability_state, &mut requested_column_names);
    let ledger_postings = crate::ledgers::posting::declared(&request.columns, global)?;
    let virtual_names = request.columns.iter().filter(|column| column.linked_value.as_ref().is_some_and(|linked| !linked.overridable))
        .map(|column| column.name.clone()).collect::<HashSet<_>>();
    let columns = expand_generated_columns_with_modules(request.columns, &aliases, modules)?;
    // A link is a column like any other, so it is picked out of the column list
    // rather than declared beside it. Two links to one table are simply two
    // columns, which is what lets an invoice name a supplier and a buyer.
    let mut links = Vec::new();
    let mut seen_columns = HashSet::new();
    let mut stored_columns = Vec::new();
    let mut sql_columns = Vec::new();
    let mut physical_names = HashSet::new();
    for (idx, expanded) in columns.into_iter().enumerate() {
        let generated_from = expanded.generated_from.clone();
        let generated_role = expanded.generated_role;
        let col_def = expanded.definition;
        let policy = modules.column_policy(&col_def, Some(&capability_state))?;
        let col_name = validate_column_alias(&col_def.name)?;

        if !seen_columns.insert(canonical_alias(&col_name)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-0e4fc6ecaeaf",
                &[("v0", format!("{}", col_name))],
            ));
        }

        let field_type = col_def.field_type.clone();

        if let Some(linked_table_name) = col_def.field_type.link_target() {
            if canonical_table_name(&linked_table_name) == canonical_table_name(&table_name) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-f59242d48af6",
                    &[("v0", format!("{}", col_name))],
                ));
            }
            links.push((linked_table_name.to_string(), col_name.clone()));
        }

        let is_money = field_type.is_money();
        let rounding = MoneyRounding::try_from(col_def.rounding).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-67bde3d7060c")
        })?;
        if !is_money && rounding != MoneyRounding::None {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c455f6709a45",
                &[("v0", format!("{}", col_name))],
            ));
        }
        let row_currency = crate::column_types::row_currency::from_declaration(
            &field_type,
            col_def.row_currency.as_ref(),
        )?;
        let currency = if col_def.has_row_currency() {
            None
        } else if is_money {
            if col_def.currency.is_empty() {
                default_currency.clone()
            } else {
                Some(normalize_currency_code(&col_def.currency)?)
            }
        } else {
            if !col_def.currency.is_empty() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-87b9f417f08f",
                    &[("v0", format!("{}", col_name))],
                ));
            }
            None
        };
        let required = col_def.required || policy.required;
        let physical_name = policy
            .physical_name
            .unwrap_or_else(|| (idx + 1).to_string());
        if !physical_names.insert(physical_name.clone()) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-ae666f85f7d9",
            ));
        }
        sql_columns.push(SqlColumnDefinition {
            virtual_value: virtual_names.contains(&col_name)
                || (!crate::column_types::exchange_rate::is_output(generated_role)
                    && generated_from.as_ref().is_some_and(|parent| virtual_names.contains(parent))),
            ordinal: (idx + 1) as i32,
            display_name: col_name.clone(),
            // Resolved from a display name to the parent's physical column
            // below, once every column has one.
            generated_from_physical_column: generated_from,
            generated_role: generated_role.map(str::to_owned),
            hidden_from_forms: false,
            invoice_template_managed: false,
            option_aliases: if field_type == common::field_type::FieldType::CompanySource {
                crate::modules::company_directory::source_aliases()
            } else {
                Vec::new()
            },
            physical_name,
            field_type: field_type.clone(),
            rounding,
            currency,
            row_currency,
            required,
            quantity_ledger: col_def.quantity_ledger,
            boolean_ledger: col_def.boolean_ledger,
        });
        stored_columns.push(ColumnDeclaration {
            name: col_name,
            link_mode: col_def.link_mode,
            field_type,
            rounding: rounding.into(),
            quantity_ledger: col_def.quantity_ledger,
            currency: col_def.currency,
            required,
            unique: col_def.unique,
            boolean_ledger: col_def.boolean_ledger,
            link_conditions: Vec::new(),
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            accounting: None,
            exchange_rate: None,
        });
    }

    let mut column_names = crate::catalog::shared::row_data::ColumnNames::default();
    for column in &sql_columns {
        column_names.insert(&column.display_name, &column.physical_name)?;
    }
    for rate in recipe_columns.iter().filter_map(|column| column.exchange_rate.as_ref()) {
        crate::column_types::exchange_rate::bound_columns(rate, &stored_columns)
            .ok_or_else(crate::column_types::exchange_rate::invalid_definition)?;
    }
    for column in &mut sql_columns {
        if let Some(parent) = &column.generated_from_physical_column {
            column.generated_from_physical_column =
                Some(column_names.physical(parent)?.to_string());
        }
        column
            .row_currency
            .resolve_columns::<Status>(|name| Ok(column_names.physical(name)?.to_string()))?;
    }

    // "id" is no longer spelled out: an empty list already says a row is
    // identified by its id alone, so naming it is a contradiction.
    let mut seen_display_columns = HashSet::new();
    for column in &row_display_columns {
        if column == "id" {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-19b5ae27b1bd",
            ));
        }
        if !stored_columns.iter().any(|stored| stored.name == *column) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-6b1080fa47fa",
                &[("v0", format!("{}", column))],
            ));
        }
        if !seen_display_columns.insert(column.clone()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-ca92b915e26d",
                &[("v0", format!("{}", column))],
            ));
        }
    }

    let mut seen_indexes = HashSet::new();
    let mut indexes = Vec::new();
    for idx in request.indexes {
        let idx_name = validate_column_alias(&idx)?;

        if !seen_indexes.insert(idx_name.clone()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c051a5e1c9b5",
                &[("v0", format!("{}", idx_name))],
            ));
        }

        if links.iter().any(|(_, name)| name == &idx_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d940677b096e",
                &[("v0", format!("{}", idx_name))],
            ));
        }

        if !requested_column_names.contains(&idx_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-25d8b0f138ea",
                &[("v0", format!("{}", idx_name))],
            ));
        }

        if stored_columns.iter().any(|column| column.unique && column.name == idx_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-unique-already-indexed",
                &[("v0", idx_name)],
            ));
        }

        indexes.push(idx_name);
    }

    Ok(PreparedTableDefinition {
        profile_name,
        global,
        table_name,
        default_currency,
        stored_columns,
        sql_columns,
        unique_groups: request.unique_groups,
        indexes,
        links,
        row_display_columns,
        capability_state,
        required_modules,
        prepared_modules: modules.ids(),
        ledger_postings,
        table_kind: ManagedTableKind::Dynamic,
        recipe_columns,
        recipe_aliases,
    })
}

pub async fn post_table_definition(
    db_pool: &DatabaseContext,
    request: PostTableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    if request
        .columns
        .iter()
        .any(super::link_column_projection::has_linked_value)
    {
        return super::link_column_projection::post_table_definition(db_pool, request, None).await;
    }
    create_table_definition(db_pool, TableDefinitionRequest::try_from(request)?).await
}

/// Creates a table from a definition whose column types are already read.
/// Server code that declares its own tables calls this directly.
pub(crate) async fn create_table_definition(
    db_pool: &DatabaseContext,
    request: TableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    write_transaction::retry(|| create_table_definition_attempt(db_pool, request.clone())).await
}

async fn create_table_definition_attempt(
    db_pool: &DatabaseContext,
    request: TableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    crate::capabilities::registry().validate_public_definition(&request)?;
    let scope_name = if request.global {
        GLOBAL_SCHEMA_NAME
    } else {
        &request.profile_name
    };
    let mut selection_tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
        &mut selection_tx,
        scope_name,
    )
    .await?;
    selection_tx
        .commit()
        .await
        .map_err(crate::error::internal)?;
    let prepared = prepare_table_definition(request, &modules)?;

    save_table_definition(db_pool, prepared).await
}

async fn save_table_definition(
    db_pool: &DatabaseContext,
    prepared: PreparedTableDefinition,
) -> Result<TableDefinitionResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = write_transaction::begin(db_pool).await?;

    match execute_table_definition(&mut tx, prepared).await {
        Ok(response) => {
            write_transaction::commit_schema(tx, None, schema_change).await?;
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
        default_currency,
        mut stored_columns,
        mut sql_columns,
        unique_groups,
        indexes,
        links,
        row_display_columns,
        capability_state,
        required_modules,
        prepared_modules,
        ledger_postings,
        table_kind,
        recipe_columns,
        recipe_aliases,
    } = prepared;
    crate::capabilities::runtime::configuration::lock_configuration(tx).await?;
    let selected_modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
        &mut **tx,
        &profile_name,
    )
    .await?;
    selected_modules.require_modules(&required_modules)?;
    if selected_modules.ids() != prepared_modules {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-96fead034337",
        ));
    }
    let uses_quantity_ledger = sql_columns.iter().any(|column| column.quantity_ledger);

    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(TABLE_SCOPE_LOCK_NAMESPACE)
        .bind(canonical_table_name(&table_name))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock table scope: {error}")))?;

    let existing_schema = crate::catalog::repo::profiles::id_by_name(&mut **tx, &profile_name)
        .await
        .map_err(|e| crate::error::internal(format!("Schema lookup failed: {}", e)))?;

    let schema_id = existing_schema;

    let conflicting_scope = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definitions definition
               JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
               WHERE definition.canonical_table_name = $1
                 AND definition.is_global <> $2
                 AND definition.deleted = FALSE
           ) AS "exists!""#,
        canonical_table_name(&table_name),
        global,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table-scope lookup failed: {error}")))?;
    if conflicting_scope {
        return Err(crate::i18n::status_args(
            tonic::Code::AlreadyExists,
            "server-template-f7fb23031210",
            &[("v0", format!("{}", table_name))],
        ));
    }

    let profile_is_new = schema_id.is_none();
    let schema_id = match schema_id {
        Some(schema_id) => schema_id,
        None => {
            let schema_id = sqlx::query_scalar!(
                r#"INSERT INTO schemas (name)
                   VALUES ($1)
                   ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
                   RETURNING id"#,
                profile_name,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Schema error: {}", e)))?;
            schema_id
        }
    };
    let definition_context = crate::capabilities::DefinitionContext {
        schema_id,
        profile_name: &profile_name,
        table_definition_id: None,
        table_name: &table_name,
        global,
        profile_is_new,
    };
    if profile_is_new {
        crate::search::enqueue_shared_rows_for_new_profile(tx, &profile_name).await?;
        crate::capabilities::runtime::configuration::initialize_profile_selection(
            tx,
            &profile_name,
        )
        .await?;
        crate::capabilities::registry()
            .definition(
                tx,
                crate::capabilities::DefinitionPhase::ProfileCreated,
                definition_context,
                &sql_columns,
                Some(&capability_state),
            )
            .await?;
        crate::capabilities::runtime::configuration::activate_profile(tx, schema_id, &profile_name)
            .await?;
    }
    let profile_currency = sqlx::query_scalar!(
        "SELECT accounting_currency FROM schemas WHERE id = $1 FOR UPDATE",
        schema_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let default_currency = default_currency.or(profile_currency);
    for (column, stored) in sql_columns.iter_mut().zip(&mut stored_columns) {
        if column.field_type.is_money() && !column.row_currency.is_row_money() {
            column.currency = Some(resolve_money_currency(
                column.currency.as_deref(),
                default_currency.as_deref(),
                &column.display_name,
            )?);
            stored.currency = column.currency.clone().unwrap_or_default();
        }
    }
    crate::capabilities::registry()
        .definition(
            tx,
            crate::capabilities::DefinitionPhase::BeforeCreate,
            definition_context,
            &sql_columns,
            Some(&capability_state),
        )
        .await?;
    if !global && (profile_is_new || uses_quantity_ledger) {
        provision_quantity_ledger_system_table(tx, schema_id, &profile_name).await?;
    }
    let mut resolved_links = Vec::new();
    for (linked_table_name, link_name) in links {
        let linked_table = sqlx::query_scalar!(
            r#"SELECT definition.id
               FROM table_definitions definition
               WHERE definition.deleted = FALSE AND definition.canonical_table_name = $2
                 AND (definition.schema_id = $1 OR (definition.is_global = TRUE AND $3 = FALSE))
               ORDER BY definition.is_global ASC
               LIMIT 1"#,
            schema_id,
            canonical_table_name(&linked_table_name),
            global,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Linked table lookup failed: {}", e)))?;
        let linked_id = linked_table.ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-fae56fa54aed",
                &[("v0", format!("{}", linked_table_name))],
            )
        })?;
        resolved_links.push((linked_id, link_name));
    }
    resolve_currency_sources(tx, &mut sql_columns, &resolved_links).await?;
    let managed_table = ManagedTableDefinition {
        default_currency,
        schema_id,
        global,
        profile_name,
        table_name,
        stored_columns,
        columns: sql_columns,
        indexes,
        links: resolved_links,
        row_display_columns,
        table_kind,
    };
    let created_table = create_managed_table(tx, &managed_table).await?;
    super::link_conditions::register(tx, created_table.table_definition_id,
        &managed_table.table_name, &recipe_columns).await?;
    if !unique_groups.is_empty() {
        super::unique_groups::replace(tx, created_table.table_definition_id,
            &managed_table.profile_name, &managed_table.table_name, unique_groups).await?;
    }
    if matches!(
        table_kind,
        ManagedTableKind::Dynamic | ManagedTableKind::SystemEditable
    ) {
        crate::table_definition::recipe::record_created(
            tx,
            created_table.table_definition_id,
            &recipe_columns,
            &recipe_aliases,
        )
        .await?;
    }
    crate::ledgers::posting::record_declared(
        tx,
        created_table.table_definition_id,
        &ledger_postings,
        &managed_table.stored_columns,
    )
    .await?;
    if !ledger_postings.is_empty() && !recipe_columns.iter().any(super::link_column_projection::has_linked_value) {
        crate::table_script::ledger_sources::validate(tx, schema_id).await?;
    }
    crate::column_types::row_currency::validate_table(
        &mut **tx,
        created_table.table_definition_id,
    )
    .await?;

    crate::capabilities::registry()
        .definition(
            tx,
            crate::capabilities::DefinitionPhase::AfterCreate,
            crate::capabilities::DefinitionContext {
                schema_id,
                profile_name: &managed_table.profile_name,
                table_definition_id: Some(created_table.table_definition_id),
                table_name: &managed_table.table_name,
                global,
                profile_is_new,
            },
            &managed_table.columns,
            Some(&capability_state),
        )
        .await?;
    Ok(TableDefinitionResponse {
        success: true,
        sql: format!(
            "{}\n{}",
            created_table.create_sql,
            created_table.index_sql.join("\n")
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::field_type::{AccountingField, FieldType};
    use crate::table_definition::models::field_type_sql;
    use crate::capabilities::ModuleDefinition;
    use crate::modules::accounting::LEDGER_ACCOUNTS_TABLE_NAME;
    use crate::modules::accounting::schema::*;
    use crate::modules::accounting::table_definition::AccountingDefinition;
    use crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
    use common::proto::kompress::table_definition::GeneratedColumnAlias;
    use common::search::JOURNAL_TABLE_NAME;
    use common::system_column::ACCOUNT_API_COLUMN;

    fn accounting_definition(prepared: &PreparedTableDefinition) -> &AccountingDefinition {
        prepared
            .capability_state
            .iter()
            .find_map(|state| match state {
                ModuleDefinition::Accounting(_, Some(state)) => Some(state),
                _ => None,
            })
            .expect("accounting definition was prepared")
    }

    fn prepare_table_definition(
        request: TableDefinitionRequest,
    ) -> Result<PreparedTableDefinition, Status> {
        super::prepare_table_definition(request, &crate::capabilities::registry())
    }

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

    fn money_request() -> TableDefinitionRequest {
        TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_columns: Vec::new(),
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "total".into(),
                field_type: FieldType::Money,
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn money_currency_defaults_require_a_currency_and_preserve_explicit_values() {
        assert_eq!(
            resolve_money_currency(Some("GBP"), Some("USD"), "amount").unwrap(),
            "GBP"
        );
        assert_eq!(
            resolve_money_currency(None, Some("USD"), "amount").unwrap(),
            "USD"
        );
        assert!(resolve_money_currency(None, None, "amount").is_err());
        assert!(resolve_money_currency(Some("AAA"), Some("EUR"), "amount").is_err());
    }

    #[test]
    fn money_definition_uses_unconstrained_numeric_and_currency() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "total".into(),
                field_type: FieldType::Money,
                rounding: MoneyRounding::HalfUp.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].currency.as_deref(), Some("EUR"));
        assert_eq!(
            field_type_sql(&prepared.sql_columns[0].field_type).unwrap(),
            "NUMERIC"
        );
        assert_eq!(prepared.sql_columns[0].rounding, MoneyRounding::HalfUp);
    }

    #[test]
    fn column_names_are_display_aliases_when_creating_a_table() {
        let display_name = "Číslo faktúry (€)";
        let prepared = prepare_table_definition(TableDefinitionRequest {
            columns: vec![ColumnDeclaration {
                name: display_name.into(),
                field_type: FieldType::Text,
                ..ColumnDeclaration::new("", FieldType::Text)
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
    fn company_link_creation_generates_an_editable_renamable_source() {
        let request = TableDefinitionRequest {
            profile_name: "source_test".into(), table_name: "parties".into(),
            columns: vec![ColumnDeclaration::new("Company", FieldType::Link("company_directory".into()))],
            generated_aliases: vec![common::proto::kompress::table_definition::GeneratedColumnAlias {
                generated_name: "Company source".into(), alias: "Search in".into(),
            }],
            ..Default::default()
        };
        let prepared = prepare_table_definition(request.clone()).unwrap();
        assert_eq!(prepared.sql_columns.len(), 2);
        let source = &prepared.sql_columns[1];
        assert_eq!(source.field_type, FieldType::CompanySource);
        assert_eq!(source.display_name, "Search in");
        assert_eq!(source.generated_from_physical_column.as_deref(), Some("1"));
        assert_eq!(source.generated_role.as_deref(), Some("source"));
        assert!(!source.required);
        assert_eq!(source.option_aliases, crate::modules::company_directory::source_aliases());
        let behavior = crate::table_definition::models::column_semantics(&source.field_type, Some("Renamed company"));
        assert!(behavior.generated && behavior.renameable && !behavior.read_only);
        assert_eq!(behavior.generated_from, "Renamed company");
        let disabled = crate::capabilities::registry().selected(&[]).unwrap();
        assert!(super::prepare_table_definition(request, &disabled).is_err());
    }

    #[test]
    fn account_currency_expansion_requires_selected_exchange_rates() {
        for enabled in [false, true] {
            let selected = if enabled {
                vec!["accounting".into(), "exchange_rates".into()]
            } else {
                vec!["accounting".into()]
            };
            let modules = crate::capabilities::registry().selected(&selected).unwrap();
            for account_alias in ["code", "1"] {
                let mut request = TableDefinitionRequest {
                    columns: vec![ColumnDeclaration {
                        name: account_alias.into(),
                        field_type: FieldType::Accounting(AccountingField::Account),
                        ..ColumnDeclaration::new("", FieldType::Text)
                    }],
                    row_display_columns: vec![account_alias.into()],
                    ..money_request()
                };
                let prepared = super::prepare_table_definition(request.clone(), &modules).unwrap();
                assert_eq!(prepared.stored_columns.len(), if enabled { 2 } else { 1 });
                assert_eq!(prepared.sql_columns.len(), prepared.stored_columns.len());
                assert_eq!(prepared.stored_columns[0].name, account_alias);
                assert!(prepared.stored_columns[0].required);
                modules
                    .validate_field_types(
                        prepared
                            .stored_columns
                            .iter()
                            .map(|column| &column.field_type),
                    )
                    .unwrap();
                if enabled {
                    assert_eq!(
                        prepared.stored_columns[1].field_type,
                        FieldType::Accounting(AccountingField::AccountCurrency)
                    );
                }
                request.generated_aliases = vec![GeneratedColumnAlias {
                    generated_name: "Account currency".into(),
                    alias: "Denomination".into(),
                }];
                request.row_display_columns = vec!["Denomination".into()];
                let prepared = super::prepare_table_definition(request, &modules);
                if enabled {
                    assert_eq!(prepared.unwrap().stored_columns[1].name, "Denomination");
                } else {
                    assert!(prepared.is_err());
                }
            }
        }
    }

    #[test]
    fn generated_account_currency_can_supply_row_labels_under_its_alias() {
        for alias in ["Denomination", "1"] {
            let request = TableDefinitionRequest {
                columns: vec![ColumnDeclaration {
                    name: "code".into(),
                    field_type: FieldType::Accounting(AccountingField::Account),
                    ..ColumnDeclaration::new("", FieldType::Text)
                }],
                generated_aliases: vec![GeneratedColumnAlias {
                    generated_name: "Account currency".into(),
                    alias: alias.into(),
                }],
                row_display_columns: vec![alias.into()],
                ..money_request()
            };
            let prepared = prepare_table_definition(request.clone()).unwrap();
            assert_eq!(prepared.row_display_columns, [alias]);
            assert_eq!(prepared.sql_columns[1].physical_name, "2");
            assert_eq!(prepared.sql_columns[1].display_name, alias);

            for missing in ["Account currency", "missing", "2"] {
                let mut invalid = request.clone();
                invalid.row_display_columns = vec![missing.into()];
                assert!(prepare_table_definition(invalid).is_err());
            }
            let mut duplicate = request.clone();
            duplicate.row_display_columns.push(alias.into());
            assert!(prepare_table_definition(duplicate).is_err());
            let mut collision = request;
            collision.generated_aliases[0].alias = "CODE".into();
            assert!(prepare_table_definition(collision).is_err());
        }
    }

    #[test]
    fn required_link_is_preserved_in_table_definition() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "customer".into(),
                field_type: FieldType::Link("customer".into()),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: true,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert!(prepared.sql_columns[0].required);
        assert!(prepared.stored_columns[0].required);
    }

    #[test]
    fn account_is_a_required_bigint_reference_with_a_public_name() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "chart".into(),
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "c_uctu".into(),
                field_type: FieldType::Accounting(AccountingField::Account),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(
            accounting_definition(&prepared).account_column.as_deref(),
            Some("c_uctu")
        );
        assert_eq!(prepared.sql_columns.len(), 2);
        assert_eq!(prepared.stored_columns.len(), 2);
        assert_eq!(prepared.stored_columns[1].name, "Account currency");
        assert_eq!(
            prepared.stored_columns[1].field_type,
            FieldType::Accounting(AccountingField::AccountCurrency)
        );
        assert!(!prepared.stored_columns[1].required);
        assert_eq!(
            prepared.sql_columns[0].field_type,
            FieldType::Accounting(AccountingField::Account)
        );
        assert_eq!(
            field_type_sql(&prepared.sql_columns[0].field_type).unwrap(),
            "BIGINT"
        );
        assert!(prepared.sql_columns[0].required);
        assert!(prepared.stored_columns[0].required);
    }

    #[test]
    fn account_and_accounting_cannot_be_bootstrapped_in_one_table() {
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "chart".into(),
            columns: vec![
                ColumnDeclaration {
                    name: "code".into(),
                    field_type: FieldType::Accounting(AccountingField::Account),
                    ..ColumnDeclaration::new("", FieldType::Text)
                },
                ColumnDeclaration {
                    name: "accounting".into(),
                    field_type: FieldType::Accounting(AccountingField::Accounting),
                    currency: "EUR".into(),
                    ..ColumnDeclaration::new("", FieldType::Text)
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

    #[test]
    fn migrated_table_references_allow_full_identifiers_but_creation_reserves_index_space() {
        let reference = TableIdentifierKind::Reference {
            label: "Declared table",
        };
        let accounting = "denomination_balances";
        assert!(validate_table_identifier(accounting, reference).is_ok());
        assert!(validate_table_identifier(&"t".repeat(MAX_IDENTIFIER_LENGTH), reference).is_ok());
        assert!(
            validate_table_identifier(&"t".repeat(MAX_IDENTIFIER_LENGTH + 1), reference).is_err()
        );
        assert!(
            validate_table_identifier(
                &"t".repeat(MAX_TABLE_NAME_LENGTH),
                TableIdentifierKind::UserTable
            )
            .is_ok()
        );
        assert!(
            validate_table_identifier(
                &"t".repeat(MAX_TABLE_NAME_LENGTH + 1),
                TableIdentifierKind::UserTable
            )
            .is_err()
        );
        for invalid in [" table", "table ", "schema.table", "table;drop", "_table"] {
            assert!(validate_table_identifier(invalid, reference).is_err());
        }
    }

    fn custom_rate_columns() -> Vec<ColumnDeclaration> {
        vec![
            ColumnDeclaration {
                name: "rate_date".into(),
                field_type: FieldType::Date,
                ..ColumnDeclaration::new("", FieldType::Text)
            },
            ColumnDeclaration {
                name: "accounting_currency".into(),
                field_type: FieldType::Text,
                ..ColumnDeclaration::new("", FieldType::Text)
            },
            ColumnDeclaration {
                name: "accounting_units".into(),
                field_type: FieldType::Numeric,
                ..ColumnDeclaration::new("", FieldType::Text)
            },
            ColumnDeclaration {
                name: "foreign_currency".into(),
                field_type: FieldType::Text,
                ..ColumnDeclaration::new("", FieldType::Text)
            },
            ColumnDeclaration {
                name: "foreign_units".into(),
                field_type: FieldType::Numeric,
                ..ColumnDeclaration::new("", FieldType::Text)
            },
            ColumnDeclaration {
                name: "note".into(),
                field_type: FieldType::Text,
                ..ColumnDeclaration::new("", FieldType::Text)
            },
        ]
    }

    #[test]
    fn administrator_defined_custom_rates_cannot_replace_module_owned_storage() {
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: CUSTOM_EXCHANGE_RATES_TABLE_NAME.into(),
            columns: custom_rate_columns(),
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(
            error
                .message()
                .contains("provisioned by the exchange_rates module")
        );
    }

    #[test]
    fn custom_rates_remain_module_owned_for_wrong_shapes_and_global_scope() {
        let malformed = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: CUSTOM_EXCHANGE_RATES_TABLE_NAME.into(),
            columns: vec![ColumnDeclaration {
                name: "currency".into(),
                field_type: FieldType::Text,
                ..ColumnDeclaration::new("", FieldType::Text)
            }],
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(malformed.code(), tonic::Code::FailedPrecondition);
        assert!(
            malformed
                .message()
                .contains("provisioned by the exchange_rates module")
        );

        let global = prepare_table_definition(TableDefinitionRequest {
            profile_name: GLOBAL_SCHEMA_NAME.into(),
            table_name: CUSTOM_EXCHANGE_RATES_TABLE_NAME.into(),
            columns: custom_rate_columns(),
            global: true,
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(global.code(), tonic::Code::FailedPrecondition);
        assert!(
            global
                .message()
                .contains("provisioned by the exchange_rates module")
        );
    }

    #[test]
    fn accounting_currency_is_independent_of_the_tables_own_money_currency() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
            accounting_currency: "EUR".into(),
            columns: vec![ColumnDeclaration {
                currency: "USD".into(),
                ..money_request().columns[0].clone()
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].currency.as_deref(), Some("USD"));
        assert_eq!(
            accounting_definition(&prepared)
                .accounting_currency
                .as_deref(),
            Some("EUR")
        );
    }

    #[test]
    fn money_columns_in_one_table_can_use_different_currencies() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
            columns: vec![
                ColumnDeclaration {
                    name: "receivable".into(),
                    currency: "EUR".into(),
                    ..money_request().columns[0].clone()
                },
                ColumnDeclaration {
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
        let prepared = prepare_table_definition(TableDefinitionRequest {
            accounting_currency: "EUR".into(),
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "label".into(),
                field_type: FieldType::Text,
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(
            accounting_definition(&prepared)
                .accounting_currency
                .as_deref(),
            Some("EUR")
        );
    }

    #[test]
    fn accounting_currency_must_be_a_known_iso_code() {
        for currency in ["eur", " EUR", "AAA", "EURO"] {
            assert!(
                prepare_table_definition(TableDefinitionRequest {
                    accounting_currency: currency.into(),
                    ..money_request()
                })
                .is_err(),
                "unexpectedly accepted {currency:?}"
            );
        }
    }

    #[test]
    fn money_definition_inherits_table_currency_or_defers_to_profile() {
        for (default_currency, expected) in [("USD", Some("USD")), ("", None)] {
            let prepared = prepare_table_definition(TableDefinitionRequest {
                accounting_currency: default_currency.into(),
                columns: vec![ColumnDeclaration {
                    currency: String::new(),
                    ..money_request().columns[0].clone()
                }],
                ..money_request()
            })
            .unwrap();
            assert_eq!(prepared.sql_columns[0].currency.as_deref(), expected);
        }
    }

    /// An alias renames the generated column everywhere the table describes
    /// itself: the column list, the display columns, and the posting
    /// definition's view of which column is which.
    #[test]
    fn accounting_columns_are_created_under_their_aliases() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            // The definition row stands for the column it generates, so this
            // has to follow that column to its new name.
            row_display_columns: vec!["accounting".into()],
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "accounting".into(),
                field_type: FieldType::Accounting(AccountingField::Accounting),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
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

        assert!(accounting_definition(&prepared).accounting);
        assert_eq!(prepared.row_display_columns, vec!["popis".to_string()]);
        assert_eq!(
            accounting_definition(&prepared).accounting_columns.name,
            "popis"
        );
        assert_eq!(
            accounting_definition(&prepared).accounting_columns.debit,
            "md"
        );
        assert_eq!(
            accounting_definition(&prepared).accounting_columns.credit,
            ACCOUNTING_CREDIT_COLUMN
        );

        // The account link keeps its own physical name and its FK, which are
        // what it is rather than what it is called.
        assert_eq!(
            prepared.links,
            vec![
                (LEDGER_ACCOUNTS_TABLE_NAME.to_string(), "ucet".to_string()),
            ]
        );
        let account = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == "ucet")
            .expect("the account link is created under its alias");
        assert_eq!(account.physical_name, "account_id");
        assert_eq!(account.field_type, FieldType::Link("ledger_accounts".into()));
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
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "accounting".into(),
                field_type: FieldType::Accounting(AccountingField::Accounting),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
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
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_columns: vec!["name".into()],
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "accounting".into(),
                field_type: FieldType::Accounting(AccountingField::Accounting),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert!(accounting_definition(&prepared).accounting);
        assert_eq!(
            prepared.links,
            vec![
                (
                    LEDGER_ACCOUNTS_TABLE_NAME.to_string(),
                    ACCOUNT_API_COLUMN.to_string()
                ),
            ]
        );
        let account = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == ACCOUNT_API_COLUMN)
            .expect("ACCOUNTING must generate an account link");
        assert_eq!(account.physical_name, "account_id");
        assert_eq!(account.field_type, FieldType::Link("ledger_accounts".into()));
        assert!(account.required);
        let tax_point_date = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == ACCOUNTING_TAX_POINT_DATE_COLUMN)
            .expect("ACCOUNTING must generate a tax point date");
        assert_eq!(tax_point_date.field_type, FieldType::Date);
        assert!(tax_point_date.required);
    }

    #[test]
    fn creation_only_definition_rows_cannot_be_indexed() {
        for (definition_name, currency) in [("accounting", "EUR")] {
            let error = prepare_table_definition(TableDefinitionRequest {
                profile_name: "default".into(),
                table_name: "journal_rows".into(),
                columns: vec![ColumnDeclaration {
                    link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                    name: definition_name.into(),
                    field_type: FieldType::Accounting(AccountingField::Accounting),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: currency.into(),
                    required: false,
                    unique: false,
                    link_conditions: Vec::new(),
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    accounting: None,
                    exchange_rate: None,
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
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_columns: vec!["name".into()],
            columns: vec![
                ColumnDeclaration {
                    link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                    name: "accounting".into(),
                    field_type: FieldType::Accounting(AccountingField::Accounting),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: "EUR".to_string(),
                    required: false,
                    unique: false,
                    link_conditions: Vec::new(),
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    accounting: None,
                    exchange_rate: None,
                },
                ColumnDeclaration {
                    link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                    name: "ucet".into(),
                    field_type: FieldType::Link("ledger_accounts".into()),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                    required: false,
                    unique: false,
                    link_conditions: Vec::new(),
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    accounting: None,
                    exchange_rate: None,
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
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into()],
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "name".into(),
                field_type: FieldType::Text,
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.row_display_columns, ["name"]);
    }

    #[test]
    fn accepts_several_display_columns_in_the_order_given() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into(), "ico".into()],
            columns: vec![
                ColumnDeclaration {
                    link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                    name: "ico".into(),
                    field_type: FieldType::Text,
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                    required: false,
                    unique: false,
                    link_conditions: Vec::new(),
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    accounting: None,
                    exchange_rate: None,
                },
                ColumnDeclaration {
                    link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                    name: "name".into(),
                    field_type: FieldType::Text,
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                    required: false,
                    unique: false,
                    link_conditions: Vec::new(),
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    accounting: None,
                    exchange_rate: None,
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
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["id".into()],
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "name".into(),
                field_type: FieldType::Text,
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert!(error.message().contains("cannot include 'id'"));
    }

    #[test]
    fn rejects_a_display_column_listed_twice() {
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into(), "name".into()],
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "name".into(),
                field_type: FieldType::Text,
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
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
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_columns: Vec::new(),
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "journal_id".into(),
                field_type: FieldType::BigInt,
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].display_name, "journal_id");
        assert_eq!(prepared.sql_columns[0].physical_name, "1");
    }

    #[test]
    fn reserves_the_journal_search_table_name() {
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: JOURNAL_TABLE_NAME.into(),
            row_display_columns: Vec::new(),
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.message(), "Table name 'journal_books' is reserved");
    }

    #[test]
    fn rejects_a_missing_row_display_column() {
        let error = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["missing".into()],
            columns: vec![ColumnDeclaration {
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
                name: "name".into(),
                field_type: FieldType::Text,
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                unique: false,
                link_conditions: Vec::new(),
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                accounting: None,
                exchange_rate: None,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "Row display column 'missing' does not exist in the table definition"
        );
    }

    fn link_column(name: &str, linked_table: &str) -> ColumnDeclaration {
        ColumnDeclaration {
            link_mode: common::proto::kompress::table_definition::LinkMode::Copied,
            name: name.into(),
            field_type: FieldType::Link(linked_table.to_string()),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
            required: false,
            unique: false,
            link_conditions: Vec::new(),
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            accounting: None,
            exchange_rate: None,
        }
    }

    /// An invoice needs a supplier and a buyer, both naming a company in
    /// `adresar`. Each is a column, so naming them apart is all it takes.
    #[test]
    fn a_table_can_link_to_the_same_table_twice() {
        let prepared = prepare_table_definition(TableDefinitionRequest {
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
        let prepared = prepare_table_definition(TableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "faktura".into(),
            columns: vec![link_column("dodavatel", "adresar")],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.sql_columns[0].physical_name, "1");
        assert_eq!(prepared.sql_columns[0].display_name, "dodavatel");
        assert_eq!(prepared.sql_columns[0].field_type, FieldType::Link("adresar".into()));
    }

    /// Two columns cannot share a name, and a link is a column, so this is the
    /// same rule that already governs the rest of them.
    #[test]
    fn two_links_cannot_share_one_name() {
        let error = prepare_table_definition(TableDefinitionRequest {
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
        let error = prepare_table_definition(TableDefinitionRequest {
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
        let error = prepare_table_definition(TableDefinitionRequest {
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
