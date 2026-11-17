use common::field_type::{AccountingField, FieldType};
use crate::capabilities::contracts::BlueprintActionKind;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::schema::{
    ACCOUNTING_CONVERSION_COLUMN, ACCOUNTING_CREDIT_COLUMN, ACCOUNTING_DEBIT_COLUMN,
    ACCOUNTING_NAME_COLUMN, ACCOUNTING_RATE_COLUMN, ACCOUNTING_RATE_DATE_COLUMN,
    ACCOUNTING_RATE_MODE_COLUMN, ACCOUNTING_TAX_POINT_DATE_COLUMN,
};
use super::{
    provision_accounts_system_table, provision_journal_system_table, require_account_catalog,
};
use crate::capabilities::contracts::{
    BlueprintAction, BlueprintApplyResult, BlueprintImportContext, BlueprintImportPhase,
    BlueprintOperation, BlueprintPlanContext, BlueprintStep, BlueprintTableIds, ColumnFold,
    ProfileBlueprint, TableContract,
};
use common::blueprint::{BlueprintSettings, ColumnDeclaration, TableDeclaration};
use crate::table_script::DependencyAnalyzer;
use common::system_column::ACCOUNT_API_COLUMN;

/// The companion an ACCOUNT column gains when exchange rates are selected.
const ACCOUNT_CURRENCY_COLUMN: &str = "Account currency";
const ACCOUNTING: FieldType = FieldType::Accounting(AccountingField::Accounting);
const ACCOUNT: FieldType = FieldType::Accounting(AccountingField::Account);
const ACCOUNT_CURRENCY: FieldType = FieldType::Accounting(AccountingField::AccountCurrency);

pub(crate) struct AccountingBlueprint;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CurrencySettings {
    accounting_currency: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    accounting: Option<AccountingContract>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct AccountingContract {
    name: String,
    account: String,
    tax_point_date: String,
    debit: String,
    credit: String,
}

fn decode<T: serde::de::DeserializeOwned>(settings: &BlueprintSettings) -> Result<T, Status> {
    serde_json::from_value(serde_json::to_value(settings).map_err(|error| {
        crate::error::internal(format!("Failed to encode accounting blueprint: {error}"))
    })?)
    .map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d619b923a684",
            &[("detail0", format!("{}", error))],
        )
    })
}

fn encode<T: Serialize>(settings: T) -> Result<BlueprintSettings, Status> {
    serde_json::from_value(serde_json::to_value(settings).map_err(|error| {
        crate::error::internal(format!("Failed to encode accounting blueprint: {error}"))
    })?)
    .map_err(|error| {
        crate::error::internal(format!("Failed to encode accounting blueprint: {error}"))
    })
}

fn decode_table(settings: &BlueprintSettings) -> Result<TableSettings, Status> {
    let owned = settings
        .iter()
        .filter(|(key, _)| AccountingBlueprint.table_fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    decode(&owned)
}

impl ProfileBlueprint for AccountingBlueprint {
    type ImportOperation = AccountingOperation;
    fn fields(&self) -> &'static [&'static str] {
        &["accounting_currency"]
    }
    fn table_fields(&self) -> &'static [&'static str] {
        &["accounting"]
    }
    fn provisioned_local_tables(&self) -> &'static [&'static str] {
        super::tables::CATALOG_TABLES
    }

    fn accounting_currency(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
        decode::<CurrencySettings>(settings)?
            .accounting_currency
            .as_deref()
            .map(|code| {
                crate::column_types::money::require_iso_currency_code(code)
                    .map_err(Status::invalid_argument)
            })
            .transpose()
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode::<CurrencySettings>(settings).map(|_| ())
    }

    fn normalize(&self, settings: BlueprintSettings) -> Result<BlueprintSettings, Status> {
        encode(decode::<CurrencySettings>(&settings)?)
    }

    fn validate_table(
        &self,
        table: &TableContract,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        let settings: TableSettings = decode(settings)?;
        let columns = table
            .columns
            .iter()
            .map(|column| column.physical_name.as_str())
            .collect::<std::collections::HashSet<_>>();
        if let Some(accounting) = &settings.accounting {
            for physical in [
                &accounting.name,
                &accounting.account,
                &accounting.tax_point_date,
                &accounting.debit,
                &accounting.credit,
            ] {
                if !columns.contains(physical.as_str()) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-1d920bd01f8e",
                        &[
                            ("v0", format!("{}", table.name)),
                            ("v1", format!("{}", physical)),
                        ],
                    ));
                }
            }
        }
        Ok(())
    }

    fn binding_column(
        &self,
        table: &TableDeclaration,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<Option<String>, Status> {
        use super::AccountingColumnRole;
        let crate::capabilities::contracts::ModuleColumnRole::Accounting(role) = role;
        if !table.has_column_type(&ACCOUNTING) {
            return Ok(None);
        }
        let generated = match role {
            AccountingColumnRole::Name => ACCOUNTING_NAME_COLUMN,
            AccountingColumnRole::TaxPointDate => ACCOUNTING_TAX_POINT_DATE_COLUMN,
            AccountingColumnRole::Account => ACCOUNT_API_COLUMN,
            AccountingColumnRole::Debit => ACCOUNTING_DEBIT_COLUMN,
            AccountingColumnRole::Credit => ACCOUNTING_CREDIT_COLUMN,
        };
        Ok(Some(table.generated_name(generated).to_owned()))
    }

    fn fold_columns(&self, table: &TableContract) -> Result<Vec<ColumnFold>, Status> {
        fold_columns(table)
    }

    fn creates_before(&self, earlier: &TableDeclaration, later: &TableDeclaration) -> bool {
        // An account catalogue registers when its table is created, and the
        // tables posting to it require it then.
        !earlier.global
            && earlier.has_column_type(&ACCOUNT)
            && !later.has_column_type(&ACCOUNT)
            && declaration_requires_account_catalog(later).unwrap_or(true)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        _table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
            "SELECT accounting_currency
                FROM schemas
                WHERE id = $1",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to load profile currency"))?;
        encode(CurrencySettings {
            accounting_currency,
        })
    }

    async fn export_table(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        export_table(tx, table_id).await
    }

    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if !contract_requires_account_catalog(table)? {
            return Ok(Vec::new());
        }
        let catalog_id = sqlx::query_scalar::<_, i64>(
            "SELECT table_definition_id
                FROM profile_account_definitions
                WHERE schema_id = $1",
        )
        .bind(schema_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal(
            "Failed to inspect blueprint account catalogue dependency",
        ))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-82fd426d89b2",
                &[("v0", format!("{}", table.name))],
            )
        })?;
        Ok(vec![(catalog_id, "ACCOUNT catalogue".to_string())])
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<AccountingOperation>>, Status> {
        plan(tx, context, settings).await
    }
}

async fn export_table(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<BlueprintSettings, Status> {
    let accounting = sqlx::query(
        r#"SELECT name_physical_column, account_physical_column, tax_point_date_physical_column,
                  debit_physical_column, credit_physical_column
           FROM table_accounting_definitions
           WHERE table_definition_id = $1"#,
    )
    .bind(table_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to load accounting contract"))?
    .map(|row| AccountingContract {
        name: row.get("name_physical_column"),
        account: row.get("account_physical_column"),
        tax_point_date: row.get("tax_point_date_physical_column"),
        debit: row.get("debit_physical_column"),
        credit: row.get("credit_physical_column"),
    });
    encode(TableSettings { accounting })
}

/// Folds what the ACCOUNTING and ACCOUNT columns of a stored table generated
/// back into the declarations that produced them.
fn fold_columns(table: &TableContract) -> Result<Vec<ColumnFold>, Status> {
    let mut folds = Vec::new();
    if let Some(accounting) = decode_table(&table.settings)?.accounting {
        let roles = [
            (ACCOUNTING_NAME_COLUMN, &accounting.name),
            (ACCOUNTING_TAX_POINT_DATE_COLUMN, &accounting.tax_point_date),
            (ACCOUNTING_DEBIT_COLUMN, &accounting.debit),
            (ACCOUNTING_CREDIT_COLUMN, &accounting.credit),
            (ACCOUNT_API_COLUMN, &accounting.account),
        ];
        let anchor = table
            .columns
            .iter()
            .find(|column| roles.iter().any(|(_, physical)| **physical == column.physical_name))
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-1d920bd01f8e",
                    &[
                        ("v0", table.name.clone()),
                        ("v1", accounting.name.clone()),
                    ],
                )
            })?;
        let debit = table
            .columns
            .iter()
            .find(|column| column.physical_name == accounting.debit);
        // With exchange rates the debit also generates the columns that
        // convert it, recorded as its companions.
        use crate::table_definition::models::companion_role;
        let rate_companions = table
            .columns
            .iter()
            .filter(|column| {
                column.generated_from_physical_column.as_deref() == Some(accounting.debit.as_str())
            })
            .map(|column| {
                let generated = match column.generated_role.as_deref() {
                    Some(companion_role::CONVERSION) => ACCOUNTING_CONVERSION_COLUMN,
                    Some(companion_role::RATE_MODE) => ACCOUNTING_RATE_MODE_COLUMN,
                    Some(companion_role::RATE_DATE) => ACCOUNTING_RATE_DATE_COLUMN,
                    Some(companion_role::RATE) => ACCOUNTING_RATE_COLUMN,
                    _ => {
                        return Err(crate::error::internal(format!(
                            "Accounting debit of '{}' has an unknown companion '{}'",
                            table.name, column.display_name
                        )));
                    }
                };
                Ok((generated.to_owned(), column.physical_name.clone()))
            })
            .collect::<Result<Vec<_>, Status>>()?;
        folds.push(ColumnFold {
            declaration: Some(ColumnDeclaration {
                rounding: debit.map_or(common::money::MoneyRounding::None, |column| column.rounding),
                currency: debit.and_then(|column| column.currency.clone()),
                ..ColumnDeclaration::new(ACCOUNTING.to_string(), ACCOUNTING)
            }),
            anchor: anchor.physical_name.clone(),
            generated: roles
                .iter()
                .map(|(generated, physical)| ((*generated).to_owned(), (*physical).clone()))
                .chain(rate_companions)
                .collect(),
        });
    }
    // An ACCOUNT column excludes a declared account currency, so a currency
    // column beside one is the companion it generated.
    let account = table
        .columns
        .iter()
        .find(|column| column.field_type == ACCOUNT);
    let currency = table
        .columns
        .iter()
        .find(|column| column.field_type == ACCOUNT_CURRENCY);
    if let (Some(account), Some(currency)) = (account, currency) {
        folds.push(ColumnFold {
            declaration: None,
            anchor: account.physical_name.clone(),
            generated: vec![(
                ACCOUNT_CURRENCY_COLUMN.to_owned(),
                currency.physical_name.clone(),
            )],
        });
    }
    Ok(folds)
}

async fn plan(
    tx: &mut Transaction<'_, Postgres>,
    context: &BlueprintPlanContext<'_>,
    settings: &BlueprintSettings,
) -> Result<Vec<BlueprintStep<AccountingOperation>>, Status> {
    let source: CurrencySettings = decode(settings)?;
    let mut operations = Vec::new();
    let dependents = account_catalog_dependents(context.tables)?;
    let imports_catalog = context
        .tables
        .iter()
        .any(|table| !table.global && table.has_column_type(&ACCOUNT));
    let installed: bool =
        sqlx::query_scalar("SELECT to_regclass('profile_account_definitions') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("Failed to inspect accounting storage"))?;
    let existing_catalog = match context.target_schema_id {
        Some(schema_id) if installed => sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                SELECT 1
                FROM profile_account_definitions account_catalog
                JOIN table_definitions definition
                  ON definition.id = account_catalog.table_definition_id
                WHERE account_catalog.schema_id = $1
                  AND definition.deleted = FALSE
            )",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to inspect destination account catalogue"))?,
        _ => false,
    };
    if !dependents.is_empty() && !imports_catalog && !existing_catalog {
        operations.push(BlueprintStep::Conflict {
            resource: format!("profile/{}/account-catalogue", context.target_profile_name),
            detail: crate::i18n::text_args(
                "server-detail-1adda1af1f24",
                &[("v0", format!("{}", dependents.join(", ")))],
            ),
        });
    }
    if let Some(schema_id) = context.target_schema_id {
        let target: Option<String> = sqlx::query_scalar(
            "SELECT accounting_currency
            FROM schemas
            WHERE id = $1",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to inspect destination profile"))?;
        if target.is_none() {
            operations.push(BlueprintStep::Execute(AccountingOperation::SetCurrency {
                currency: source.accounting_currency.clone(),
            }));
        } else if blueprint_requires_accounting(context.tables)?
            && target != source.accounting_currency
        {
            operations.push(BlueprintStep::Conflict {
                resource: format!(
                    "profile/{}/accounting_currency",
                    context.target_profile_name
                ),
                detail: crate::i18n::text_args(
                    "server-detail-0d19d470ccac",
                    &[
                        ("v0", format!("{:?}", source.accounting_currency)),
                        ("v1", format!("{:?}", target)),
                    ],
                ),
            });
        }
    }
    if context.target_schema_id.is_none() {
        operations.push(BlueprintStep::Execute(AccountingOperation::SetCurrency {
            currency: source.accounting_currency.clone(),
        }));
    }
    // Creating the tables registers their catalogue and accounting roles
    // itself; the system tables are provisioned first so the journal takes
    // the blueprint's currency and links to the ledger resolve.
    let copies_catalog = context.tables.iter().any(|table| {
        !table.global && table.create && table.has_column_type(&ACCOUNT)
    });
    if copies_catalog || blueprint_requires_accounts_system_table(context.tables) {
        operations.push(BlueprintStep::Execute(AccountingOperation::Provision {
            currency: source.accounting_currency,
        }));
    }
    if !dependents.is_empty() {
        operations.push(BlueprintStep::Execute(AccountingOperation::RequireCatalog));
    }
    Ok(operations)
}

#[derive(Serialize)]
pub(crate) enum AccountingOperation {
    SetCurrency { currency: Option<String> },
    Provision { currency: Option<String> },
    RequireCatalog,
}

impl BlueprintOperation for AccountingOperation {
    fn phase(&self) -> BlueprintImportPhase {
        match self {
            Self::SetCurrency { .. } | Self::Provision { .. } => BlueprintImportPhase::BeforeTables,
            Self::RequireCatalog => BlueprintImportPhase::TablesCreated,
        }
    }

    fn action(&self) -> BlueprintAction {
        match self {
            Self::SetCurrency { currency } => action(
                BlueprintActionKind::Add,
                "profile/accounting_currency",
                crate::i18n::text_args(
                    "server-detail-ccd08f066b95",
                    &[("v0", format!("{:?}", currency))],
                ),
            ),
            Self::Provision { .. } => action(
                BlueprintActionKind::Add,
                "profile/accounting-system-tables",
                "ensure accounting journal and ledger accounts",
            ),
            Self::RequireCatalog => action(
                BlueprintActionKind::Reuse,
                "profile/account-catalogue",
                "require the account catalogue used by imported tables",
            ),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        let mut provisioned = BlueprintTableIds::new();
        match self {
            Self::SetCurrency {
                currency: Some(currency),
            } => {
                crate::capabilities::runtime::configuration::set_accounting_currency(
                    tx,
                    context.target_schema_id,
                    currency,
                )
                .await?;
            }
            Self::SetCurrency { currency: None } => {}
            Self::Provision { currency } => {
                provision_journal_system_table(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                    currency.as_deref(),
                )
                .await?;
                provision_accounts_system_table(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                )
                .await?;
                let id = sqlx::query_scalar::<_, i64>(
                    "SELECT id FROM table_definitions
                     WHERE schema_id = $1 AND canonical_table_name = $2 AND is_global = FALSE AND deleted = FALSE",
                ).bind(context.target_schema_id).bind(common::alias::canonical_table_name(super::LEDGER_ACCOUNTS_TABLE_NAME))
                    .fetch_optional(&mut **tx).await.map_err(internal("Failed to find provisioned ledger accounts table"))?
                    .ok_or_else(|| crate::error::internal("Provisioned ledger accounts table is missing"))?;
                provisioned.insert(
                    (
                        false,
                        common::alias::canonical_table_name(super::LEDGER_ACCOUNTS_TABLE_NAME),
                    ),
                    id,
                );
            }
            Self::RequireCatalog => {
                require_account_catalog(tx, context.target_schema_id).await?;
            }
        }
        Ok(BlueprintApplyResult {
            table_ids: provisioned,
            ..Default::default()
        })
    }
}

fn is_provisioned_profile_system_table(global: bool, name: &str) -> bool {
    !global
        && common::alias::canonical_table_name(name)
            == common::alias::canonical_table_name(super::LEDGER_ACCOUNTS_TABLE_NAME)
}

fn blueprint_requires_accounting(tables: &[TableDeclaration]) -> Result<bool, Status> {
    Ok(tables
        .iter()
        .filter(|table| !table.global && table.create)
        .any(|table| {
            table.has_column_type(&ACCOUNTING)
                || table.has_column_type(&ACCOUNT)
                || table.has_column_type(&FieldType::Money)
                || links_ledger(table)
        }))
}

/// Whether a declared local table links to the provisioned ledger. Links
/// resolve local tables first, so a local table's link to it is that one.
fn links_ledger(table: &TableDeclaration) -> bool {
    !table.global
        && table
            .link_targets()
            .any(|target| is_provisioned_profile_system_table(false, target))
}

fn declaration_requires_account_catalog(table: &TableDeclaration) -> Result<bool, Status> {
    if table.global {
        return Ok(false);
    }
    if table.has_column_type(&ACCOUNTING) || links_ledger(table) {
        return Ok(true);
    }
    scripts_read_ledger(table.scripts.iter().map(|script| script.script.as_str()))
}

fn contract_requires_account_catalog(table: &TableContract) -> Result<bool, Status> {
    if table.global {
        return Ok(false);
    }
    let settings = decode_table(&table.settings)?;
    if settings.accounting.is_some()
        || table
            .links
            .iter()
            .any(|link| is_provisioned_profile_system_table(link.target_global, &link.target_table))
    {
        return Ok(true);
    }
    scripts_read_ledger(table.scripts.iter().map(|script| script.script.as_str()))
}

fn scripts_read_ledger<'a>(scripts: impl Iterator<Item = &'a str>) -> Result<bool, Status> {
    let analyzer = DependencyAnalyzer::new(0);
    for script in scripts {
        if analyzer
            .analyze_script_dependencies(script)
            .map_err(Status::from)?
            .iter()
            .any(|dependency| {
                is_provisioned_profile_system_table(false, &dependency.name_in_script)
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn account_catalog_dependents(tables: &[TableDeclaration]) -> Result<Vec<String>, Status> {
    let mut names = Vec::new();
    for table in tables {
        if declaration_requires_account_catalog(table)? {
            names.push(table.name.clone());
        }
    }
    Ok(names)
}

fn blueprint_requires_accounts_system_table(tables: &[TableDeclaration]) -> bool {
    tables
        .iter()
        .filter(|table| !table.global && table.create)
        .any(|table| links_ledger(table) || table.has_column_type(&ACCOUNTING))
}

fn action(
    action: BlueprintActionKind,
    resource: impl Into<String>,
    detail: impl Into<String>,
) -> BlueprintAction {
    BlueprintAction {
        action,
        resource: resource.into(),
        detail: detail.into(),
        differences: None,
    }
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::contracts::ColumnContract;
    use common::blueprint::ScriptDeclaration;

    #[test]
    fn the_currency_setting_is_the_planned_accounting_currency() {
        let currency = |value: serde_json::Value| {
            AccountingBlueprint.accounting_currency(&BlueprintSettings::from([(
                "accounting_currency".into(),
                value,
            )]))
        };
        assert_eq!(currency("CZK".into()).unwrap(), Some(rusty_money::iso::CZK));
        assert_eq!(currency(serde_json::Value::Null).unwrap(), None);
        assert_eq!(
            currency("XYZ".into()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    fn declaration(name: &str, columns: &[(&str, &str)]) -> TableDeclaration {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "columns": columns
                .iter()
                .map(|(name, field_type)| serde_json::json!({ "name": name, "field_type": field_type }))
                .collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    #[test]
    fn typed_binding_roles_resolve_generated_display_names() {
        use super::super::AccountingColumnRole;
        use crate::capabilities::contracts::ModuleColumnRole;

        let mut entries = declaration("entries", &[("accounting", "accounting")]);
        entries
            .generated_aliases
            .insert("debit".into(), "Debit side".into());
        let plain = declaration("entries", &[("Debit", "money")]);
        for (role, column) in [
            (AccountingColumnRole::Name, "name"),
            (AccountingColumnRole::TaxPointDate, "tax_point_date"),
            (AccountingColumnRole::Account, "account"),
            (AccountingColumnRole::Debit, "Debit side"),
            (AccountingColumnRole::Credit, "credit"),
        ] {
            let role = ModuleColumnRole::Accounting(role);
            assert_eq!(
                AccountingBlueprint
                    .binding_column(&entries, role)
                    .unwrap()
                    .as_deref(),
                Some(column)
            );
            assert_eq!(
                AccountingBlueprint.binding_column(&plain, role).unwrap(),
                None
            );
        }
    }

    fn column(ordinal: i32, physical: &str, display: &str, field_type: &str) -> ColumnContract {
        ColumnContract {
            ordinal,
            physical_name: physical.into(),
            display_name: display.into(),
            field_type: FieldType::parse(field_type).unwrap(),
            rounding: common::money::MoneyRounding::None,
            currency: None,
            row_currency: Default::default(),
            generated_from_physical_column: None,
            generated_role: None,
            hidden_from_forms: false,
            invoice_template_managed: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            option_aliases: Vec::new(),
        }
    }

    fn table(name: &str, create: bool) -> TableContract {
        TableContract {
            name: name.to_string(),
            global: false,
            create,
            root_table: None,
            columns_json: serde_json::json!([]),
            indexes_json: serde_json::json!([]),
            row_display_columns: Vec::new(),
            default_currency: None,
            columns: Vec::new(),
            links: Vec::new(),
            projections: Vec::new(),
            conversions: Vec::new(),
            ledger_postings: Vec::new(),
            validations: Vec::new(),
            scripts: Vec::new(),
            settings: BlueprintSettings::from([("accounting".into(), serde_json::Value::Null)]),
        }
    }

    #[test]
    fn accounting_roles_fold_into_one_accounting_declaration() {
        let mut entries = table("entries", true);
        let mut debit = column(3, "3", "MD", "money");
        debit.rounding = common::money::MoneyRounding::HalfUp;
        debit.currency = Some("EUR".into());
        entries.columns = vec![
            column(0, "1", "C.Dokladu", "text"),
            column(1, "2", "Datum", "date"),
            debit,
            column(4, "4", "D", "money"),
            column(5, "account_id", "C.Uctu", "link(ledger_accounts)"),
            column(6, "6", "Popis", "text"),
        ];
        entries.settings = encode(TableSettings {
            accounting: Some(AccountingContract {
                name: "1".into(),
                account: "account_id".into(),
                tax_point_date: "2".into(),
                debit: "3".into(),
                credit: "4".into(),
            }),
        })
        .unwrap();
        let folds = fold_columns(&entries).unwrap();
        assert_eq!(folds.len(), 1);
        let declaration = folds[0].declaration.as_ref().unwrap();
        assert_eq!(declaration.field_type, Some(ACCOUNTING));
        assert_eq!(declaration.rounding, common::money::MoneyRounding::HalfUp);
        assert_eq!(declaration.currency.as_deref(), Some("EUR"));
        assert_eq!(folds[0].anchor, "1");
        assert_eq!(
            folds[0].generated,
            [
                ("name", "1"),
                ("tax_point_date", "2"),
                ("debit", "3"),
                ("credit", "4"),
                ("account", "account_id"),
            ]
            .map(|(generated, physical)| (generated.to_owned(), physical.to_owned()))
        );
    }

    #[test]
    fn an_account_currency_beside_an_account_folds_as_its_companion() {
        let mut accounts = table("accounts", true);
        accounts.columns = vec![
            column(0, "1", "C.Uctu", "account"),
            column(1, "2", "Mena", "account_currency"),
        ];
        let folds = fold_columns(&accounts).unwrap();
        assert_eq!(folds.len(), 1);
        assert!(folds[0].declaration.is_none());
        assert_eq!(folds[0].anchor, "1");
        assert_eq!(
            folds[0].generated,
            vec![("Account currency".to_owned(), "2".to_owned())]
        );
    }

    #[test]
    fn account_catalogues_are_created_before_the_tables_that_post_to_them() {
        let accounts = declaration("accounts", &[("Account", "account")]);
        let entries = declaration("entries", &[("accounting", "accounting")]);
        let notes = declaration("notes", &[("Text", "text")]);
        assert!(AccountingBlueprint.creates_before(&accounts, &entries));
        assert!(!AccountingBlueprint.creates_before(&entries, &accounts));
        assert!(!AccountingBlueprint.creates_before(&accounts, &notes));
    }

    #[test]
    fn account_catalog_dependencies_include_accounting_and_ledger_links() {
        let mut source = declaration("entries", &[("Text", "text")]);
        assert!(!declaration_requires_account_catalog(&source).unwrap());
        source.columns = declaration("entries", &[("accounting", "accounting")]).columns;
        assert!(declaration_requires_account_catalog(&source).unwrap());
        source.columns = declaration("entries", &[("Account", "link(LEDGER_ACCOUNTS)")]).columns;
        assert!(declaration_requires_account_catalog(&source).unwrap());
        assert!(blueprint_requires_accounts_system_table(
            std::slice::from_ref(&source)
        ));
        source.global = true;
        assert!(!declaration_requires_account_catalog(&source).unwrap());
        assert!(!blueprint_requires_accounts_system_table(
            std::slice::from_ref(&source)
        ));
    }

    #[test]
    fn account_catalog_dependencies_include_executable_ledger_script_references() {
        let mut source = declaration("report", &[("Text", "text")]);
        source.scripts.push(ScriptDeclaration {
            column: "Text".into(),
            script: "(steel_get_column \"ledger_accounts\" \"id\")".into(),
            description: None,
        });
        assert!(declaration_requires_account_catalog(&source).unwrap());
        source.scripts[0].script = "; ledger_accounts\n1".into();
        assert!(!declaration_requires_account_catalog(&source).unwrap());
    }
}
