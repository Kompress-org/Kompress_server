use common::field_type::{AccountingField, FieldType};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::posting::PostingOutput;
use crate::column_types::storage::Storage;
use crate::capabilities::contracts::{
    Capability, RowContext, RowInput, RowMutation, RowPhase, RowResponse, TableGroup,
};

#[derive(Clone, Copy)]
pub(crate) struct AccountingCapability;

pub(crate) struct AccountDefinitionNumber(String);

pub(super) fn posting_reference(
    record_id: i64,
) -> common::proto::kompress::common::ModuleRecordReference {
    common::proto::kompress::common::ModuleRecordReference {
        module_id: "accounting".into(),
        table_name: super::JOURNAL_BOOKS_TABLE_NAME.into(),
        record_id,
    }
}

impl Capability for AccountingCapability {
    fn supports_inventory_accounting(&self) -> bool {
        true
    }

    async fn uses_inventory_binding(
        &self,
        connection: &mut PgConnection,
        schema_id: i64,
        binding_id: i64,
    ) -> Result<bool, Status> {
        super::inventory::uses_binding(connection, schema_id, binding_id).await
    }

    fn authorize_inventory_accounting_read(&self, role: &str, profile: &str) -> Result<(), Status> {
        super::inventory::authorize_read(role, profile)
    }

    async fn inventory_accounting_currency(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<String, Status> {
        super::inventory::profile_currency(tx, schema_id).await
    }

    async fn inventory_accounting_revisions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<Vec<(i64, i64, bool)>, Status> {
        super::inventory::posting_revisions(tx, schema_id).await
    }
    type DefinitionState = super::table_definition::AccountingDefinition;
    type WriteState = AccountDefinitionNumber;
    type WriteOutput = PostingOutput;
    type RowOptions = ();
    type ValueBinding = super::value_binding::AccountValueBinding;
    type IndexProjection = super::index_projection::AccountIndexProjection;
    type PublicProjection = super::public_projection::AccountNumberProjection;
    type ProfileBlueprint = super::blueprint::AccountingBlueprint;

    fn id(&self) -> &'static str {
        "accounting"
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Accounting",
            &[("sk", "Účtovníctvo"), ("cs", "Účetnictví"), ("hu", "Könyvelés")],
        )
    }

    fn exclusive_roles(&self) -> &'static [common::proto::kompress::table_definition::ModuleRole] {
        &[common::proto::kompress::table_definition::ModuleRole::AccountingEngine]
    }

    fn exposed_data(&self) -> &'static [crate::capabilities::contracts::DataExport] {
        &[
            super::data_exports::PERIOD_BALANCES,
            super::data_exports::REPORT_ACCOUNT_METADATA,
            super::data_exports::REPORT_CLOSING_ACTIVITY,
        ]
    }

    fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        super::tables::declarations()
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/accounting"))
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(super::blueprint::AccountingBlueprint)
    }

    fn column_roles(&self) -> &'static [crate::capabilities::contracts::ColumnRole] {
        super::column_roles::ROLES
    }

    fn allows_system_column_alias(&self, canonical_alias: &str) -> bool {
        canonical_alias == common::system_column::ACCOUNT_API_COLUMN
    }

    async fn resolve_column_role(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<String, Status> {
        match role {
            crate::capabilities::contracts::ModuleColumnRole::Accounting(role) => {
                super::column_roles::resolve(tx, table_definition_id, role).await
            }
        }
    }

    fn operations(&self) -> &'static [&'static str] {
        &["close_journal", "reopen_journal"]
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &crate::capabilities::contracts::OperationContext<'_>,
        operation: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Status> {
        super::operations::execute(tx, context, operation, input).await
    }

    fn handles_structured_search(&self, canonical_table_name: &str) -> bool {
        canonical_table_name == super::LEDGER_ACCOUNTS_TABLE_NAME
    }

    async fn authorize_structured_search(
        &self,
        pool: &PgPool,
        role: &str,
        profile_name: &str,
        canonical_table_name: &str,
    ) -> Result<bool, Status> {
        if canonical_table_name != super::LEDGER_ACCOUNTS_TABLE_NAME {
            return Ok(false);
        }
        super::search::authorize_catalog_search(pool, role, profile_name).await?;
        Ok(true)
    }

    fn search_text_column(&self, canonical_table_name: &str) -> Option<&'static str> {
        (canonical_table_name == super::LEDGER_ACCOUNTS_TABLE_NAME).then_some("number")
    }

    fn public_row_display_columns(&self, canonical_table_name: &str) -> Option<Vec<String>> {
        (canonical_table_name == super::LEDGER_ACCOUNTS_TABLE_NAME)
            .then(|| vec![common::system_column::ACCOUNT_API_COLUMN.to_string()])
    }

    async fn public_projections(
        &self,
        pool: &PgPool,
        context: &crate::capabilities::contracts::PublicProjectionContext<'_>,
    ) -> Result<Vec<Self::PublicProjection>, Status> {
        let projection = super::public_projection::AccountNumberProjection::load(
            pool,
            context.profile_name,
            context.table_name,
            context.physical_to_display,
        )
        .await?;
        Ok(vec![projection])
    }

    async fn index_projections(
        &self,
        connection: &mut sqlx::PgConnection,
        profile_name: &str,
        table_definition_id: i64,
    ) -> Result<Vec<Self::IndexProjection>, Status> {
        super::index_projection::load(connection, profile_name, table_definition_id).await
    }

    async fn value_bindings(
        &self,
        connection: &mut sqlx::PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<Self::ValueBinding>, Status> {
        super::value_binding::load_value_bindings(connection, table_definition_id).await
    }

    fn column_types(&self) -> &'static [crate::column_types::registry::ColumnTypeSpec] {
        super::schema::COLUMN_TYPES
    }

    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        let FieldType::Accounting(kind) = field_type else { return None };
        match kind {
            AccountingField::Account
            | AccountingField::TableRef
            | AccountingField::ColumnRef
            | AccountingField::InventoryAccountRef => Some(Storage::BigInt),
            AccountingField::Accounting => None,
            AccountingField::AccountGroup
            | AccountingField::BalanceSide
            | AccountingField::StatementClass
            | AccountingField::AccountCurrency
            | AccountingField::RevaluationMode
            | AccountingField::RevaluationAdjustment
            | AccountingField::RevaluationGain
            | AccountingField::RevaluationLoss
            | AccountingField::RevaluationPolicy
            | AccountingField::RevaluationSource
            | AccountingField::RevaluationPeriod
            | AccountingField::PaymentMethod
            | AccountingField::InventoryAccountingEffect
            | AccountingField::InventoryRecognitionTrigger => Some(Storage::Text),
            AccountingField::CarryForwardLineKind
            | AccountingField::CarryForwardGroupBy
            | AccountingField::CarryForwardTake
            | AccountingField::CarryForwardWhen
            | AccountingField::CarryForwardTargetMode
            | AccountingField::CarryForwardAttribute
            | AccountingField::CarryForwardOperator => None,
        }
    }

    fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        let FieldType::Accounting(kind) = field_type else { return None };
        match kind {
            AccountingField::Account => Some(Storage::Text),
            AccountingField::Accounting
            | AccountingField::AccountGroup
            | AccountingField::BalanceSide
            | AccountingField::StatementClass
            | AccountingField::AccountCurrency
            | AccountingField::RevaluationMode
            | AccountingField::RevaluationAdjustment
            | AccountingField::RevaluationGain
            | AccountingField::RevaluationLoss
            | AccountingField::RevaluationPolicy
            | AccountingField::RevaluationSource
            | AccountingField::RevaluationPeriod
            | AccountingField::PaymentMethod
            | AccountingField::TableRef
            | AccountingField::ColumnRef
            | AccountingField::InventoryAccountRef
            | AccountingField::InventoryAccountingEffect
            | AccountingField::InventoryRecognitionTrigger
            | AccountingField::CarryForwardLineKind
            | AccountingField::CarryForwardGroupBy
            | AccountingField::CarryForwardTake
            | AccountingField::CarryForwardWhen
            | AccountingField::CarryForwardTargetMode
            | AccountingField::CarryForwardAttribute
            | AccountingField::CarryForwardOperator => None,
        }
    }

    fn intrinsic_options(
        &self,
        field_type: &FieldType,
    ) -> Option<crate::capabilities::contracts::IntrinsicOptions> {
        let FieldType::Accounting(kind) = field_type else { return None };
        let (values, case_insensitive) = match kind {
            AccountingField::BalanceSide => (super::account_values::ACCOUNT_BALANCE_SIDES.as_slice(), true),
            AccountingField::StatementClass => (super::account_values::STATEMENT_CLASSES.as_slice(), true),
            AccountingField::PaymentMethod => (super::cash_rounding::PaymentMethod::VALUES, false),
            AccountingField::InventoryAccountingEffect => (
                crate::modules::inventory_valuation::integration::EffectKind::VALUES, false,
            ),
            AccountingField::InventoryRecognitionTrigger => (
                crate::modules::inventory_valuation::integration::RecognitionTrigger::VALUES, false,
            ),
            AccountingField::CarryForwardLineKind
            | AccountingField::CarryForwardGroupBy
            | AccountingField::CarryForwardTake
            | AccountingField::CarryForwardWhen
            | AccountingField::CarryForwardTargetMode
            | AccountingField::CarryForwardAttribute
            | AccountingField::CarryForwardOperator
            | AccountingField::Account
            | AccountingField::Accounting
            | AccountingField::AccountGroup
            | AccountingField::AccountCurrency
            | AccountingField::RevaluationMode
            | AccountingField::RevaluationAdjustment
            | AccountingField::RevaluationGain
            | AccountingField::RevaluationLoss
            | AccountingField::RevaluationPolicy
            | AccountingField::RevaluationSource
            | AccountingField::RevaluationPeriod
            | AccountingField::TableRef
            | AccountingField::ColumnRef
            | AccountingField::InventoryAccountRef => return None,
        };
        Some(crate::capabilities::contracts::IntrinsicOptions { values, case_insensitive })
    }

    fn validate_declarations(
        &self,
        columns: &[crate::table_definition::models::ColumnDeclaration],
    ) -> Result<(), Status> {
        super::schema::validate_declarations(columns)
    }

    fn expand_column(
        &self,
        column: &crate::table_definition::models::ColumnDeclaration,
        context: &mut crate::capabilities::contracts::ExpansionContext<'_>,
    ) -> Result<Option<Vec<crate::table_definition::models::ExpandedColumn>>, Status> {
        super::schema::expand_column(column, context)
    }

    fn uses_definition(
        &self,
        request: &crate::table_definition::models::TableDefinitionRequest,
    ) -> bool {
        request.columns.iter().any(|column| {
            self.column_types()
                .iter()
                .any(|spec| spec.describes(&column.field_type))
        })
    }

    fn prepare_definition(
        &self,
        request: &mut crate::table_definition::models::TableDefinitionRequest,
        global: bool,
    ) -> Result<Option<Self::DefinitionState>, Status> {
        super::table_definition::prepare_definition(request, global).map(Some)
    }

    fn definition_column_names(
        &self,
        state: Option<&Self::DefinitionState>,
        names: &mut std::collections::HashSet<String>,
    ) {
        super::table_definition::definition_column_names(state, names);
    }

    fn column_policy(
        &self,
        column: &crate::table_definition::models::ColumnDeclaration,
        state: Option<&Self::DefinitionState>,
    ) -> Result<crate::capabilities::contracts::ColumnPolicy, Status> {
        super::table_definition::column_policy(column, state)
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        super::tables::CATALOG_TABLES
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        &[
            super::transfer_policy::TABLE,
            super::periods::profit_loss::CLOSING_ACCOUNTS,
            super::inventory_tables::ACCOUNTING_RULES,
            super::JOURNAL_BOOKS_TABLE_NAME,
            super::JOURNAL_LINES_TABLE_NAME,
            super::LEDGER_ACCOUNTS_TABLE_NAME,
            super::periods::revaluation_setup::TABLE,
            super::periods::profit_loss_setup::TABLE,
        ]
    }

    fn system_tables(&self) -> &'static [crate::capabilities::contracts::SystemTablePolicy] {
        super::metadata::SYSTEM_TABLES
    }

    fn column_presentation(
        &self,
        context: &crate::capabilities::contracts::ColumnPresentationContext<'_>,
    ) -> crate::capabilities::contracts::ColumnPresentation {
        super::metadata::column_presentation(context)
    }

    async fn column_metadata(
        &self,
        pool: &PgPool,
        table_definition_ids: &[i64],
    ) -> Result<
        Vec<(
            i64,
            String,
            crate::table_definition::models::ColumnSemantics,
        )>,
        Status,
    > {
        super::metadata::column_metadata(pool, table_definition_ids).await
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, crate::capabilities::contracts::ColumnRestrictions)>, Status> {
        super::column_restrictions::load(connection, table_definition_id).await
    }

    async fn remove_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        physicals: &[&str],
    ) -> Result<(), Status> {
        super::periods::revaluation::guard_config_removal(tx, table_definition_id, physicals).await
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::DefinitionPhase,
        context: crate::capabilities::contracts::DefinitionContext<'_>,
        columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        state: Option<&Self::DefinitionState>,
    ) -> Result<(), Status> {
        super::table_definition::definition(tx, phase, context, columns, state).await
    }

    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::ProfileCopyPhase,
        context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        super::profile::copy(tx, phase, context).await
    }

    async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        super::profile::activate(tx, context).await
    }

    async fn activate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        super::profile::activate(tx, context).await
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        super::inventory::validate_deactivation(&mut **tx, context.schema_id).await?;
        super::profile::validate_deactivation(tx, context.schema_id).await
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        super::inventory::delete_profile(&mut **tx, schema_id).await?;
        super::profile::delete(tx, schema_id).await
    }

    async fn row_input(
        &self,
        connection: &mut PgConnection,
        input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<(), Status> {
        if input.table.table_name == super::transfer_policy::TABLE
            && input.mutation == RowMutation::Insert
        {
            super::transfer_policy::fill_defaults(input.data)?;
        }
        let has_account_definition = input.columns.iter().any(|column| {
            column.field_type == FieldType::Accounting(AccountingField::Account)
        });
        if input.mutation == RowMutation::Update && has_account_definition {
            if let Some(column) =
                super::account_column_physical_name(&mut *connection, input.table.table_definition_id).await?
                && input.data.contains_key(&column)
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-53d40c80e81e",
                ));
            }
        }
        let has_account_value_columns = input.columns.iter().any(|column| {
            matches!(
                column.field_type,
                FieldType::Accounting(AccountingField::BalanceSide | AccountingField::AccountGroup)
            )
        });
        if has_account_value_columns {
            let logical_types = input
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.field_type.clone()))
                .collect::<std::collections::HashMap<_, _>>();
            if input.mutation == RowMutation::Insert {
                super::account_values::apply_account_balance_side_defaults(
                    input.data,
                    &logical_types,
                );
            }
            super::account_values::validate_account_group_values(input.data, &logical_types)?;
        }
        let may_have_account_binding = has_account_definition
            || input.table.table_name == super::JOURNAL_LINES_TABLE_NAME
            || input.columns.iter().any(|column| {
                column.field_type.link_target().is_some_and(|target| {
                    common::alias::canonical_table_name(target) == super::LEDGER_ACCOUNTS_TABLE_NAME
                })
            });
        if !may_have_account_binding {
            return Ok(());
        }
        let binding = crate::modules::accounting::value_binding::load_account_binding(
            &mut *connection,
            input.table.table_definition_id,
        )
        .await?;
        crate::modules::accounting::value_binding::resolve_account_input(
            connection,
            input.table.profile_name,
            input.table.table_definition_id,
            binding.as_ref(),
            input.mutation == RowMutation::Insert,
            input.reference_match,
            input.data,
        )
        .await
    }

    async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<Option<Self::WriteState>, Status> {
        if input.table.table_name == super::inventory_tables::ACCOUNTING_RULES {
            crate::capabilities::for_schema_on(&mut **tx, input.table.schema_id)
                .await?
                .require_modules(&["inventory_valuation"])?;
            crate::modules::inventory_valuation::integration::lock(tx, input.table.schema_id)
                .await?;
        }
        let canonical_name = common::alias::canonical_table_name(input.table.table_name);
        if matches!(
            canonical_name.as_str(),
            super::periods::profit_loss_setup::TABLE | super::periods::profit_loss::CLOSING_ACCOUNTS
        ) {
            super::periods::profit_loss::guard_mutation(tx, input.table.table_definition_id)
                .await?;
        }
        if input.mutation == RowMutation::Insert
            && input.columns.iter().any(|column| {
                column.field_type == FieldType::Accounting(AccountingField::Account)
            })
        {
            if let Some(path) = super::resolve_account_definition_input(
                tx,
                input.table.profile_name,
                input.table.table_definition_id,
                input.data,
            )
            .await?
            {
                return Ok(Some(AccountDefinitionNumber(path)));
            }
        }
        Ok(None)
    }

    fn storage_error(
        &self,
        error: &sqlx::Error,
        state: Option<&Self::WriteState>,
    ) -> Option<Status> {
        let error = error.as_database_error()?;
        if error.code().as_deref() == Some("23505") {
            match error.constraint() {
                Some("accounting_cash_rounding_accounts_profile") => {
                    return Some(crate::i18n::status(
                        tonic::Code::AlreadyExists,
                        "server-b9d4fedb8546",
                    ));
                }
                Some("accounting_cash_rounding_rules_table") => {
                    return Some(crate::i18n::status(
                        tonic::Code::AlreadyExists,
                        "server-be1f9142543a",
                    ));
                }
                _ => {}
            }
        }
        if error.code().as_deref() == Some("23505")
            && error.constraint() == Some("accounting_closing_accounts_unique")
        {
            return Some(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-48b088dd6e55",
            ));
        }
        if error.code().as_deref() == Some("23505")
            && error.constraint() == Some("accounting_transfer_settings_singleton")
        {
            return Some(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-ecde14f62025",
            ));
        }
        if error.code().as_deref() == Some("23505")
            && error.constraint() == Some("profit_loss_transfer_rule_singleton")
        {
            return Some(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-d359cbb0ece6",
            ));
        }
        if error.code().as_deref() == Some("23505")
            && error.constraint() == Some("account_catalog_account_unique")
        {
            return state.map(|path| {
                crate::i18n::status_args(
                    tonic::Code::AlreadyExists,
                    "server-template-fd6936dcb9fa",
                    &[("v0", format!("{}", path.0))],
                )
            });
        }
        None
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, Self::RowOptions>,
    ) -> Result<Option<Self::WriteOutput>, Status> {
        let table = context.table;
        if (phase, context.mutation) == (RowPhase::BeforeWrite, RowMutation::Insert) {
            super::periods::lifecycle::ensure_insert_allowed_after_approval(
                tx,
                table.schema_id,
                table.table_definition_id,
            )
            .await?;
        }
        if matches!(
            table.table_name,
            super::cash_rounding::ACCOUNTS | super::cash_rounding::RULES
        ) {
            super::cash_rounding::row(tx, phase, context).await?;
            return Ok(None);
        }
        if table.table_name == super::transfer_policy::TABLE {
            super::transfer_policy::row(tx, phase, context).await?;
            return Ok(None);
        }
        if table.table_name == super::inventory_tables::ACCOUNTING_RULES {
            super::inventory_rules::row(tx, phase, context).await?;
            return Ok(None);
        }
        let record_id = || {
            context
                .record_id
                .ok_or_else(|| crate::error::internal("Stored row hook has no record ID"))
        };
        let canonical_name = common::alias::canonical_table_name(table.table_name);
        let is_pl_table = matches!(
            canonical_name.as_str(),
            super::periods::profit_loss_setup::TABLE | super::periods::profit_loss::CLOSING_ACCOUNTS
        );
        let is_reval_rules = canonical_name == super::periods::revaluation_setup::TABLE;
        match (phase, context.mutation) {
            (RowPhase::BeforeWrite, RowMutation::Insert) => {}
            (RowPhase::BeforeWrite, RowMutation::Update) => {
                let previous = context
                    .previous
                    .ok_or_else(|| crate::error::internal("Update hook has no previous row"))?;
                let changes = context
                    .changes
                    .ok_or_else(|| crate::error::internal("Update hook has no changes"))?;
                let reval_types = super::periods::revaluation::CONFIG_TYPES
                    .map(|kind| kind.to_string())
                    .to_vec();
                let (is_account_catalogue, has_reval_config): (bool, bool) = sqlx::query_as(
                    "SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE table_definition_id = $1),
                            EXISTS (SELECT 1 FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = ANY($2))",
                )
                .bind(table.table_definition_id)
                .bind(&reval_types)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
                if is_account_catalogue {
                    super::accounts::tracking::guard_account_edit(
                        tx,
                        table.profile_name,
                        table.table_definition_id,
                        record_id()?,
                        previous,
                        changes,
                    )
                    .await?;
                }
                if is_reval_rules || has_reval_config {
                    super::periods::revaluation::guard_config_edit(
                        tx,
                        table.table_definition_id,
                        previous,
                        changes,
                    )
                    .await?;
                }
            }
            (RowPhase::BeforeWrite, RowMutation::Delete) => {
                if is_pl_table {
                    super::periods::profit_loss::guard_mutation(tx, table.table_definition_id)
                        .await?;
                }
                if is_reval_rules {
                    super::periods::revaluation::guard_rule_delete(tx, table.table_definition_id)
                        .await?;
                }
                super::remove_account_row(
                    tx,
                    table.profile_name,
                    table.table_definition_id,
                    record_id()?,
                )
                .await?;
            }
            (RowPhase::AfterWrite, RowMutation::Delete) => {
                super::posting::reverse_source_lines_for_enabled_schema(
                    tx,
                    table.schema_id,
                    table.table_definition_id,
                    record_id()?,
                )
                .await?;
            }
            (RowPhase::AfterWrite, mutation) => {
                let reval_types = super::periods::revaluation::CONFIG_TYPES
                    .map(|kind| kind.to_string())
                    .to_vec();
                let (
                    is_account_catalogue,
                    has_reval_config,
                    name_col,
                    account_col,
                    date_col,
                    debit_col,
                    credit_col,
                    amount_col,
                ): (
                    bool,
                    bool,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                ) = sqlx::query_as(
                    "SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE table_definition_id = $1),
                            EXISTS (SELECT 1 FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = ANY($2)),
                            accounting.name_physical_column,
                            accounting.account_physical_column,
                            accounting.tax_point_date_physical_column,
                            accounting.debit_physical_column,
                            accounting.credit_physical_column,
                            accounting.accounting_amount_physical_column
                     FROM (SELECT 1) _probe
                     LEFT JOIN table_accounting_definitions accounting
                       ON accounting.table_definition_id = $1",
                )
                .bind(table.table_definition_id)
                .bind(&reval_types)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
                if is_pl_table || is_account_catalogue {
                    super::periods::profit_loss::validate_configuration(
                        tx,
                        table.profile_name,
                        table.table_definition_id,
                    )
                    .await?;
                }
                if is_reval_rules || is_account_catalogue || has_reval_config {
                    super::periods::revaluation::validate_catalogue(
                        tx,
                        table.profile_name,
                        table.table_definition_id,
                    )
                    .await?;
                }
                let accounting_definition = match (name_col, account_col, date_col, debit_col, credit_col) {
                    (Some(name), Some(account), Some(tax_point_date), Some(debit), Some(credit)) => {
                        Some(super::AccountingColumns {
                            name,
                            account,
                            tax_point_date,
                            debit,
                            credit,
                            accounting_amount: amount_col,
                        })
                    }
                    _ => None,
                };
                let Some(definition) = accounting_definition else {
                    return Ok(Some(PostingOutput::default()));
                };
                let output = if mutation == RowMutation::Insert {
                    super::posting::post_after_insert_with_definition(
                        tx,
                        table.schema_id,
                        table.table_definition_id,
                        record_id()?,
                        context.revision,
                        &definition,
                    )
                    .await?
                } else {
                    use super::posting::SourceChange;
                    let changed = context.changes.is_some_and(|changes| changes.iter().any(|(column, value)|
                        !value.same_value(context.previous.and_then(|previous| previous.get(column)).unwrap_or(&crate::catalog::shared::cell::Cell::Empty))));
                    let change = if !changed {
                        SourceChange::Unchanged
                    } else if context.result_refresh {
                        SourceChange::Refresh
                    } else {
                        SourceChange::Edit
                    };
                    super::posting::repost_after_update_with_definition(
                        tx,
                        table.schema_id,
                        table.table_definition_id,
                        record_id()?,
                        context.revision,
                        &definition,
                        change,
                    )
                    .await?
                };
                return Ok(Some(output));
            }
        }
        Ok(None)
    }

    fn decorate_response(&self, output: &Self::WriteOutput, response: &mut RowResponse<'_>) {
        match response {
            RowResponse::Insert(response) => response
                .module_records
                .extend(output.journal_id.map(posting_reference)),
            RowResponse::Update(response) => response
                .module_records
                .extend(output.journal_id.map(posting_reference)),
        }
    }
}

#[cfg(test)]
mod tests {
    use common::proto::kompress::tables_data::{PostTableDataResponse, PutTableDataResponse};

    use super::*;

    #[test]
    fn posting_results_are_exposed_by_the_domain_for_both_write_paths() {
        let registry = crate::capabilities::registry();
        let mut output = vec![crate::capabilities::ModuleWriteOutput::Accounting(
            AccountingCapability,
            PostingOutput { journal_id: Some(42), changed: None },
        )];
        let mut inserted = PostTableDataResponse::default();
        let mut updated = PutTableDataResponse::default();
        registry.decorate_response(&output, &mut RowResponse::Insert(&mut inserted));
        registry.decorate_response(&output, &mut RowResponse::Update(&mut updated));
        assert_eq!(inserted.module_records, vec![posting_reference(42)]);
        assert_eq!(updated.module_records, vec![posting_reference(42)]);

        output.clear();
        registry.decorate_response(&output, &mut RowResponse::Insert(&mut inserted));
        registry.decorate_response(&output, &mut RowResponse::Update(&mut updated));
        assert_eq!(inserted.module_records, vec![posting_reference(42)]);
        assert_eq!(updated.module_records, vec![posting_reference(42)]);

        output.push(crate::capabilities::ModuleWriteOutput::Accounting(
            AccountingCapability,
            PostingOutput::default(),
        ));
        registry.decorate_response(&output, &mut RowResponse::Insert(&mut inserted));
        registry.decorate_response(&output, &mut RowResponse::Update(&mut updated));
        assert_eq!(inserted.module_records, vec![posting_reference(42)]);
        assert_eq!(updated.module_records, vec![posting_reference(42)]);
    }
}
