use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::{
    Capability, Extensions, RowContext, RowInput, RowMutation, RowPhase, RowResponse,
};

pub(crate) struct AccountingCapability;

pub(crate) struct PostingOptions(pub common::proto::komp_ac::exchange_rates::ExchangeRateSelection);

struct PostingOutput(Option<i64>);
struct AccountDefinitionPath(String);

impl Capability for AccountingCapability {
    fn id(&self) -> &'static str {
        "accounting"
    }

    fn profile_blueprint(&self) -> Option<&impl crate::capabilities::ProfileBlueprint> {
        Some(&super::blueprint::AccountingBlueprint)
    }

    fn column_roles(&self) -> &'static [crate::capabilities::ColumnRole] { super::column_roles::ROLES }

    fn allows_system_column_alias(&self, canonical_alias: &str) -> bool {
        canonical_alias == common::system_column::ACCOUNT_API_COLUMN
    }

    fn resolve_column_role<'a, 'db>(&'a self, tx: &'a mut Transaction<'db, Postgres>, table_definition_id: i64, role: &'a str) -> impl std::future::Future<Output = Result<String, Status>> + Send + 'a {
        super::column_roles::resolve(tx, table_definition_id, role)
    }

    fn operations(&self) -> &'static [&'static str] {
        &["close_journal", "reopen_journal"]
    }

    fn execute<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        context: &'a crate::capabilities::OperationContext<'_>,
        operation: &'a str,
        input: &'a serde_json::Value,
    ) -> impl std::future::Future<Output = Result<serde_json::Value, Status>> + Send + 'a {
        super::operations::execute(tx, context, operation, input)
    }

    fn authorize_structured_search<'a>(
        &'a self,
        pool: &'a PgPool,
        role: &'a str,
        profile_name: &'a str,
        canonical_table_name: &'a str,
    ) -> impl std::future::Future<Output = Result<bool, Status>> + Send + 'a {
        async move {
            if canonical_table_name != super::LEDGER_ACCOUNTS_TABLE_NAME {
                return Ok(false);
            }
            super::search::authorize_catalog_search(pool, role, profile_name).await?;
            Ok(true)
        }
    }

    fn search_text_column(&self, canonical_table_name: &str) -> Option<&'static str> {
        (canonical_table_name == super::LEDGER_ACCOUNTS_TABLE_NAME).then_some("full_path")
    }

    fn public_projections<'a>(
        &'a self,
        pool: &'a PgPool,
        context: &'a crate::capabilities::PublicProjectionContext<'_>,
    ) -> impl std::future::Future<Output = Result<Vec<Box<dyn crate::capabilities::PublicProjection>>, Status>> + Send + 'a {
        async move {
            let projection = super::public_projection::AccountPathProjection::load(
                pool, context.profile_name, context.table_name, context.physical_to_display,
            ).await?;
            Ok(vec![Box::new(projection) as Box<dyn crate::capabilities::PublicProjection>])
        }
    }

    fn index_projections<'a>(
        &'a self,
        connection: &'a mut sqlx::PgConnection,
        profile_name: &'a str,
        table_definition_id: i64,
    ) -> impl std::future::Future<Output = Result<Vec<Box<dyn crate::capabilities::IndexProjection>>, Status>> + Send + 'a {
        super::index_projection::load(connection, profile_name, table_definition_id)
    }

    fn value_bindings<'a>(
        &'a self,
        connection: &'a mut sqlx::PgConnection,
        table_definition_id: i64,
    ) -> impl std::future::Future<Output = Result<Vec<std::sync::Arc<dyn crate::capabilities::ValueBinding>>, Status>> + Send + 'a {
        super::value_binding::load_value_bindings(connection, table_definition_id)
    }

    fn column_types(&self) -> &'static [crate::column_types::registry::ColumnTypeSpec] {
        super::schema::COLUMN_TYPES
    }

    fn storage_type(&self, field_type: &str) -> Option<&'static str> {
        super::schema::storage_type(field_type)
    }

    fn validation_type(&self, field_type: &str) -> Option<&'static str> {
        field_type.eq_ignore_ascii_case(super::schema::ACCOUNT_FIELD_TYPE).then_some("TEXT")
    }

    fn intrinsic_options(&self, field_type: &str) -> Option<crate::capabilities::IntrinsicOptions> {
        let values = if field_type.eq_ignore_ascii_case(super::schema::ACCOUNT_BALANCE_SIDE_FIELD_TYPE) {
            super::account_values::ACCOUNT_BALANCE_SIDES.as_slice()
        } else if field_type.eq_ignore_ascii_case(super::schema::ACCOUNT_STATEMENT_CLASS_FIELD_TYPE) {
            super::account_values::STATEMENT_CLASSES.as_slice()
        } else {
            return None;
        };
        Some(crate::capabilities::IntrinsicOptions { values, case_insensitive: true })
    }

    fn decimal_type(&self, field_type: &str) -> bool {
        super::schema::is_transfer_money_type(field_type)
    }

    fn column_semantics(&self, field_type: &str) -> Option<crate::table_definition::models::ColumnSemantics> {
        super::schema::column_semantics(field_type)
    }

    fn validate_declarations(&self, columns: &[common::proto::komp_ac::table_definition::ColumnDefinition]) -> Result<(), Status> {
        super::schema::validate_declarations(columns)
    }

    fn expand_column(
        &self,
        column: &common::proto::komp_ac::table_definition::ColumnDefinition,
        context: &mut crate::capabilities::ExpansionContext<'_>,
    ) -> Result<Option<Vec<crate::table_definition::models::ExpandedColumn>>, Status> {
        super::schema::expand_column(column, context)
    }

    fn prepare_definition(
        &self,
        request: &mut common::proto::komp_ac::table_definition::PostTableDefinitionRequest,
        global: bool,
        state: &mut Extensions,
    ) -> Result<(), Status> {
        super::table_definition::prepare_definition(request, global, state)
    }

    fn definition_column_names(&self, state: &Extensions, names: &mut std::collections::HashSet<String>) {
        super::table_definition::definition_column_names(state, names);
    }

    fn column_policy(
        &self,
        column: &common::proto::komp_ac::table_definition::ColumnDefinition,
        state: &Extensions,
    ) -> Result<crate::capabilities::ColumnPolicy, Status> {
        super::table_definition::column_policy(column, state)
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        &[super::GENERAL_LEDGER_TABLE_NAME, super::JOURNAL_LINES_TABLE_NAME, super::LEDGER_ACCOUNTS_TABLE_NAME]
    }

    fn indexes(&self, context: &crate::capabilities::IndexContext<'_>) -> Result<Vec<String>, Status> {
        if !super::schema::ACCOUNTING_TRANSFER_COLUMNS.iter().all(|name| context.columns.iter().any(|column| column.display_name == *name && super::schema::is_accounting_transfer_generated_type(column.field_type))) {
            return Ok(Vec::new());
        }
        let columns = context.columns.iter().map(|column| (column.display_name, column.physical_name)).collect::<Vec<_>>();
        super::table_definition::accounting_transfer_index_sql(context.profile_name, context.table_name, &columns, context.explicit_indexes)
    }

    fn system_tables(&self) -> &'static [crate::capabilities::SystemTablePolicy] {
        super::metadata::SYSTEM_TABLES
    }

    fn column_presentation(&self, context: &crate::capabilities::ColumnPresentationContext<'_>) -> crate::capabilities::ColumnPresentation {
        super::metadata::column_presentation(context)
    }

    fn column_metadata<'a>(
        &'a self,
        pool: &'a PgPool,
        table_definition_ids: &'a [i64],
    ) -> impl std::future::Future<Output = Result<Vec<(i64, String, crate::table_definition::models::ColumnSemantics)>, Status>> + Send + 'a {
        super::metadata::column_metadata(pool, table_definition_ids)
    }

    fn column_restrictions<'a>(
        &'a self,
        connection: &'a mut sqlx::PgConnection,
        table_definition_id: i64,
    ) -> impl std::future::Future<Output = Result<Vec<(i64, crate::capabilities::ColumnRestrictions)>, Status>> + Send + 'a {
        super::column_restrictions::load(connection, table_definition_id)
    }

    fn remove_columns<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        table_definition_id: i64,
        physicals: &'a [&'a str],
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        super::periods::revaluation::guard_config_removal(tx, table_definition_id, physicals)
    }

    fn definition<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        phase: crate::capabilities::DefinitionPhase,
        context: crate::capabilities::DefinitionContext<'a>,
        columns: &'a [crate::table_definition::managed_table::ManagedColumnDefinition],
        state: &'a Extensions,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        super::table_definition::definition(tx, phase, context, columns, state)
    }

    fn profile_copy<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        phase: crate::capabilities::ProfileCopyPhase,
        context: &'a crate::capabilities::ProfileCopyContext<'_>,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        super::profile::copy(tx, phase, context)
    }

    fn bootstrap<'a, 'db>(&'a self, tx: &'a mut Transaction<'db, Postgres>) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        super::profile::bootstrap(tx)
    }

    fn delete_profile<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        schema_id: i64,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        super::profile::delete(tx, schema_id)
    }

    fn row_input<'a>(
        &'a self,
        pool: &'a PgPool,
        input: &'a mut RowInput<'_>,
        _state: &'a mut Extensions,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        async move {
            if input.mutation == RowMutation::Update {
                if let Some(column) =
                    super::account_column_physical_name(pool, input.table.table_definition_id)
                        .await?
                    && input.data.contains_key(&column)
                {
                    return Err(Status::failed_precondition(
                        "An ACCOUNT value cannot be changed after its row has been created",
                    ));
                }
            }
            if let Some(column) = input.columns.iter().find(|column| {
                crate::accounting::schema::is_accounting_transfer_source_type(
                    &column.field_type,
                ) && input.data.contains_key(&column.name)
            }) {
                return Err(Status::invalid_argument(format!(
                    "Accounting transfer source column '{}' is read-only",
                    input.names.alias(&column.name)?,
                )));
            }
            let logical_types = input
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.field_type.clone()))
                .collect();
            if input.mutation == RowMutation::Insert {
                super::account_values::apply_account_balance_side_defaults(
                    input.data,
                    &logical_types,
                );
            }
            super::account_values::validate_account_group_values(input.data, &logical_types)?;
            let binding = crate::accounting::value_binding::load_account_binding(
                pool,
                input.table.table_definition_id,
            )
            .await?;
            crate::accounting::value_binding::resolve_account_input(
                pool,
                input.table.profile_name,
                input.table.table_definition_id,
                binding.as_ref(),
                input.mutation == RowMutation::Insert,
                input.data,
            )
            .await
        }
    }

    fn prepare_write<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        input: &'a mut RowInput<'_>,
        state: &'a mut Extensions,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        async move {
            if input.mutation == RowMutation::Insert {
                if let Some(path) = super::resolve_account_definition_input(
                    tx,
                    input.table.profile_name,
                    input.table.table_definition_id,
                    input.data,
                )
                .await?
                {
                    state.insert(AccountDefinitionPath(path));
                }
            }
            Ok(())
        }
    }

    fn storage_error(&self, error: &sqlx::Error, state: &Extensions) -> Option<Status> {
        let error = error.as_database_error()?;
        if error.code().as_deref() == Some("23505")
            && error.constraint() == Some("account_catalog_account_unique")
        {
            return state.get::<AccountDefinitionPath>().map(|path| {
                Status::already_exists(format!("Account path '{}' already exists", path.0))
            });
        }
        None
    }

    fn row<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        phase: RowPhase,
        context: &'a RowContext<'_>,
        output: &'a mut Extensions,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send + 'a {
        async move {
            let table = context.table;
            let record_id = || {
                context
                    .record_id
                    .ok_or_else(|| crate::error::internal("Stored row hook has no record ID"))
            };
            match (phase, context.mutation) {
                (RowPhase::BeforeWrite, RowMutation::Insert) => {}
                (RowPhase::BeforeWrite, RowMutation::Update) => {
                    let previous = context
                        .previous
                        .ok_or_else(|| crate::error::internal("Update hook has no previous row"))?;
                    let changes = context
                        .changes
                        .ok_or_else(|| crate::error::internal("Update hook has no changes"))?;
                    super::periods::revaluation::guard_config_edit(
                        tx,
                        table.table_definition_id,
                        previous,
                        changes,
                    )
                    .await?;
                }
                (RowPhase::BeforeWrite, RowMutation::Delete) => {
                    super::periods::revaluation::guard_rule_delete(tx, table.table_definition_id)
                        .await?;
                    super::remove_account_row(
                        tx,
                        table.profile_name,
                        table.table_definition_id,
                        record_id()?,
                    )
                    .await?;
                }
                (RowPhase::AfterWrite, RowMutation::Delete) => {
                    super::soft_delete_source_lines(tx, table.table_definition_id, record_id()?)
                        .await?;
                }
                (RowPhase::AfterWrite, mutation) => {
                    super::periods::revaluation::validate_catalogue(
                        tx,
                        table.profile_name,
                        table.table_definition_id,
                    )
                    .await?;
                    let selection = context
                        .options
                        .get::<PostingOptions>()
                        .map(|options| options.0.clone());
                    let journal_id = if mutation == RowMutation::Insert {
                        super::post_after_insert(
                            tx,
                            table.schema_id,
                            table.table_definition_id,
                            table.table_name,
                            table.qualified_table,
                            record_id()?,
                            context.revision,
                            selection,
                            context.actor_id,
                        )
                        .await?
                    } else {
                        super::repost_after_update(
                            tx,
                            table.schema_id,
                            table.table_definition_id,
                            table.table_name,
                            table.qualified_table,
                            record_id()?,
                            context.revision,
                            selection,
                            context.actor_id,
                        )
                        .await?
                    };
                    output.insert(PostingOutput(journal_id));
                }
            }
            Ok(())
        }
    }

    fn decorate_response(&self, output: &Extensions, response: &mut RowResponse<'_>) {
        if let Some(posting) = output.get::<PostingOutput>() {
            match response {
                RowResponse::Insert(response) => response.journal_id = posting.0,
                RowResponse::Update(response) => response.journal_id = posting.0,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use common::proto::komp_ac::tables_data::{PostTableDataResponse, PutTableDataResponse};

    use super::*;

    #[test]
    fn posting_results_are_exposed_by_the_domain_for_both_write_paths() {
        let mut output = Extensions::default();
        output.insert(PostingOutput(Some(42)));
        let mut inserted = PostTableDataResponse::default();
        let mut updated = PutTableDataResponse::default();
        AccountingCapability.decorate_response(&output, &mut RowResponse::Insert(&mut inserted));
        AccountingCapability.decorate_response(&output, &mut RowResponse::Update(&mut updated));
        assert_eq!(inserted.journal_id, Some(42));
        assert_eq!(updated.journal_id, Some(42));

        output.insert(PostingOutput(None));
        AccountingCapability.decorate_response(&output, &mut RowResponse::Insert(&mut inserted));
        assert_eq!(inserted.journal_id, None);
    }
}
