use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, DefinitionContext, DefinitionPhase, ModuleContext, RowContext, RowMutation,
    RowPhase, SystemAccess, SystemTablePolicy, TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;

#[derive(Clone, Copy)]
pub(crate) struct SingleEntryAccountingCapability;

pub(super) const BOOKS: &[&str] = &[
    "se_periods",
    "se_cash_accounts",
    "se_categories",
    "se_book_classes",
    "se_form_lines",
    "se_fx_rules",
    "se_postings",
    "se_posting_lines",
    "se_obligations",
    "se_stock",
    "se_stock_counts",
];

const fn policy(name: &'static str) -> SystemTablePolicy {
    SystemTablePolicy {
        name,
        blocks_deactivation: false,
        access: SystemAccess::Locked,
        write_error: Some("server-4d76f292c006"),
        delete_error: Some("server-7f37e12379fa"),
    }
}

const POLICIES: &[SystemTablePolicy] = &[
    policy("se_periods"),
    policy("se_cash_accounts"),
    policy("se_categories"),
    policy("se_category_history"),
    policy("se_book_classes"),
    policy("se_class_history"),
    policy("se_form_lines"),
    policy("se_form_parts"),
    policy("se_form_history"),
    policy("se_fx_rules"),
    policy("se_fx_history"),
    policy("se_postings"),
    policy("se_posting_lines"),
    policy("se_obligations"),
    policy("se_stock"),
    policy("se_cash_history"),
    policy("se_stock_counts"),
    policy("se_count_lines"),
];

async fn guard_history(tx: &mut Transaction<'_, Postgres>, schema: i64) -> Result<(), Status> {
    super::storage::lock(&mut **tx, schema).await?;
    let exists: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM se_postings WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM se_obligations WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_comparatives_history WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM se_stock_counts WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM se_periods WHERE schema_id = $1 AND state = 'closed') AS "exists!""#,
        schema,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if exists {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-c0a15924c587",
        ));
    }
    Ok(())
}

async fn source_used(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record: Option<i64>,
) -> Result<bool, Status> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM single_entry_workflow_postings WHERE table_id = $1 AND ($2::BIGINT IS NULL OR record_id = $2))
             OR EXISTS (SELECT 1 FROM se_postings WHERE source_table_id = $1 AND ($2::BIGINT IS NULL OR source_record_id = $2))
             OR EXISTS (SELECT 1 FROM se_obligations WHERE source_table_id = $1 AND ($2::BIGINT IS NULL OR source_record_id = $2)) AS "exists!""#,
        table, record,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)
}

impl Capability for SingleEntryAccountingCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = super::blueprint::SingleEntryBlueprint;

    fn id(&self) -> &'static str {
        super::ID
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Single-entry accounting",
            &[("sk", "Jednoduché účtovníctvo"), ("cs", "Jednoduché účetnictví"), ("hu", "Egyszeres könyvvitel")],
        )
    }

    fn exclusive_roles(&self) -> &'static [common::proto::kompress::table_definition::ModuleRole] {
        &[common::proto::kompress::table_definition::ModuleRole::AccountingEngine]
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!(
            "./migrations/modules/single_entry_accounting"
        ))
    }

    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared("se_periods")
                .columns(["starts_on", "ends_on", "state", "closed_at"])
                .display_by("starts_on"),
            ExposedTable::shared("se_cash_accounts")
                .columns([
                    "name",
                    "kind",
                    "currency",
                    "iban",
                    "line_id",
                    "overdraft_line_id",
                ])
                .display_by("name"),
            ExposedTable::shared("se_categories")
                .columns(["name", "kind", "line_id", "archived"])
                .display_by("name"),
            ExposedTable::shared("se_postings")
                .columns([
                    "period_id",
                    "booked_on",
                    "document_number",
                    "description",
                    "kind",
                    "exchange_rate",
                    "exchange_rate_evidence",
                    "conversion_evidence_id",
                    "conversion_table_definition_id",
                    "reverses_posting_id",
                    "closes_posting_id",
                    "source_table_id",
                    "source_record_id",
                    "source_revision",
                    "created_by",
                ])
                .display_by("document_number"),
            ExposedTable::shared("se_posting_lines")
                .columns([
                    "posting_id",
                    "cash_account_id",
                    "transfer_reference",
                    "obligation_id",
                    "register_item_id",
                    "category_id",
                    "amount",
                    "amount_accounting",
                    "quantity",
                ])
                .display_by("posting_id"),
            ExposedTable::shared("se_cash_history")
                .columns(["cash_account_id", "snapshot", "changed_by", "changed_at"])
                .display_by("cash_account_id"),
            ExposedTable::shared("se_category_history")
                .columns(["category_id", "snapshot", "changed_by", "changed_at"])
                .display_by("category_id"),
            ExposedTable::shared("se_book_classes")
                .columns(["name", "book", "line_id", "archived"])
                .display_by("name"),
            ExposedTable::shared("se_class_history")
                .columns(["class_id", "snapshot", "changed_by", "changed_at"])
                .display_by("class_id"),
            ExposedTable::shared("se_form_lines")
                .columns(["statement", "form_row", "label", "section", "archived"])
                .display_by("label"),
            ExposedTable::shared("se_form_parts")
                .columns(["line_id", "part_id", "subtract"])
                .display_by("line_id"),
            ExposedTable::shared("se_form_history")
                .columns(["line_id", "snapshot", "changed_by", "changed_at"])
                .display_by("line_id"),
            ExposedTable::shared("se_fx_rules")
                .columns([
                    "cash_account_id",
                    "class_id",
                    "mode",
                    "reason",
                    "rate_policy",
                    "rate_source",
                    "gain_category_id",
                    "loss_category_id",
                ])
                .display_by("mode"),
            ExposedTable::shared("se_fx_history")
                .columns(["rule_id", "snapshot", "changed_by", "changed_at"])
                .display_by("rule_id"),
            ExposedTable::shared("se_obligations")
                .columns([
                    "kind",
                    "class_id",
                    "document_number",
                    "counterparty",
                    "issued_on",
                    "due_on",
                    "description",
                    "currency",
                    "revision",
                    "line_id",
                ])
                .display_by("document_number"),
            ExposedTable::shared("se_stock")
                .columns([
                    "class_id",
                    "name",
                    "reference",
                    "description",
                    "quantity_unit",
                ])
                .display_by("name"),
            ExposedTable::shared("se_stock_counts")
                .columns([
                    "period_id",
                    "counted_on",
                    "document_number",
                    "responsible",
                    "note",
                    "created_by",
                ])
                .display_by("document_number"),
            ExposedTable::shared("se_count_lines")
                .columns([
                    "count_id",
                    "item_id",
                    "book_quantity",
                    "book_value_accounting",
                    "counted_quantity",
                    "counted_value_accounting",
                ])
                .display_by("item_id"),
        ]
    }

    fn system_tables(&self) -> &'static [SystemTablePolicy] {
        POLICIES
    }

    async fn activate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-83a8a233c7fa",
            ));
        }
        let currency: Option<String> =
            crate::catalog::repo::profiles::accounting_currency_by_id(&mut **tx, context.schema_id)
                .await
                .and_then(crate::catalog::repo::required)
                .map_err(crate::error::internal)?;
        // Books are kept in the profile accounting currency, as in double-entry;
        // the profile cannot change it once set.
        if currency.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-1ebd62d27d26",
            ));
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        guard_history(tx, context.schema_id).await
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(super::blueprint::SingleEntryBlueprint)
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
    ) -> Result<(), Status> {
        guard_history(tx, schema).await?;
        for query in [
            "DELETE FROM single_entry_settings_history WHERE schema_id = $1",
            "DELETE FROM se_fx_history WHERE schema_id = $1",
            "DELETE FROM se_fx_rules WHERE schema_id = $1",
            "DELETE FROM se_cash_history WHERE schema_id = $1",
            "DELETE FROM se_cash_accounts WHERE schema_id = $1",
            "DELETE FROM se_category_history WHERE schema_id = $1",
            "DELETE FROM se_categories WHERE schema_id = $1",
            "DELETE FROM se_stock WHERE schema_id = $1",
            "DELETE FROM se_class_history WHERE schema_id = $1",
            "DELETE FROM se_book_classes WHERE schema_id = $1",
            "DELETE FROM se_periods WHERE schema_id = $1",
            "DELETE FROM se_form_history WHERE schema_id = $1",
            "DELETE FROM se_form_parts WHERE schema_id = $1",
            "DELETE FROM se_form_lines WHERE schema_id = $1",
        ] {
            sqlx::query(query)
                .bind(schema)
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        }
        Ok(())
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        context: DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        if phase == DefinitionPhase::BeforeDelete
            && let Some(table) = context.table_definition_id
        {
            if source_used(tx, table, None).await?
                || (context.preview_template_removal.is_some() && sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM single_entry_workflow_history WHERE table_id = $1)
                         OR EXISTS (SELECT 1 FROM single_entry_table_workflows WHERE table_id = $1)",
                ).bind(table).fetch_one(&mut **tx).await.map_err(crate::error::database)?)
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-da8060bd3f8d",
                ));
            }
        }
        if phase == DefinitionPhase::BeforeDelete
            && context.preview_template_removal.is_none()
            && let Some(table) = context.table_definition_id
        {
            sqlx::query!("DELETE FROM single_entry_workflow_history WHERE table_id = $1", table)
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
            sqlx::query!("DELETE FROM single_entry_table_workflows WHERE table_id = $1", table)
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        }
        Ok(())
    }

    async fn remove_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
        physicals: &[&str],
    ) -> Result<(), Status> {
        let workflow: Option<serde_json::Value> = sqlx::query_scalar!(
            "SELECT definition FROM single_entry_table_workflows WHERE table_id = $1",
            table,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if let Some(workflow) = workflow {
            let workflow: common::proto::kompress::single_entry_accounting::TableWorkflow =
                serde_json::from_value(workflow).map_err(crate::error::internal)?;
            let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
                &mut **tx,
                table,
                &[],
            )
            .await
            .map_err(crate::error::internal)?;
            let ids: Vec<String> = columns
                .iter()
                .filter(|column| physicals.contains(&column.physical_name.as_str()))
                .map(|column| column.id.to_string())
                .collect();
            if ids.contains(&workflow.posting_column_id)
                || workflow
                    .fields
                    .iter()
                    .filter_map(|mapping| mapping.value.as_ref())
                    .chain(workflow.lines.iter().flat_map(|line| {
                        [
                            &line.item,
                            &line.amount_accounting,
                            &line.amount,
                            &line.quantity,
                        ]
                        .into_iter()
                        .flatten()
                    }))
                    .any(|value| ids.contains(&value.column_id))
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-59c303d92aab",
                ));
            }
        }
        Ok(())
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase == RowPhase::BeforeWrite && context.mutation == RowMutation::Delete {
            if source_used(tx, context.table.table_definition_id, context.record_id).await? {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-90c95e85abec",
                ));
            }
        }
        super::workflows::row(tx, phase, context).await?;
        Ok(None)
    }
}
