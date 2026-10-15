use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, DefinitionContext, DefinitionPhase, ModuleContext, RowContext, RowMutation,
    RowPhase, SystemTablePolicy,
};
use crate::catalog::module_tables::exposure::ExposedTable;

#[derive(Clone, Copy)]
pub(crate) struct SingleEntryAccountingCapability;

pub(super) const BOOKS: &[&str] = &[
    "single_entry_periods",
    "single_entry_cash_accounts",
    "single_entry_categories",
    "single_entry_book_classes",
    "single_entry_form_lines",
    "single_entry_revaluation_rules",
    "single_entry_postings",
    "single_entry_posting_lines",
    "single_entry_obligations",
    "single_entry_register_items",
    "single_entry_inventory_counts",
];

const fn policy(name: &'static str) -> SystemTablePolicy {
    SystemTablePolicy {
        name,
        blocks_deactivation: false,
        user_maintained: false,
        write_error: Some("Use the single-entry accounting operations to change this book"),
        delete_error: Some("Accounting evidence must be corrected through its module"),
    }
}

const POLICIES: &[SystemTablePolicy] = &[
    policy("single_entry_periods"),
    policy("single_entry_cash_accounts"),
    policy("single_entry_categories"),
    policy("single_entry_category_history"),
    policy("single_entry_book_classes"),
    policy("single_entry_book_class_history"),
    policy("single_entry_form_lines"),
    policy("single_entry_form_line_parts"),
    policy("single_entry_form_line_history"),
    policy("single_entry_revaluation_rules"),
    policy("single_entry_revaluation_rule_history"),
    policy("single_entry_postings"),
    policy("single_entry_posting_lines"),
    policy("single_entry_obligations"),
    policy("single_entry_register_items"),
    policy("single_entry_cash_account_history"),
    policy("single_entry_inventory_counts"),
    policy("single_entry_inventory_count_lines"),
];

async fn guard_history(tx: &mut Transaction<'_, Postgres>, schema: i64) -> Result<(), Status> {
    super::storage::lock(&mut **tx, schema).await?;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM single_entry_postings WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_obligations WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_comparatives_history WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_inventory_counts WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_periods WHERE schema_id = $1 AND state = 'closed')",
    ).bind(schema).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if exists {
        return Err(Status::failed_precondition(
            "This profile has single-entry accounting history; changing its accounting engine requires an explicit data transition",
        ));
    }
    Ok(())
}

async fn source_used(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record: Option<i64>,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM single_entry_workflow_postings WHERE table_id = $1 AND ($2::BIGINT IS NULL OR record_id = $2))
             OR EXISTS (SELECT 1 FROM single_entry_postings WHERE source_table_id = $1 AND ($2::BIGINT IS NULL OR source_record_id = $2))
             OR EXISTS (SELECT 1 FROM single_entry_obligations WHERE source_table_id = $1 AND ($2::BIGINT IS NULL OR source_record_id = $2))",
    ).bind(table).bind(record).fetch_one(&mut **tx).await.map_err(crate::error::internal)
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

    fn exclusive_roles(&self) -> &'static [common::proto::komp_ac::table_definition::ModuleRole] {
        &[common::proto::komp_ac::table_definition::ModuleRole::AccountingEngine]
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!(
            "./migrations/modules/single_entry_accounting"
        ))
    }

    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared("single_entry_periods")
                .columns(["starts_on", "ends_on", "state", "closed_at"])
                .display_by("starts_on"),
            ExposedTable::shared("single_entry_cash_accounts")
                .columns([
                    "name",
                    "kind",
                    "currency",
                    "iban",
                    "line_id",
                    "overdraft_line_id",
                ])
                .display_by("name"),
            ExposedTable::shared("single_entry_categories")
                .columns(["name", "kind", "line_id", "archived"])
                .display_by("name"),
            ExposedTable::shared("single_entry_postings")
                .columns([
                    "period_id",
                    "booked_on",
                    "document_number",
                    "description",
                    "kind",
                    "exchange_rate",
                    "exchange_rate_evidence",
                    "reverses_posting_id",
                    "closes_posting_id",
                    "source_table_id",
                    "source_record_id",
                    "source_revision",
                    "created_by",
                ])
                .display_by("document_number"),
            ExposedTable::shared("single_entry_posting_lines")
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
            ExposedTable::shared("single_entry_cash_account_history")
                .columns(["account_id", "snapshot", "changed_by", "changed_at"])
                .display_by("account_id"),
            ExposedTable::shared("single_entry_category_history")
                .columns(["category_id", "snapshot", "changed_by", "changed_at"])
                .display_by("category_id"),
            ExposedTable::shared("single_entry_book_classes")
                .columns(["name", "book", "line_id", "archived"])
                .display_by("name"),
            ExposedTable::shared("single_entry_book_class_history")
                .columns(["class_id", "snapshot", "changed_by", "changed_at"])
                .display_by("class_id"),
            ExposedTable::shared("single_entry_form_lines")
                .columns(["statement", "form_row", "label", "section", "archived"])
                .display_by("label"),
            ExposedTable::shared("single_entry_form_line_parts")
                .columns(["line_id", "part_id", "subtract"])
                .display_by("line_id"),
            ExposedTable::shared("single_entry_form_line_history")
                .columns(["line_id", "snapshot", "changed_by", "changed_at"])
                .display_by("line_id"),
            ExposedTable::shared("single_entry_revaluation_rules")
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
            ExposedTable::shared("single_entry_revaluation_rule_history")
                .columns(["rule_id", "snapshot", "changed_by", "changed_at"])
                .display_by("rule_id"),
            ExposedTable::shared("single_entry_obligations")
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
            ExposedTable::shared("single_entry_register_items")
                .columns([
                    "class_id",
                    "name",
                    "reference",
                    "description",
                    "quantity_unit",
                ])
                .display_by("name"),
            ExposedTable::shared("single_entry_inventory_counts")
                .columns([
                    "period_id",
                    "counted_on",
                    "document_number",
                    "responsible",
                    "note",
                    "created_by",
                    "created_at",
                ])
                .display_by("document_number"),
            ExposedTable::shared("single_entry_inventory_count_lines")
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
            return Err(Status::invalid_argument(
                "Single-entry accounting belongs to a business profile",
            ));
        }
        let currency: Option<String> =
            sqlx::query_scalar("SELECT accounting_currency FROM schemas WHERE id = $1")
                .bind(context.schema_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        // Books are kept in the profile accounting currency, as in double-entry;
        // the profile cannot change it once set.
        if currency.is_none() {
            return Err(Status::failed_precondition(
                "Set the profile accounting currency before enabling single-entry accounting",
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
            "DELETE FROM single_entry_revaluation_rule_history WHERE schema_id = $1",
            "DELETE FROM single_entry_revaluation_rules WHERE schema_id = $1",
            "DELETE FROM single_entry_cash_account_history WHERE schema_id = $1",
            "DELETE FROM single_entry_cash_accounts WHERE schema_id = $1",
            "DELETE FROM single_entry_category_history WHERE schema_id = $1",
            "DELETE FROM single_entry_categories WHERE schema_id = $1",
            "DELETE FROM single_entry_register_items WHERE schema_id = $1",
            "DELETE FROM single_entry_book_class_history WHERE schema_id = $1",
            "DELETE FROM single_entry_book_classes WHERE schema_id = $1",
            "DELETE FROM single_entry_periods WHERE schema_id = $1",
            "DELETE FROM single_entry_form_line_history WHERE schema_id = $1",
            "DELETE FROM single_entry_form_line_parts WHERE schema_id = $1",
            "DELETE FROM single_entry_form_lines WHERE schema_id = $1",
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
            if source_used(tx, table, None).await? {
                return Err(Status::failed_precondition(
                    "This table supplies retained single-entry accounting evidence",
                ));
            }
        }
        if phase == DefinitionPhase::BeforeDelete
            && let Some(table) = context.table_definition_id
        {
            sqlx::query("DELETE FROM single_entry_workflow_history WHERE table_id = $1")
                .bind(table)
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
            sqlx::query("DELETE FROM single_entry_table_workflows WHERE table_id = $1")
                .bind(table)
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
        let workflow: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT definition FROM single_entry_table_workflows WHERE table_id = $1",
        )
        .bind(table)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if let Some(workflow) = workflow {
            let workflow: common::proto::komp_ac::single_entry_accounting::TableWorkflow =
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
                return Err(Status::failed_precondition(
                    "Change the single-entry workflow before removing one of its columns",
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
                return Err(Status::failed_precondition(
                    "This record supplies retained single-entry accounting evidence",
                ));
            }
        }
        super::workflows::row(tx, phase, context).await?;
        Ok(None)
    }
}
