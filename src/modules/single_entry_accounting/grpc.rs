use common::proto::komp_ac::single_entry_accounting::{
    self as api, single_entry_accounting_server::SingleEntryAccounting,
};
use sqlx::{PgPool, Postgres, Transaction};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{books, closing, inventory, journal, model, obligations, statements, storage, summary};
use crate::auth::rbac::{self, action};

#[derive(Clone)]
pub struct SingleEntryAccountingService {
    pub db_pool: PgPool,
}

impl SingleEntryAccountingService {
    async fn authorize<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        permissions: &[(&str, &str)],
    ) -> Result<(String, Uuid), Status> {
        let role = rbac::role_of(&self.db_pool, request).await?;
        for (table, operation) in permissions {
            rbac::authorize_table_for_role(&self.db_pool, &role, profile, table, operation).await?;
        }
        Ok((role, rbac::claims(request)?.sub))
    }

    async fn read_books(&self, role: &str, profile: &str) -> Result<(), Status> {
        for table in super::capability::BOOKS {
            rbac::authorize_table_for_role(&self.db_pool, role, profile, table, action::READ)
                .await?;
        }
        Ok(())
    }

    async fn begin(&self, profile: &str) -> Result<(Transaction<'_, Postgres>, i64), Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::profile(&mut tx, profile).await?;
        Ok((tx, schema))
    }
}

async fn finish(
    mut tx: Transaction<'_, Postgres>,
    profile: &str,
    changes: &[(&str, &str)],
) -> Result<(), Status> {
    for (table, id) in changes {
        crate::search::enqueue_search_index_job(
            &mut tx,
            profile,
            table,
            model::id(id, "changed record")?,
            crate::search::SearchIndexOperation::Upsert,
        )
        .await
        .map_err(crate::error::internal)?;
    }
    tx.commit().await.map_err(crate::error::internal)
}

fn save_action(id: Option<&str>) -> &'static str {
    if id.is_some_and(|id| !id.is_empty()) {
        action::UPDATE
    } else {
        action::INSERT
    }
}

#[tonic::async_trait]
impl SingleEntryAccounting for SingleEntryAccountingService {
    async fn save_comparatives(&self, request: Request<api::SaveComparativesRequest>) -> Result<Response<api::Comparatives>, Status> {
        let (_, actor) = self.authorize(&request, &request.get_ref().profile_name, &[("single_entry_periods", action::READ), ("single_entry_periods", action::UPDATE)]).await?;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = statements::save_comparatives(&mut tx, schema, actor, input.comparatives.ok_or_else(|| Status::invalid_argument("Comparative balances are required"))?).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn save_settings(&self, request: Request<api::SaveSettingsRequest>) -> Result<Response<api::Settings>, Status> {
        let (_, actor) = self.authorize(&request, &request.get_ref().profile_name, &[("single_entry_periods", action::READ), ("single_entry_periods", action::UPDATE)]).await?;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = books::save_settings(&mut tx, schema, actor, input.settings.ok_or_else(|| Status::invalid_argument("Accounting settings are required"))?).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn reopen_period(&self, request: Request<api::ReopenPeriodRequest>) -> Result<Response<api::Period>, Status> {
        let (_, actor) = self.authorize(&request, &request.get_ref().profile_name, &[("single_entry_periods", action::READ), ("single_entry_periods", action::UPDATE)]).await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = closing::reopen(&mut tx, schema, actor, input).await?;
        finish(tx, &profile, &[("single_entry_periods", &result.id)]).await?;
        Ok(Response::new(result))
    }

    async fn get_table_workflow(&self, request: Request<api::TableWorkflowRequest>) -> Result<Response<api::TableWorkflow>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let table = model::id(&input.table_id, "table")?;
        rbac::authorize_catalogue_read_on(&mut tx, &role, table).await?;
        let result = super::workflows::get(&mut tx, schema, table).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn save_table_workflow(&self, request: Request<api::SaveTableWorkflowRequest>) -> Result<Response<api::TableWorkflow>, Status> {
        rbac::authorize(&self.db_pool, &request, rbac::area::TABLE, rbac::MANAGE).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = super::workflows::save(&mut tx, schema, actor, input.workflow.ok_or_else(|| Status::invalid_argument("A table workflow is required"))?).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn execute_batch(&self, request: Request<api::ExecuteBatchRequest>) -> Result<Response<api::ExecuteBatchResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = super::workflows::batch(&mut tx, schema, &role, actor, input).await?;
        for value in &result.results { super::workflows::enqueue(&mut tx, &profile, value).await?; }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn get_workspace(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        let input = request.get_ref();
        let (role, _) = self.authorize(&request, &input.profile_name, &[]).await?;
        self.read_books(&role, &input.profile_name).await?;
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = books::workspace(&mut tx, schema, &input.period_id).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn open_period(
        &self,
        request: Request<api::OpenPeriodRequest>,
    ) -> Result<Response<api::Period>, Status> {
        self.authorize(
            &request,
            &request.get_ref().profile_name,
            &[
                ("single_entry_periods", action::READ),
                ("single_entry_periods", action::INSERT),
            ],
        )
        .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = books::open_period(&mut tx, schema, input).await?;
        finish(tx, &profile, &[("single_entry_periods", &result.id)]).await?;
        Ok(Response::new(result))
    }

    async fn save_cash_account(
        &self,
        request: Request<api::SaveCashAccountRequest>,
    ) -> Result<Response<api::CashAccount>, Status> {
        let operation = save_action(
            request
                .get_ref()
                .account
                .as_ref()
                .map(|value| value.id.as_str()),
        );
        let (_, actor) = self.authorize(
            &request,
            &request.get_ref().profile_name,
            &[
                ("single_entry_cash_accounts", action::READ),
                ("single_entry_cash_accounts", operation),
            ],
        )
        .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = books::save_cash_account(&mut tx, schema, actor, input).await?;
        finish(tx, &profile, &[("single_entry_cash_accounts", &result.id)]).await?;
        Ok(Response::new(result))
    }

    async fn post_entry(
        &self,
        request: Request<api::PostEntryRequest>,
    ) -> Result<Response<api::JournalEntry>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("single_entry_journal", action::READ),
                    ("single_entry_journal", action::INSERT),
                    ("single_entry_cash_accounts", action::READ),
                    ("single_entry_periods", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = journal::post(&mut tx, schema, &role, actor, input).await?;
        finish(tx, &profile, &[("single_entry_journal", &result.id)]).await?;
        Ok(Response::new(result))
    }

    async fn reverse_entry(
        &self,
        request: Request<api::ReverseEntryRequest>,
    ) -> Result<Response<api::JournalEntry>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("single_entry_journal", action::READ),
                    ("single_entry_journal", action::INSERT),
                    ("single_entry_cash_accounts", action::READ),
                    ("single_entry_periods", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let original =
            storage::entry(&mut tx, schema, model::id(&input.entry_id, "entry")?).await?;
        if !original.obligation_id.is_empty() {
            for operation in [action::READ, action::UPDATE] {
                rbac::authorize_table_for_role(
                    &self.db_pool,
                    &role,
                    &profile,
                    "single_entry_obligations",
                    operation,
                )
                .await?;
            }
        }
        let result = journal::reverse(&mut tx, schema, actor, input).await?;
        let linked = storage::linked_closing(&mut tx, schema, &result.id).await?;
        let mut changes = vec![("single_entry_journal", result.id.as_str())];
        if !result.obligation_id.is_empty() {
            changes.push(("single_entry_obligations", &result.obligation_id));
        }
        if let Some(linked) = &linked {
            changes.push(("single_entry_journal", linked));
        }
        finish(tx, &profile, &changes).await?;
        Ok(Response::new(result))
    }

    async fn save_obligation(
        &self,
        request: Request<api::SaveObligationRequest>,
    ) -> Result<Response<api::Obligation>, Status> {
        let operation = save_action(
            request
                .get_ref()
                .obligation
                .as_ref()
                .map(|value| value.id.as_str()),
        );
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("single_entry_obligations", action::READ),
                    ("single_entry_obligations", operation),
                    ("single_entry_periods", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = obligations::save(&mut tx, schema, &role, actor, input).await?;
        finish(tx, &profile, &[("single_entry_obligations", &result.id)]).await?;
        Ok(Response::new(result))
    }

    async fn settle_obligation(
        &self,
        request: Request<api::SettleObligationRequest>,
    ) -> Result<Response<api::JournalEntry>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("single_entry_obligations", action::READ),
                    ("single_entry_obligations", action::UPDATE),
                    ("single_entry_journal", action::INSERT),
                    ("single_entry_journal", action::READ),
                    ("single_entry_cash_accounts", action::READ),
                    ("single_entry_periods", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = obligations::settle(&mut tx, schema, &role, actor, input).await?;
        let linked = storage::linked_closing(&mut tx, schema, &result.id).await?;
        let mut changes = vec![
            ("single_entry_obligations", result.obligation_id.as_str()),
            ("single_entry_journal", &result.id),
        ];
        if let Some(linked) = &linked {
            changes.push(("single_entry_journal", linked));
        }
        finish(tx, &profile, &changes).await?;
        Ok(Response::new(result))
    }

    async fn revalue_obligation(
        &self,
        request: Request<api::RevalueObligationRequest>,
    ) -> Result<Response<api::Obligation>, Status> {
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("single_entry_obligations", action::READ),
                    ("single_entry_obligations", action::UPDATE),
                    ("single_entry_obligation_valuations", action::INSERT),
                    ("single_entry_periods", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = closing::revalue_obligation(&mut tx, schema, actor, input).await?;
        crate::search::enqueue_table_search_reindex(
            &mut tx,
            &profile,
            "single_entry_obligation_valuations",
        )
        .await
        .map_err(crate::error::internal)?;
        finish(tx, &profile, &[("single_entry_obligations", &result.id)]).await?;
        Ok(Response::new(result))
    }

    async fn save_register_item(
        &self,
        request: Request<api::SaveRegisterItemRequest>,
    ) -> Result<Response<api::RegisterItem>, Status> {
        let operation = save_action(
            request
                .get_ref()
                .item
                .as_ref()
                .map(|value| value.id.as_str()),
        );
        self.authorize(
            &request,
            &request.get_ref().profile_name,
            &[
                ("single_entry_register_items", action::READ),
                ("single_entry_register_items", operation),
            ],
        )
        .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = books::save_register_item(&mut tx, schema, input).await?;
        finish(tx, &profile, &[("single_entry_register_items", &result.id)]).await?;
        Ok(Response::new(result))
    }

    async fn post_register_movement(
        &self,
        request: Request<api::PostRegisterMovementRequest>,
    ) -> Result<Response<api::RegisterMovement>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("single_entry_register_items", action::READ),
                    ("single_entry_register_movements", action::READ),
                    ("single_entry_register_movements", action::INSERT),
                    ("single_entry_periods", action::READ),
                ],
            )
            .await?;
        if !request.get_ref().closing_allocations.is_empty() {
            for operation in [action::READ, action::INSERT] {
                rbac::authorize_table_for_role(
                    &self.db_pool,
                    &role,
                    &request.get_ref().profile_name,
                    "single_entry_journal",
                    operation,
                )
                .await?;
            }
        }
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = books::post_register_movement(&mut tx, schema, &role, actor, input).await?;
        let mut changes = vec![("single_entry_register_movements", result.id.as_str())];
        if !result.journal_entry_id.is_empty() {
            changes.push(("single_entry_journal", &result.journal_entry_id));
        }
        finish(tx, &profile, &changes).await?;
        Ok(Response::new(result))
    }

    async fn get_statements(
        &self,
        request: Request<api::StatementsRequest>,
    ) -> Result<Response<api::Statements>, Status> {
        let input = request.get_ref();
        let (role, _) = self.authorize(&request, &input.profile_name, &[]).await?;
        self.read_books(&role, &input.profile_name).await?;
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result =
            statements::preview(&mut tx, schema, model::id(&input.period_id, "period")?).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn close_period(
        &self,
        request: Request<api::ClosePeriodRequest>,
    ) -> Result<Response<api::Statements>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[("single_entry_periods", action::UPDATE)],
            )
            .await?;
        self.read_books(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let period_id = input.period_id.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = closing::close(&mut tx, schema, actor, input).await?;
        finish(tx, &profile, &[("single_entry_periods", &period_id)]).await?;
        Ok(Response::new(result))
    }

    async fn get_book_summary(
        &self,
        request: Request<api::StatementsRequest>,
    ) -> Result<Response<api::BookSummary>, Status> {
        let input = request.get_ref();
        let (role, _) = self.authorize(&request, &input.profile_name, &[]).await?;
        self.read_books(&role, &input.profile_name).await?;
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = summary::summary(&mut tx, schema, model::id(&input.period_id, "period")?).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn get_closing_checklist(
        &self,
        request: Request<api::StatementsRequest>,
    ) -> Result<Response<api::ClosingChecklist>, Status> {
        let input = request.get_ref();
        let (role, _) = self.authorize(&request, &input.profile_name, &[]).await?;
        self.read_books(&role, &input.profile_name).await?;
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = closing::checklist(&mut tx, schema, model::id(&input.period_id, "period")?).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn save_inventory_count(
        &self,
        request: Request<api::SaveInventoryCountRequest>,
    ) -> Result<Response<api::InventoryCount>, Status> {
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("single_entry_inventory_counts", action::READ),
                    ("single_entry_inventory_counts", action::INSERT),
                    ("single_entry_register_items", action::READ),
                    ("single_entry_register_movements", action::READ),
                    ("single_entry_periods", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let profile = input.profile_name.clone();
        let (mut tx, schema) = self.begin(&profile).await?;
        let result = inventory::save(&mut tx, schema, actor, input).await?;
        finish(tx, &profile, &[("single_entry_inventory_counts", &result.id)]).await?;
        Ok(Response::new(result))
    }
}
