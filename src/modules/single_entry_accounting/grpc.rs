use common::proto::kompress::single_entry_accounting::{
    self as api, single_entry_accounting_server::SingleEntryAccounting,
};
use common::proto::kompress::tables_data::OwnerMovePreview;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{
    books, closing, form, inventory, journal, model, obligations, statements, storage, summary,
};
use crate::auth::rbac::{self, action};
use crate::tables_data::write_transaction;

#[derive(Clone)]
pub struct SingleEntryAccountingService {
    pub db_pool: PgPool,
}

impl SingleEntryAccountingService {
    async fn review_reopen_period(
        &self,
        request: Request<api::ReopenPeriodRequest>,
        apply: bool,
    ) -> Result<(api::Period, OwnerMovePreview), Status> {
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_periods", action::READ),
                    ("se_periods", action::UPDATE),
                ],
            )
            .await?;
        let input = request.into_inner();
        write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let (result, released) = closing::reopen(&mut tx, schema, actor, &input).await?;
            let preview = crate::tables_data::operations::owner_move::review_unlock(
                &mut tx, released, Some(actor), (super::ID, schema, (&input.period_id, &input.expected_fingerprint), &input.reason),
                apply, &input.preview_token,
            ).await?;
            if apply {
                finish(tx, &input.profile_name, actor, &[("se_periods", &result.id)]).await?;
            } else {
                tx.rollback().await.map_err(crate::error::internal)?;
            }
            Ok((result, preview))
        }).await
    }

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

    async fn begin_write(
        &self,
        profile: &str,
    ) -> Result<(Transaction<'static, Postgres>, i64), Status> {
        let mut tx = write_transaction::begin(&self.db_pool).await?;
        let schema = storage::profile(&mut tx, profile).await?;
        Ok((tx, schema))
    }
}

async fn finish(
    mut tx: Transaction<'_, Postgres>,
    profile: &str,
    actor: Uuid,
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
    write_transaction::commit(tx, Some(actor)).await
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
    async fn save_comparatives(
        &self,
        request: Request<api::SaveComparativesRequest>,
    ) -> Result<Response<api::Comparatives>, Status> {
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_periods", action::READ),
                    ("se_periods", action::UPDATE),
                    ("se_form_lines", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = statements::save_comparatives(
            &mut tx,
            schema,
            actor,
            input
                .comparatives
                .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-e859f9c97f3c"))?,
        )
        .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn save_settings(
        &self,
        request: Request<api::SaveSettingsRequest>,
    ) -> Result<Response<api::Settings>, Status> {
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_periods", action::READ),
                    ("se_periods", action::UPDATE),
                    ("se_form_lines", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = books::save_settings(
            &mut tx,
            schema,
            actor,
            input
                .settings
                .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-afadf6d17d60"))?,
        )
        .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn preview_reopen_period(
        &self,
        request: Request<api::ReopenPeriodRequest>,
    ) -> Result<Response<OwnerMovePreview>, Status> {
        let (_, preview) = self.review_reopen_period(request, false).await?;
        Ok(Response::new(preview))
    }

    async fn reopen_period(
        &self,
        request: Request<api::ReopenPeriodRequest>,
    ) -> Result<Response<api::Period>, Status> {
        let (result, _) = self.review_reopen_period(request, true).await?;
        Ok(Response::new(result))
    }

    async fn get_table_workflow(
        &self,
        request: Request<api::TableWorkflowRequest>,
    ) -> Result<Response<api::TableWorkflow>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let table = model::id(&input.table_id, "table")?;
        rbac::authorize_catalogue_read_on(&mut tx, &role, table).await?;
        let result = super::workflows::get(&mut tx, schema, table).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn save_table_workflow(
        &self,
        request: Request<api::SaveTableWorkflowRequest>,
    ) -> Result<Response<api::TableWorkflow>, Status> {
        rbac::authorize(&self.db_pool, &request, rbac::area::TABLE, rbac::MANAGE).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let (mut tx, schema) = self.begin(&input.profile_name).await?;
        let result = super::workflows::save(
            &mut tx,
            schema,
            actor,
            input
                .workflow
                .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-10c62ceb4b6b"))?,
        )
        .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }

    async fn execute_batch(
        &self,
        request: Request<api::ExecuteBatchRequest>,
    ) -> Result<Response<api::ExecuteBatchResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = super::workflows::batch(&mut tx, schema, &role, actor, input.clone()).await?;
            for value in &result.results {
                super::workflows::enqueue(&mut tx, &input.profile_name, value).await?;
            }
            write_transaction::commit(tx, Some(actor)).await?;
            Ok(result)
        })
        .await?;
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
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_periods", action::READ),
                    ("se_periods", action::INSERT),
                ],
            )
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = books::open_period(&mut tx, schema, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_periods", &result.id)]).await?;
            Ok(result)
        })
        .await?;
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
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_cash_accounts", action::READ),
                    ("se_cash_accounts", operation),
                    ("se_form_lines", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = books::save_cash_account(&mut tx, schema, actor, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_cash_accounts", &result.id)]).await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }

    async fn save_category(
        &self,
        request: Request<api::SaveCategoryRequest>,
    ) -> Result<Response<api::Category>, Status> {
        let operation = save_action(
            request
                .get_ref()
                .category
                .as_ref()
                .map(|value| value.id.as_str()),
        );
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_categories", action::READ),
                    ("se_categories", operation),
                    ("se_form_lines", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = books::save_category(&mut tx, schema, actor, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_categories", &result.id)]).await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }

    async fn save_book_class(
        &self,
        request: Request<api::SaveBookClassRequest>,
    ) -> Result<Response<api::BookClass>, Status> {
        let operation = save_action(
            request
                .get_ref()
                .book_class
                .as_ref()
                .map(|value| value.id.as_str()),
        );
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_book_classes", action::READ),
                    ("se_book_classes", operation),
                    ("se_form_lines", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = books::save_book_class(&mut tx, schema, actor, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_book_classes", &result.id)]).await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }

    async fn save_form_line(
        &self,
        request: Request<api::SaveFormLineRequest>,
    ) -> Result<Response<api::FormLine>, Status> {
        let operation = save_action(
            request
                .get_ref()
                .line
                .as_ref()
                .map(|value| value.id.as_str()),
        );
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_form_lines", action::READ),
                    ("se_form_lines", operation),
                ],
            )
            .await?;
        // Archiving or reshaping a line checks the items that refer to it.
        self.read_books(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = form::save_form_line(&mut tx, schema, actor, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_form_lines", &result.id)]).await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }

    async fn save_revaluation_rule(
        &self,
        request: Request<api::SaveRevaluationRuleRequest>,
    ) -> Result<Response<api::RevaluationRule>, Status> {
        let operation = save_action(
            request
                .get_ref()
                .rule
                .as_ref()
                .map(|value| value.id.as_str()),
        );
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_fx_rules", action::READ),
                    ("se_fx_rules", operation),
                    ("se_cash_accounts", action::READ),
                    ("se_book_classes", action::READ),
                    ("se_categories", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = books::save_revaluation_rule(&mut tx, schema, &input.profile_name, actor, input.clone()).await?;
            finish(
                tx,
                &input.profile_name,
                actor,
                &[("se_fx_rules", &result.id)],
            )
            .await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }

    async fn post(
        &self,
        request: Request<api::PostRequest>,
    ) -> Result<Response<api::Posting>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_postings", action::READ),
                    ("se_postings", action::INSERT),
                ],
            )
            .await?;
        self.read_books(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = journal::post(&mut tx, schema, &role, actor, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_postings", &result.id)]).await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }

    async fn reverse(
        &self,
        request: Request<api::ReverseRequest>,
    ) -> Result<Response<api::Posting>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_postings", action::READ),
                    ("se_postings", action::INSERT),
                ],
            )
            .await?;
        self.read_books(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = journal::reverse(&mut tx, schema, actor, input.clone()).await?;
            let linked = storage::linked_closing(&mut tx, schema, &result.id).await?;
            let mut changes = vec![("se_postings", result.id.as_str())];
            if let Some(linked) = &linked {
                changes.push(("se_postings", linked));
            }
            finish(tx, &input.profile_name, actor, &changes).await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }

    async fn revalue(
        &self,
        request: Request<api::RevalueRequest>,
    ) -> Result<Response<api::Posting>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_postings", action::READ),
                    ("se_postings", action::INSERT),
                ],
            )
            .await?;
        self.read_books(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = closing::revalue(&mut tx, schema, actor, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_postings", &result.id)]).await?;
            Ok(result)
        })
        .await?;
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
                    ("se_obligations", action::READ),
                    ("se_obligations", operation),
                    ("se_periods", action::READ),
                    ("se_book_classes", action::READ),
                    ("se_form_lines", action::READ),
                ],
            )
            .await?;
        if request.get_ref().posting.is_some() {
            self.read_books(&role, &request.get_ref().profile_name)
                .await?;
            rbac::authorize_table_for_role(
                &self.db_pool,
                &role,
                &request.get_ref().profile_name,
                "se_postings",
                action::INSERT,
            )
            .await?;
        }
        let input = request.into_inner();
        let posted = input.posting.is_some();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = obligations::save(&mut tx, schema, &role, actor, input.clone()).await?;
            if posted {
                // The posting recorded with a new obligation is reindexed with its table.
                crate::search::enqueue_table_search_reindex(&mut tx, &input.profile_name, "se_postings")
                    .await
                    .map_err(crate::error::internal)?;
            }
            finish(tx, &input.profile_name, actor, &[("se_obligations", &result.id)]).await?;
            Ok(result)
        })
        .await?;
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
        let (_, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                &[
                    ("se_stock", action::READ),
                    ("se_stock", operation),
                    ("se_book_classes", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = books::save_register_item(&mut tx, schema, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_stock", &result.id)]).await?;
            Ok(result)
        })
        .await?;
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
                &[("se_periods", action::UPDATE)],
            )
            .await?;
        self.read_books(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = closing::close(&mut tx, schema, actor, input.clone()).await?;
            finish(tx, &input.profile_name, actor, &[("se_periods", &input.period_id)]).await?;
            Ok(result)
        })
        .await?;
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
        let result =
            summary::summary(&mut tx, schema, model::id(&input.period_id, "period")?).await?;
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
        let result =
            closing::checklist(&mut tx, schema, model::id(&input.period_id, "period")?).await?;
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
                    ("se_stock_counts", action::READ),
                    ("se_stock_counts", action::INSERT),
                    ("se_stock", action::READ),
                    ("se_postings", action::READ),
                    ("se_periods", action::READ),
                ],
            )
            .await?;
        let input = request.into_inner();
        let result = write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin_write(&input.profile_name).await?;
            let result = inventory::save(&mut tx, schema, actor, input.clone()).await?;
            finish(
                tx,
                &input.profile_name,
                actor,
                &[("se_stock_counts", &result.id)],
            )
            .await?;
            Ok(result)
        })
        .await?;
        Ok(Response::new(result))
    }
}
