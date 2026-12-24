use common::proto::kompress::accounting::accounting_server::Accounting;
use common::proto::kompress::accounting::{
    AccountingPeriod, AccountingStatus, ApproveProfileRequest, ArchiveProfileApprovalRequest,
    ArchiveProfileApprovalResponse,
    CloseAccountingPeriodRequest, CloseJournalRequest, ConfigureAccountingPeriodRequest,
    ConfigureClosingPeriodRequest, CorrectJournalRequest,
    GetAccountingPeriodRequest, GetAccountingStatusRequest, GetJournalRequest,
    GetProfileApprovalRequest, GetTrialBalanceRequest, GetTrialBalanceResponse, Journal,
    ListAccountingPeriodsRequest, ListAccountingPeriodsResponse, ListCarryForwardRequest,
    ListCarryForwardResponse, ListPeriodBalancesRequest, ListPeriodBalancesResponse,
    ListUnbalancedJournalsRequest, ListUnbalancedJournalsResponse, PostJournalRequest,
    ProfileApproval, ReopenAccountingPeriodRequest, ReopenJournalRequest, SearchJournalsRequest,
    SearchJournalsResponse, SoftDeleteJournalLineRequest,
};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::auth::jwt::Claims;
use crate::auth::rbac;
use crate::modules::accounting::{
    approve_profile, archive_profile_approval, close_accounting_period,
    correct_journal, get_accounting_period, get_accounting_status,
    get_journal, get_profile_approval, list_accounting_periods, list_carry_forward,
    list_period_balances, list_unbalanced_journals, post_journal_for_actor,
    reopen_accounting_period, search_journals,
};
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use uuid::Uuid;

pub struct AccountingServiceImpl {
    pub db_pool: PgPool,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

/// Journal access for one profile. Journals live in their own object namespace
/// (`journal:<profile>`) rather than under the profile's tables, so granting a
/// role the run of a profile's data does not hand it the ledger as well.
async fn authorize_journal<T>(
    db_pool: &PgPool,
    request: &Request<T>,
    profile_name: &str,
    action: &str,
) -> Result<Uuid, Status> {
    rbac::authorize_journal(db_pool, request, profile_name, action).await?;
    crate::capabilities::runtime::selection::require_enabled(db_pool, profile_name, "accounting")
        .await?;
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-3cef941d4635",
        ))?;
    Ok(claims.sub)
}

/// Accounting configuration -- periods, approvals, opening-balance mappings --
/// is system design rather than bookkeeping, so it sits on the structural plane.
async fn authorize_accounting_setup<T>(
    db_pool: &PgPool,
    request: &Request<T>,
) -> Result<Uuid, Status> {
    rbac::authorize_area(db_pool, request, rbac::area::ACCOUNTING).await?;
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-3cef941d4635",
        ))?;
    Ok(claims.sub)
}

/// A period that genuinely is not there. A caller who lacks the journal grant
/// is refused explicitly instead, so the error names the missing permission.
fn unknown_period(period_id: i64) -> Status {
    crate::i18n::status_args(
        tonic::Code::NotFound,
        "server-template-2613955778be",
        &[("v0", format!("{}", period_id))],
    )
}

async fn authorize_reopen(db_pool: &PgPool, request: &Request<ReopenAccountingPeriodRequest>) -> Result<uuid::Uuid, Status> {
    let actor = authorize_accounting_setup(db_pool, request).await?;
    let profile_name = profile_of_period(db_pool, request.get_ref().period_id)
        .await?
        .ok_or_else(|| unknown_period(request.get_ref().period_id))?;
    crate::capabilities::runtime::selection::require_enabled(
        db_pool,
        &profile_name,
        "accounting",
    )
    .await?;
    Ok(actor)
}

/// The profile a period belongs to, so period-keyed calls can be authorized
/// against the same journal object as the rest of accounting. Returns `None`
/// when no such period exists.
async fn profile_of_period(db_pool: &PgPool, period_id: i64) -> Result<Option<String>, Status> {
    super::require_enabled_anywhere(db_pool).await?;
    sqlx::query_scalar!(
        r#"
        SELECT schema.name
        FROM periods period
        JOIN schemas schema ON schema.id = period.schema_id
        WHERE period.id = $1
        "#,
        period_id,
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting period lookup failed: {error}")))
}

/// Authorizes a period-keyed call against the journal of the profile the period
/// belongs to.
async fn authorize_period<T>(
    db_pool: &PgPool,
    request: &Request<T>,
    period_id: i64,
    action: &str,
) -> Result<String, Status> {
    let Some(profile_name) = profile_of_period(db_pool, period_id).await? else {
        return Err(unknown_period(period_id));
    };

    authorize_journal(db_pool, request, &profile_name, action).await?;
    Ok(profile_name)
}

fn notify_journal_indexer(indexer_tx: &mpsc::Sender<IndexCommand>, journal: &Journal) {
    notify_indexer(
        indexer_tx,
        IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: journal.profile_name.clone(),
            table_name: common::search::JOURNAL_TABLE_NAME.to_string(),
            row_id: journal.id,
        }),
    );
}

#[tonic::async_trait]
impl Accounting for AccountingServiceImpl {
    async fn post_journal(
        &self,
        request: Request<PostJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        let actor = authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::INSERT,
        )
        .await?;
        let journal = post_journal_for_actor(&self.db_pool, request.into_inner(), actor).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn close_journal(
        &self,
        request: Request<CloseJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let request = request.into_inner();
        let journal = super::operations::journal_lifecycle(
            &self.db_pool,
            &crate::capabilities::contracts::OperationContext {
                actor_id,
                role: &role,
                profile_name: &request.profile_name,
            },
            "close_journal",
            request.journal_id,
        )
        .await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn reopen_journal(
        &self,
        request: Request<ReopenJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor_id = rbac::claims(&request)?.sub;
        let request = request.into_inner();
        let journal = super::operations::journal_lifecycle(
            &self.db_pool,
            &crate::capabilities::contracts::OperationContext {
                actor_id,
                role: &role,
                profile_name: &request.profile_name,
            },
            "reopen_journal",
            request.journal_id,
        )
        .await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn get_journal(
        &self,
        request: Request<GetJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::READ,
        )
        .await?;
        let journal = get_journal(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(journal))
    }

    async fn get_accounting_status(
        &self,
        request: Request<GetAccountingStatusRequest>,
    ) -> Result<Response<AccountingStatus>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::READ,
        )
        .await?;
        let status = get_accounting_status(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(status))
    }

    async fn search_journals(
        &self,
        request: Request<SearchJournalsRequest>,
    ) -> Result<Response<SearchJournalsResponse>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::READ,
        )
        .await?;
        let response = search_journals(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_unbalanced_journals(
        &self,
        request: Request<ListUnbalancedJournalsRequest>,
    ) -> Result<Response<ListUnbalancedJournalsResponse>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::READ,
        )
        .await?;
        let response = list_unbalanced_journals(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn soft_delete_journal_line(
        &self,
        request: Request<SoftDeleteJournalLineRequest>,
    ) -> Result<Response<Journal>, Status> {
        let actor = authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::DELETE,
        )
        .await?;
        let journal = super::posting::soft_delete_journal_line_with_actor(
            &self.db_pool, request.into_inner(), Some(actor),
        ).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn correct_journal(
        &self,
        request: Request<CorrectJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        let actor = authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::UPDATE,
        )
        .await?;
        let journal = correct_journal(&self.db_pool, request.into_inner(), actor).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn configure_accounting_period(
        &self,
        request: Request<ConfigureAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        let actor = authorize_accounting_setup(&self.db_pool, &request).await?;
        crate::capabilities::runtime::selection::require_enabled(
            &self.db_pool,
            &request.get_ref().profile_name,
            "accounting",
        )
        .await?;
        let period = super::periods::lifecycle::configure_accounting_period_with_actor(
            &self.db_pool, request.into_inner(), Some(actor),
        ).await?;
        Ok(Response::new(period))
    }

    async fn configure_closing_period(
        &self,
        request: Request<ConfigureClosingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        let actor = authorize_accounting_setup(&self.db_pool, &request).await?;
        let id = request.get_ref().financial_year_id;
        let profile = profile_of_period(&self.db_pool, id)
            .await?
            .ok_or_else(|| unknown_period(id))?;
        crate::capabilities::runtime::selection::require_enabled(
            &self.db_pool,
            &profile,
            "accounting",
        )
        .await?;
        Ok(Response::new(
            super::periods::closing::configure_closing_period_with_actor(
                &self.db_pool, request.into_inner(), Some(actor),
            ).await?,
        ))
    }

    async fn list_closing_periods(
        &self,
        request: Request<GetAccountingPeriodRequest>,
    ) -> Result<Response<ListAccountingPeriodsResponse>, Status> {
        authorize_period(
            &self.db_pool,
            &request,
            request.get_ref().period_id,
            rbac::action::READ,
        )
        .await?;
        Ok(Response::new(
            super::periods::closing::list_closing_periods(
                &self.db_pool,
                request.into_inner().period_id,
            )
            .await?,
        ))
    }

    async fn close_accounting_period(
        &self,
        request: Request<CloseAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        let closed_by_user_id = authorize_accounting_setup(&self.db_pool, &request).await?;
        let profile_name = profile_of_period(&self.db_pool, request.get_ref().period_id)
            .await?
            .ok_or_else(|| unknown_period(request.get_ref().period_id))?;
        crate::capabilities::runtime::selection::require_enabled(
            &self.db_pool,
            &profile_name,
            "accounting",
        )
        .await?;
        let period =
            close_accounting_period(&self.db_pool, request.into_inner(), closed_by_user_id).await?;
        Ok(Response::new(period))
    }

    async fn preview_reopen_accounting_period(
        &self,
        request: Request<ReopenAccountingPeriodRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::OwnerMovePreview>, Status> {
        let actor = authorize_reopen(&self.db_pool, &request).await?;
        super::periods::lifecycle::preview_reopen_accounting_period(&self.db_pool, request.into_inner(), actor)
            .await.map(Response::new)
    }

    async fn reopen_accounting_period(
        &self,
        request: Request<ReopenAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        let actor = authorize_reopen(&self.db_pool, &request).await?;
        let period = reopen_accounting_period(&self.db_pool, request.into_inner(), actor).await?;
        Ok(Response::new(period))
    }

    async fn approve_profile(
        &self,
        request: Request<ApproveProfileRequest>,
    ) -> Result<Response<ProfileApproval>, Status> {
        let approved_by_user_id = authorize_accounting_setup(&self.db_pool, &request).await?;
        crate::capabilities::runtime::selection::require_enabled(
            &self.db_pool,
            &request.get_ref().profile_name,
            "accounting",
        )
        .await?;
        let approval =
            approve_profile(&self.db_pool, request.into_inner(), approved_by_user_id).await?;
        Ok(Response::new(approval))
    }

    async fn archive_profile_approval(
        &self,
        request: Request<ArchiveProfileApprovalRequest>,
    ) -> Result<Response<ArchiveProfileApprovalResponse>, Status> {
        let archived_by = authorize_accounting_setup(&self.db_pool, &request).await?;
        let profile_name = &request.get_ref().profile_name;
        crate::capabilities::runtime::selection::require_enabled(
            &self.db_pool,
            profile_name,
            "accounting",
        )
        .await?;
        rbac::authorize_table(
            &self.db_pool,
            &request,
            profile_name,
            crate::modules::legal_archive::TABLE,
            rbac::action::INSERT,
        )
        .await?;
        let (archive_id, already_archived) =
            archive_profile_approval(&self.db_pool, profile_name, archived_by).await?;
        Ok(Response::new(ArchiveProfileApprovalResponse {
            archive_id,
            already_archived,
        }))
    }

    async fn get_profile_approval(
        &self,
        request: Request<GetProfileApprovalRequest>,
    ) -> Result<Response<ProfileApproval>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::READ,
        )
        .await?;
        let approval = get_profile_approval(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(approval))
    }

    async fn get_accounting_period(
        &self,
        request: Request<GetAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        authorize_period(
            &self.db_pool,
            &request,
            request.get_ref().period_id,
            rbac::action::READ,
        )
        .await?;
        let period = get_accounting_period(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(period))
    }

    async fn list_accounting_periods(
        &self,
        request: Request<ListAccountingPeriodsRequest>,
    ) -> Result<Response<ListAccountingPeriodsResponse>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::READ,
        )
        .await?;
        let response = list_accounting_periods(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_period_balances(
        &self,
        request: Request<ListPeriodBalancesRequest>,
    ) -> Result<Response<ListPeriodBalancesResponse>, Status> {
        authorize_period(
            &self.db_pool,
            &request,
            request.get_ref().period_id,
            rbac::action::READ,
        )
        .await?;
        let response = list_period_balances(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_trial_balance(
        &self,
        request: Request<GetTrialBalanceRequest>,
    ) -> Result<Response<GetTrialBalanceResponse>, Status> {
        authorize_period(
            &self.db_pool,
            &request,
            request.get_ref().period_id,
            rbac::action::READ,
        )
        .await?;
        let response = crate::modules::financial_reports_basic::get_trial_balance(
            &self.db_pool,
            request.into_inner(),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn copy_carry_accounts_closing_rules(
        &self,
        request: Request<common::proto::kompress::accounting::CopyCarryAccountsClosingRulesRequest>,
    ) -> Result<Response<common::proto::kompress::accounting::CopyCarryAccountsClosingRulesResponse>, Status> {
        let actor = authorize_accounting_setup(&self.db_pool, &request).await?;
        authorize_period(&self.db_pool, &request, request.get_ref().target_period_id, rbac::action::READ).await?;
        let response = crate::modules::carry_accounts::copy_closing_rules(
            &self.db_pool, request.into_inner(), actor, &self.indexer_tx,
        ).await?;
        Ok(Response::new(response))
    }

    async fn list_carry_accounts(
        &self,
        request: Request<common::proto::kompress::accounting::ListCarryAccountsRequest>,
    ) -> Result<Response<common::proto::kompress::accounting::ListCarryAccountsResponse>, Status> {
        authorize_period(&self.db_pool, &request, request.get_ref().target_period_id, rbac::action::READ).await?;
        let response = crate::modules::carry_accounts::list_carry_accounts(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_carry_forward(
        &self,
        request: Request<ListCarryForwardRequest>,
    ) -> Result<Response<ListCarryForwardResponse>, Status> {
        authorize_period(
            &self.db_pool,
            &request,
            request.get_ref().target_period_id,
            rbac::action::READ,
        )
        .await?;
        let response = list_carry_forward(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod tests {
    use common::proto::kompress::accounting::GetJournalRequest;

    #[test]
    fn deleted_journal_lines_are_hidden_by_default() {
        assert!(!GetJournalRequest::default().include_deleted);
    }

    #[sqlx::test(migrations = false)]
    async fn period_requests_reject_before_accounting_storage_is_installed(pool: sqlx::PgPool) {
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let error = super::profile_of_period(&pool, 1).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let error = crate::modules::accounting::get_accounting_period(
            &pool,
            common::proto::kompress::accounting::GetAccountingPeriodRequest { period_id: 1 },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}
