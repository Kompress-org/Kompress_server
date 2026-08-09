use common::proto::komp_ac::accounting::accounting_server::Accounting;
use common::proto::komp_ac::accounting::{
    Account, AccountingPeriod, AccountingStatus, ApproveProfileRequest,
    CloseAccountingPeriodRequest, CloseJournalRequest, ConfigureAccountingPeriodRequest,
    EnsureAccountRequest, GetAccountingPeriodRequest, GetAccountingStatusRequest,
    GenerateAccountingTransferRequest, GenerateAccountingTransferResponse, GetJournalRequest,
    GetProfileApprovalRequest, Journal, ListAccountingPeriodsRequest,
    ListAccountingPeriodsResponse, ListOpeningBalanceAccountsRequest,
    ListOpeningBalanceAccountsResponse, ListPeriodBalancesRequest, ListPeriodBalancesResponse,
    ListUnbalancedJournalsRequest, ListUnbalancedJournalsResponse, MapOpeningBalanceAccountRequest,
    OpeningBalanceAccountMapping, PostJournalRequest, ProfileApproval,
    ReopenAccountingPeriodRequest, ReopenJournalRequest, SearchJournalsRequest,
    SearchJournalsResponse, SoftDeleteJournalLineRequest, UnmapOpeningBalanceAccountRequest,
    UnmapOpeningBalanceAccountResponse,
};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::accounting::{
    approve_profile, close_accounting_period, close_journal, configure_accounting_period,
    ensure_account, generate_accounting_transfer, get_accounting_period, get_accounting_status,
    get_journal,
    get_profile_approval, list_accounting_periods, list_opening_balance_accounts,
    list_period_balances, list_unbalanced_journals, map_opening_balance_account, post_journal,
    reopen_accounting_period, reopen_journal, search_journals, soft_delete_journal_line,
    unmap_opening_balance_account,
};
use crate::auth::jwt::Claims;
use crate::auth::rbac;
use crate::indexer::{IndexCommand, IndexCommandData, notify_indexer};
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
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(Status::unauthenticated("Missing authentication claims"))?;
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
        .ok_or(Status::unauthenticated("Missing authentication claims"))?;
    Ok(claims.sub)
}

/// A period that genuinely is not there. A caller who lacks the journal grant
/// is refused explicitly instead, so the error names the missing permission.
fn unknown_period(period_id: i64) -> Status {
    Status::not_found(format!("Accounting period {period_id} not found"))
}

/// The profile a period belongs to, so period-keyed calls can be authorized
/// against the same journal object as the rest of accounting. Returns `None`
/// when no such period exists.
async fn profile_of_period(
    db_pool: &PgPool,
    period_id: i64,
) -> Result<Option<String>, Status> {
    sqlx::query_scalar::<_, String>(
        r#"
        SELECT schema.name
        FROM accounting_periods period
        JOIN schemas schema ON schema.id = period.schema_id
        WHERE period.id = $1
        "#,
    )
    .bind(period_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::shared::error::internal(format!("Accounting period lookup failed: {error}")))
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

/// Soft-deleted journal lines are a superadmin-only view: they are the audit
/// trail behind a correction, not part of anyone's day-to-day ledger.
async fn authorize_deleted_journal_read<T>(
    db_pool: &PgPool,
    request: &Request<T>,
) -> Result<(), Status> {
    let role = rbac::role_of(db_pool, request).await?;
    authorize_deleted_journal_role(&role)
}

fn authorize_deleted_journal_role(role: &str) -> Result<(), Status> {
    if role == rbac::SUPERADMIN {
        Ok(())
    } else {
        Err(Status::permission_denied(
            "Reading soft-deleted journal lines is reserved for superadmin",
        ))
    }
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
    async fn ensure_account(
        &self,
        request: Request<EnsureAccountRequest>,
    ) -> Result<Response<Account>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::INSERT,
        ).await?;
        Ok(Response::new(
            ensure_account(&self.db_pool, request.into_inner()).await?,
        ))
    }

    async fn post_journal(
        &self,
        request: Request<PostJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::INSERT,
        ).await?;
        let journal = post_journal(&self.db_pool, request.into_inner()).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn close_journal(
        &self,
        request: Request<CloseJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        let closed_by_user_id = authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::UPDATE,
        ).await?;
        let journal = close_journal(&self.db_pool, request.into_inner(), closed_by_user_id).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn reopen_journal(
        &self,
        request: Request<ReopenJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::UPDATE,
        ).await?;
        let journal = reopen_journal(&self.db_pool, request.into_inner()).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn get_journal(
        &self,
        request: Request<GetJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        if request.get_ref().include_deleted {
            authorize_deleted_journal_read(&self.db_pool, &request).await?;
        }
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::READ,
        ).await?;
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
        ).await?;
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
        ).await?;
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
        ).await?;
        let response = list_unbalanced_journals(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn soft_delete_journal_line(
        &self,
        request: Request<SoftDeleteJournalLineRequest>,
    ) -> Result<Response<Journal>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::DELETE,
        ).await?;
        let journal = soft_delete_journal_line(&self.db_pool, request.into_inner()).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn configure_accounting_period(
        &self,
        request: Request<ConfigureAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        authorize_accounting_setup(&self.db_pool, &request).await?;
        let period = configure_accounting_period(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(period))
    }

    async fn close_accounting_period(
        &self,
        request: Request<CloseAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        let closed_by_user_id = authorize_accounting_setup(&self.db_pool, &request).await?;
        let period =
            close_accounting_period(&self.db_pool, request.into_inner(), closed_by_user_id).await?;
        Ok(Response::new(period))
    }

    async fn reopen_accounting_period(
        &self,
        request: Request<ReopenAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        authorize_accounting_setup(&self.db_pool, &request).await?;
        let period = reopen_accounting_period(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(period))
    }

    async fn approve_profile(
        &self,
        request: Request<ApproveProfileRequest>,
    ) -> Result<Response<ProfileApproval>, Status> {
        let approved_by_user_id = authorize_accounting_setup(&self.db_pool, &request).await?;
        let approval =
            approve_profile(&self.db_pool, request.into_inner(), approved_by_user_id).await?;
        Ok(Response::new(approval))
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
        ).await?;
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
        ).await?;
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

    async fn generate_accounting_transfer(
        &self,
        request: Request<GenerateAccountingTransferRequest>,
    ) -> Result<Response<GenerateAccountingTransferResponse>, Status> {
        authorize_journal(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            rbac::action::INSERT,
        ).await?;
        let response = generate_accounting_transfer(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn map_opening_balance_account(
        &self,
        request: Request<MapOpeningBalanceAccountRequest>,
    ) -> Result<Response<OpeningBalanceAccountMapping>, Status> {
        let created_by_user_id = authorize_accounting_setup(&self.db_pool, &request).await?;
        let mapping =
            map_opening_balance_account(&self.db_pool, request.into_inner(), created_by_user_id)
                .await?;
        Ok(Response::new(mapping))
    }

    async fn unmap_opening_balance_account(
        &self,
        request: Request<UnmapOpeningBalanceAccountRequest>,
    ) -> Result<Response<UnmapOpeningBalanceAccountResponse>, Status> {
        authorize_accounting_setup(&self.db_pool, &request).await?;
        let response = unmap_opening_balance_account(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_opening_balance_accounts(
        &self,
        request: Request<ListOpeningBalanceAccountsRequest>,
    ) -> Result<Response<ListOpeningBalanceAccountsResponse>, Status> {
        authorize_period(
            &self.db_pool,
            &request,
            request.get_ref().target_period_id,
            rbac::action::READ,
        )
        .await?;
        let response = list_opening_balance_accounts(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod tests {
    use super::authorize_deleted_journal_role;
    use common::proto::komp_ac::accounting::GetJournalRequest;
    use tonic::Code;

    #[test]
    fn deleted_journal_lines_are_hidden_by_default() {
        assert!(!GetJournalRequest::default().include_deleted);
    }

    #[test]
    fn only_superadmin_reads_deleted_journal_lines() {
        assert!(authorize_deleted_journal_role("superadmin").is_ok());

        for role in ["admin", "accountant", "guest"] {
            let error = authorize_deleted_journal_role(role)
                .expect_err("deleted journal reads are superadmin-only");
            assert_eq!(error.code(), Code::PermissionDenied, "{role}");
        }
    }
}
