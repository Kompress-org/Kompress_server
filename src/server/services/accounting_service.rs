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
use crate::auth::logic::jwt::Claims;
use crate::auth::logic::rbac::{self, action, resource};
use crate::indexer::{IndexCommand, IndexCommandData, notify_indexer};
use uuid::Uuid;

pub struct AccountingServiceImpl {
    pub db_pool: PgPool,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

fn authorize_accountant<T>(request: &Request<T>) -> Result<Uuid, Status> {
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(Status::unauthenticated("Missing authentication claims"))?;
    if claims.role == "accountant" {
        Ok(claims.sub)
    } else {
        Err(Status::permission_denied(
            "Only accountant role can modify accounting state",
        ))
    }
}

fn authorize_admin<T>(request: &Request<T>) -> Result<Uuid, Status> {
    rbac::authorize(
        request,
        resource::OPENING_BALANCE_MAPPING,
        action::MANAGE,
    )?;
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(Status::unauthenticated("Missing authentication claims"))?;
    Ok(claims.sub)
}

fn authorize_deleted_journal_read<T>(_request: &Request<T>) -> Result<(), Status> {
    // TODO(accounting-rbac): Add an accounting/read_deleted permission to the
    // Casbin resource and action policy, then authorize this request through
    // rbac::authorize. The permission must be granted only to superadmin.
    Err(Status::permission_denied(
        "Reading soft-deleted journal lines requires the future superadmin permission",
    ))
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
        authorize_accountant(&request)?;
        Ok(Response::new(
            ensure_account(&self.db_pool, request.into_inner()).await?,
        ))
    }

    async fn post_journal(
        &self,
        request: Request<PostJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        authorize_accountant(&request)?;
        let journal = post_journal(&self.db_pool, request.into_inner()).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn close_journal(
        &self,
        request: Request<CloseJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        let closed_by_user_id = authorize_accountant(&request)?;
        let journal = close_journal(&self.db_pool, request.into_inner(), closed_by_user_id).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn reopen_journal(
        &self,
        request: Request<ReopenJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        authorize_accountant(&request)?;
        let journal = reopen_journal(&self.db_pool, request.into_inner()).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn get_journal(
        &self,
        request: Request<GetJournalRequest>,
    ) -> Result<Response<Journal>, Status> {
        if request.get_ref().include_deleted {
            authorize_deleted_journal_read(&request)?;
        }
        let journal = get_journal(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(journal))
    }

    async fn get_accounting_status(
        &self,
        request: Request<GetAccountingStatusRequest>,
    ) -> Result<Response<AccountingStatus>, Status> {
        let status = get_accounting_status(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(status))
    }

    async fn search_journals(
        &self,
        request: Request<SearchJournalsRequest>,
    ) -> Result<Response<SearchJournalsResponse>, Status> {
        let response = search_journals(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_unbalanced_journals(
        &self,
        request: Request<ListUnbalancedJournalsRequest>,
    ) -> Result<Response<ListUnbalancedJournalsResponse>, Status> {
        let response = list_unbalanced_journals(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn soft_delete_journal_line(
        &self,
        request: Request<SoftDeleteJournalLineRequest>,
    ) -> Result<Response<Journal>, Status> {
        authorize_accountant(&request)?;
        let journal = soft_delete_journal_line(&self.db_pool, request.into_inner()).await?;
        notify_journal_indexer(&self.indexer_tx, &journal);
        Ok(Response::new(journal))
    }

    async fn configure_accounting_period(
        &self,
        request: Request<ConfigureAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        authorize_accountant(&request)?;
        let period = configure_accounting_period(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(period))
    }

    async fn close_accounting_period(
        &self,
        request: Request<CloseAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        let closed_by_user_id = authorize_accountant(&request)?;
        let period =
            close_accounting_period(&self.db_pool, request.into_inner(), closed_by_user_id).await?;
        Ok(Response::new(period))
    }

    async fn reopen_accounting_period(
        &self,
        request: Request<ReopenAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        authorize_accountant(&request)?;
        let period = reopen_accounting_period(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(period))
    }

    async fn approve_profile(
        &self,
        request: Request<ApproveProfileRequest>,
    ) -> Result<Response<ProfileApproval>, Status> {
        let approved_by_user_id = authorize_accountant(&request)?;
        let approval =
            approve_profile(&self.db_pool, request.into_inner(), approved_by_user_id).await?;
        Ok(Response::new(approval))
    }

    async fn get_profile_approval(
        &self,
        request: Request<GetProfileApprovalRequest>,
    ) -> Result<Response<ProfileApproval>, Status> {
        let approval = get_profile_approval(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(approval))
    }

    async fn get_accounting_period(
        &self,
        request: Request<GetAccountingPeriodRequest>,
    ) -> Result<Response<AccountingPeriod>, Status> {
        let period = get_accounting_period(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(period))
    }

    async fn list_accounting_periods(
        &self,
        request: Request<ListAccountingPeriodsRequest>,
    ) -> Result<Response<ListAccountingPeriodsResponse>, Status> {
        let response = list_accounting_periods(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_period_balances(
        &self,
        request: Request<ListPeriodBalancesRequest>,
    ) -> Result<Response<ListPeriodBalancesResponse>, Status> {
        let response = list_period_balances(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn generate_accounting_transfer(
        &self,
        request: Request<GenerateAccountingTransferRequest>,
    ) -> Result<Response<GenerateAccountingTransferResponse>, Status> {
        authorize_accountant(&request)?;
        let response = generate_accounting_transfer(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn map_opening_balance_account(
        &self,
        request: Request<MapOpeningBalanceAccountRequest>,
    ) -> Result<Response<OpeningBalanceAccountMapping>, Status> {
        let created_by_user_id = authorize_admin(&request)?;
        let mapping =
            map_opening_balance_account(&self.db_pool, request.into_inner(), created_by_user_id)
                .await?;
        Ok(Response::new(mapping))
    }

    async fn unmap_opening_balance_account(
        &self,
        request: Request<UnmapOpeningBalanceAccountRequest>,
    ) -> Result<Response<UnmapOpeningBalanceAccountResponse>, Status> {
        authorize_admin(&request)?;
        let response = unmap_opening_balance_account(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_opening_balance_accounts(
        &self,
        request: Request<ListOpeningBalanceAccountsRequest>,
    ) -> Result<Response<ListOpeningBalanceAccountsResponse>, Status> {
        let response = list_opening_balance_accounts(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod tests {
    use super::{authorize_accountant, authorize_admin, authorize_deleted_journal_read};
    use crate::auth::logic::jwt::Claims;
    use common::proto::komp_ac::accounting::GetJournalRequest;
    use time::OffsetDateTime;
    use tonic::{Code, Request};
    use uuid::Uuid;

    fn request_with_role(role: &str) -> Request<()> {
        let mut request = Request::new(());
        request.extensions_mut().insert(Claims {
            sub: Uuid::nil(),
            exp: OffsetDateTime::now_utc().unix_timestamp() + 60,
            role: role.to_string(),
            username: "accounting-test".to_string(),
        });
        request
    }

    #[test]
    fn accountant_may_modify_journals() {
        assert!(authorize_accountant(&request_with_role("accountant")).is_ok());
    }

    #[test]
    fn other_roles_may_not_modify_journals() {
        let error = authorize_accountant(&request_with_role("admin"))
            .expect_err("non-accountant must be rejected");
        assert_eq!(error.code(), Code::PermissionDenied);
    }

    #[tokio::test]
    async fn admin_may_map_opening_balance_accounts() {
        let _ = crate::auth::logic::rbac::init_rbac().await;
        assert!(authorize_admin(&request_with_role("admin")).is_ok());
    }

    #[tokio::test]
    async fn superadmin_may_map_opening_balance_accounts() {
        let _ = crate::auth::logic::rbac::init_rbac().await;
        assert!(authorize_admin(&request_with_role("superadmin")).is_ok());
    }

    #[tokio::test]
    async fn accountant_may_not_map_opening_balance_accounts() {
        let _ = crate::auth::logic::rbac::init_rbac().await;
        let error = authorize_admin(&request_with_role("accountant"))
            .expect_err("non-admin must be rejected");
        assert_eq!(error.code(), Code::PermissionDenied);
    }

    #[test]
    fn deleted_journal_lines_are_hidden_by_default() {
        assert!(!GetJournalRequest::default().include_deleted);
    }

    #[test]
    fn deleted_journal_read_stays_disabled_until_casbin_permission_exists() {
        let error = authorize_deleted_journal_read(&request_with_role("superadmin"))
            .expect_err("deleted journal reads must remain disabled for now");
        assert_eq!(error.code(), Code::PermissionDenied);
    }
}
