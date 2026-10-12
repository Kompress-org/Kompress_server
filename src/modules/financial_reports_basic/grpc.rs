//! Authenticated reporting endpoints. Saving a report stores derived read results;
//! it neither posts journals nor approves or closes an accounting period.

use common::proto::komp_ac::accounting::financial_reports_server::FinancialReports;
use common::proto::komp_ac::accounting::*;
use prost::Message;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::{Request, Response, Status};

use crate::auth::rbac;
use crate::capabilities::runtime::{Module, data_access};
use crate::modules::accounting::data_exports::{
    PERIOD_BALANCES, REPORT_ACCOUNT_METADATA, REPORT_CLOSING_ACTIVITY,
};
use crate::modules::accounting::reports::{
    current_report_period_on, load_reporting_input_on, lock_report_period_on, report_catalogue,
};

use super::statements::{ActivitySelection, calculate, require_finalizable};

#[derive(Clone)]
pub struct FinancialReportsService {
    pub db_pool: PgPool,
}

fn requester() -> Module {
    Module::FinancialReports(super::ReportsCapability)
}

async fn require_source_access(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
) -> Result<(), Status> {
    for export in [PERIOD_BALANCES, REPORT_ACCOUNT_METADATA] {
        data_access::require_on(tx, requester(), profile, export.id()).await?;
    }
    Ok(())
}

impl FinancialReportsService {
    async fn authorize<T>(&self, request: &Request<T>, profile: &str) -> Result<String, Status> {
        if profile.trim().is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-64a87b5c1606",
            ));
        }
        let role = rbac::role_of(&self.db_pool, request).await?;
        rbac::authorize_journal_for_role(&role, profile, rbac::action::READ)?;
        Ok(role)
    }

    async fn authorize_catalogue(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        role: &str,
        profile: &str,
        id: i64,
    ) -> Result<(), Status> {
        let exists: bool = sqlx::query_scalar(
            r#"SELECT EXISTS (
                   SELECT 1 FROM table_definitions definition
                   JOIN schemas profile ON profile.id = definition.schema_id
                   WHERE definition.id = $1 AND profile.name = $2 AND definition.deleted = FALSE
               )"#,
        )
        .bind(id)
        .bind(profile)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !exists {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-289a253ce037",
            ));
        }
        rbac::authorize_catalogue_read_on(&mut **tx, role, id).await
    }

    async fn begin(&self, read_only: bool) -> Result<Transaction<'_, Postgres>, Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let sql = if read_only {
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
        } else {
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
        };
        sqlx::query(sql)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        Ok(tx)
    }

    async fn prepare(
        &self,
        request: &Request<FinancialReportRequest>,
        tx: &mut Transaction<'_, Postgres>,
        selection: &ActivitySelection,
        role: &str,
    ) -> Result<FinancialReportBundle, Status> {
        let body = request.get_ref();
        require_source_access(tx, &body.profile_name).await?;
        let (catalogue_id, _, _) = report_catalogue(&mut **tx, &body.profile_name).await?;
        self.authorize_catalogue(tx, role, &body.profile_name, catalogue_id)
            .await?;
        let input = load_reporting_input_on(
            tx,
            requester(),
            &body.profile_name,
            body.period_id,
            body.first_period_id,
            selection.journals(),
            selection.journal_scope(),
        )
        .await?;
        calculate(input, selection)
    }
}

#[tonic::async_trait]
impl FinancialReports for FinancialReportsService {
    async fn preview_financial_reports(
        &self,
        request: Request<FinancialReportRequest>,
    ) -> Result<Response<FinancialReportBundle>, Status> {
        let selection = ActivitySelection::parse(request.get_ref())?;
        let role = self
            .authorize(&request, &request.get_ref().profile_name)
            .await?;
        let mut tx = self.begin(true).await?;
        let report = self.prepare(&request, &mut tx, &selection, &role).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(report))
    }

    async fn finalize_financial_reports(
        &self,
        request: Request<FinancialReportRequest>,
    ) -> Result<Response<SavedFinancialReport>, Status> {
        let selection = ActivitySelection::parse(request.get_ref())?;
        let body = request.get_ref();
        if matches!(selection, ActivitySelection::IncludeOpen) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-390bfe799186",
            ));
        }
        let role = self.authorize(&request, &body.profile_name).await?;
        let actor = rbac::claims(&request)?.sub;
        let mut tx = self.begin(false).await?;
        lock_report_period_on(
            &mut tx,
            requester(),
            &body.profile_name,
            body.period_id,
            body.first_period_id,
        )
        .await?;
        let report = self.prepare(&request, &mut tx, &selection, &role).await?;
        require_finalizable(&report)?;
        let source = report
            .source
            .as_ref()
            .ok_or_else(|| crate::error::internal("Report source is missing"))?;
        let period = source
            .period
            .as_ref()
            .ok_or_else(|| crate::error::internal("Report period is missing"))?;
        let row = sqlx::query(
            r#"INSERT INTO financial_report_snapshots
               (schema_id, period_id, account_catalogue_id, period_start, period_end, calculation_version, report_bytes, created_by)
               SELECT id, $2, $3, $4, $5, $6, $7, $8 FROM schemas WHERE name = $1
               RETURNING id, created_at"#,
        ).bind(&body.profile_name).bind(body.period_id).bind(source.account_catalogue_id)
            .bind(&period.period_start).bind(&period.period_end).bind(report.calculation_version as i32)
            .bind(report.encode_to_vec()).bind(actor).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
        let saved = SavedFinancialReport {
            id: row.try_get("id").map_err(crate::error::internal)?,
            created_at: row
                .try_get::<jiff_sqlx::Timestamp, _>("created_at")
                .map_err(crate::error::internal)?
                .to_jiff()
                .to_string(),
            created_by_user_id: actor.to_string(),
            report: Some(report),
            period_state: FinancialReportPeriodState::SameClosedPeriod.into(),
        };
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(saved))
    }

    async fn get_financial_report(
        &self,
        request: Request<GetFinancialReportRequest>,
    ) -> Result<Response<SavedFinancialReport>, Status> {
        let body = request.get_ref();
        if body.report_id <= 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2134afc1949d",
            ));
        }
        let role = self.authorize(&request, &body.profile_name).await?;
        let mut tx = self.begin(true).await?;
        require_source_access(&mut tx, &body.profile_name).await?;
        let row = sqlx::query(
            r#"SELECT report.id, report.account_catalogue_id, report.report_bytes, report.created_at, report.created_by
               FROM financial_report_snapshots report JOIN schemas profile ON profile.id = report.schema_id
               WHERE profile.name = $1 AND report.id = $2"#,
        ).bind(&body.profile_name).bind(body.report_id).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-d16da4bdc5ea"))?;
        self.authorize_catalogue(
            &mut tx,
            &role,
            &body.profile_name,
            row.try_get("account_catalogue_id")
                .map_err(crate::error::internal)?,
        )
        .await?;
        let bytes: Vec<u8> = row
            .try_get("report_bytes")
            .map_err(crate::error::internal)?;
        let report =
            FinancialReportBundle::decode(bytes.as_slice()).map_err(crate::error::internal)?;
        let source = report
            .source
            .as_ref()
            .ok_or_else(|| crate::error::internal("Saved report has no source"))?;
        if !source.closing_journals.is_empty() {
            data_access::require_on(
                &mut tx,
                requester(),
                &body.profile_name,
                REPORT_CLOSING_ACTIVITY.id(),
            )
            .await?;
        }
        let mut state = FinancialReportPeriodState::SameClosedPeriod;
        for period in &source.periods {
            let current =
                current_report_period_on(&mut tx, requester(), &body.profile_name, period.id)
                    .await?;
            match period_state(period, current.as_ref()) {
                FinancialReportPeriodState::Removed => {
                    state = FinancialReportPeriodState::Removed;
                    break;
                }
                FinancialReportPeriodState::ReopenedOrChanged => {
                    state = FinancialReportPeriodState::ReopenedOrChanged
                }
                _ => {}
            }
        }
        if source.periods.is_empty() {
            return Err(crate::error::internal(
                "Saved report has no source period generations",
            ));
        }
        let saved = SavedFinancialReport {
            id: body.report_id,
            created_at: row
                .try_get::<jiff_sqlx::Timestamp, _>("created_at")
                .map_err(crate::error::internal)?
                .to_jiff()
                .to_string(),
            created_by_user_id: row
                .try_get::<uuid::Uuid, _>("created_by")
                .map_err(crate::error::internal)?
                .to_string(),
            report: Some(report),
            period_state: state.into(),
        };
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(saved))
    }

    async fn list_financial_reports(
        &self,
        request: Request<ListFinancialReportsRequest>,
    ) -> Result<Response<ListFinancialReportsResponse>, Status> {
        let body = request.get_ref();
        if body.before_id < 0 || body.limit > 100 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-c613d1884e3f",
            ));
        }
        let limit = if body.limit == 0 { 25 } else { body.limit };
        let role = self.authorize(&request, &body.profile_name).await?;
        let mut tx = self.begin(true).await?;
        require_source_access(&mut tx, &body.profile_name).await?;
        let rows = sqlx::query(
            r#"SELECT report.id, report.period_id, report.account_catalogue_id, report.period_start, report.period_end,
                      report.calculation_version, report.created_at, report.created_by
               FROM financial_report_snapshots report JOIN schemas profile ON profile.id = report.schema_id
               WHERE profile.name = $1 AND ($2 = 0 OR report.id < $2)
               ORDER BY report.id DESC LIMIT $3"#,
        ).bind(&body.profile_name).bind(body.before_id).bind(i64::from(limit) + 1)
            .fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        let has_more = rows.len() > limit as usize;
        let mut next_before_id = 0;
        let mut reports = Vec::new();
        for row in rows.into_iter().take(limit as usize) {
            let id = row.try_get("id").map_err(crate::error::internal)?;
            if has_more {
                next_before_id = id;
            }
            let catalogue_id = row
                .try_get("account_catalogue_id")
                .map_err(crate::error::internal)?;
            match self
                .authorize_catalogue(&mut tx, &role, &body.profile_name, catalogue_id)
                .await
            {
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                result => result?,
            }
            reports.push(FinancialReportSummary {
                id,
                period_id: row.try_get("period_id").map_err(crate::error::internal)?,
                period_start: row
                    .try_get("period_start")
                    .map_err(crate::error::internal)?,
                period_end: row.try_get("period_end").map_err(crate::error::internal)?,
                calculation_version: u32::try_from(
                    row.try_get::<i32, _>("calculation_version")
                        .map_err(crate::error::internal)?,
                )
                .map_err(crate::error::internal)?,
                created_at: row
                    .try_get::<jiff_sqlx::Timestamp, _>("created_at")
                    .map_err(crate::error::internal)?
                    .to_jiff()
                    .to_string(),
                created_by_user_id: row
                    .try_get::<uuid::Uuid, _>("created_by")
                    .map_err(crate::error::internal)?
                    .to_string(),
            });
        }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(ListFinancialReportsResponse {
            reports,
            next_before_id,
        }))
    }
}

fn period_state(
    saved: &AccountingPeriod,
    current: Option<&AccountingPeriod>,
) -> FinancialReportPeriodState {
    match current {
        None => FinancialReportPeriodState::Removed,
        Some(current)
            if current == saved && current.status == i32::from(AccountingPeriodStatus::Closed) =>
        {
            FinancialReportPeriodState::SameClosedPeriod
        }
        Some(_) => FinancialReportPeriodState::ReopenedOrChanged,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_reports_detect_reopen_and_reclose_without_rewriting_the_source() {
        let saved = AccountingPeriod {
            id: 4,
            status: AccountingPeriodStatus::Closed.into(),
            closed_at: "2026-09-14T10:00:00Z".into(),
            ..Default::default()
        };
        assert_eq!(
            period_state(&saved, Some(&saved)),
            FinancialReportPeriodState::SameClosedPeriod
        );
        let mut current = saved.clone();
        current.status = AccountingPeriodStatus::Open.into();
        current.closed_at.clear();
        assert_eq!(
            period_state(&saved, Some(&current)),
            FinancialReportPeriodState::ReopenedOrChanged
        );
        current.status = AccountingPeriodStatus::Closed.into();
        current.closed_at = "2026-09-14T11:00:00Z".into();
        assert_eq!(
            period_state(&saved, Some(&current)),
            FinancialReportPeriodState::ReopenedOrChanged
        );
        assert_eq!(
            period_state(&saved, None),
            FinancialReportPeriodState::Removed
        );
        assert_eq!(saved.closed_at, "2026-09-14T10:00:00Z");
    }
}
