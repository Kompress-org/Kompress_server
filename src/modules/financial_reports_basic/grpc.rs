//! Authenticated reporting endpoints. Saving a report stores derived read results;
//! it neither posts journals nor approves or closes an accounting period.

use crate::modules::legal_archive::{self, EntryKind};
use serde_json::json;
use common::proto::kompress::accounting::financial_reports_server::FinancialReports;
use common::proto::kompress::accounting::*;
use prost::Message;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::{Request, Response, Status};

use crate::auth::rbac;
use crate::capabilities::runtime::{Module, data_access};
use crate::modules::accounting::data_exports::{
    PERIOD_BALANCES, REPORT_ACCOUNT_METADATA, REPORT_CLOSING_ACTIVITY,
};
use crate::modules::accounting::reports::{
    current_report_period_on, load_reporting_input_on, lock_report_period_on, report_catalogue,
};
use crate::tables_data::write_transaction;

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
        let exists: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (
                   SELECT 1 FROM table_definitions definition
                   JOIN schemas profile ON profile.id = definition.schema_id
                   WHERE definition.deleted = FALSE AND definition.id = $1 AND profile.name = $2
               ) AS "exists!""#,
            id,
            profile,
        )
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

    async fn begin_read(&self) -> Result<Transaction<'_, Postgres>, Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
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

    async fn finalize_attempt(
        &self,
        request: &Request<FinancialReportRequest>,
        selection: &ActivitySelection,
        role: &str,
        actor: uuid::Uuid,
    ) -> Result<SavedFinancialReport, Status> {
        let body = request.get_ref();
        let mut tx = write_transaction::begin(&self.db_pool).await?;
        lock_report_period_on(
            &mut tx,
            requester(),
            &body.profile_name,
            body.period_id,
            body.first_period_id,
        )
        .await?;
        let report = self.prepare(request, &mut tx, selection, role).await?;
        require_finalizable(&report)?;
        let source = report
            .source
            .as_ref()
            .ok_or_else(|| crate::error::internal("Report source is missing"))?;
        let period = source
            .period
            .as_ref()
            .ok_or_else(|| crate::error::internal("Report period is missing"))?;
        let report_bytes = report.encode_to_vec();
        let report_sha256 = crate::digest::sha256_hex(&report_bytes);
        let (id, schema_id, created_at): (i64, i64, jiff_sqlx::Timestamp) = sqlx::query_as(
            "INSERT INTO financial_report_snapshots
                 (schema_id, period_id, account_catalogue_id, period_start, period_end,
                  calculation_version, report_bytes, created_by, report_sha256)
             SELECT id, $2, $3, $4, $5, $6, $7, $8, $9 FROM schemas WHERE name = $1
             RETURNING id, schema_id, created_at",
        )
        .bind(&body.profile_name)
        .bind(body.period_id)
        .bind(source.account_catalogue_id)
        .bind(&period.period_start)
        .bind(&period.period_end)
        .bind(report.calculation_version as i32)
        .bind(&report_bytes)
        .bind(actor)
        .bind(&report_sha256)
        .fetch_one(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        if crate::capabilities::for_profile_on(&mut tx, &body.profile_name)
            .await?
            .contains(legal_archive::ID)
        {
            legal_archive::service::store_on(
                &mut tx,
                schema_id,
                legal_archive::service::Store {
                    kind: EntryKind::File,
                    title: format!("financial-report-snapshot-{id}.protobuf"),
                    media_type: "application/x-protobuf".into(),
                    content: report_bytes,
                    search_text: String::new(),
                    source: None,
                    metadata: json!({
                        "kind": "financial_report_snapshot",
                        "period_id": body.period_id,
                        "report_sha256": report_sha256,
                    }),
                    archived_by: Some(actor),
                },
            )
            .await?;
        }
        let saved = SavedFinancialReport {
            id,
            created_at: created_at.to_jiff().to_string(),
            created_by_user_id: actor.to_string(),
            report: Some(report),
            period_state: FinancialReportPeriodState::SameClosedPeriod.into(),
        };
        write_transaction::commit(tx, Some(actor)).await?;
        Ok(saved)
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
        let mut tx = self.begin_read().await?;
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
        let saved = write_transaction::retry(|| {
            self.finalize_attempt(&request, &selection, &role, actor)
        })
        .await?;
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
        let mut tx = self.begin_read().await?;
        require_source_access(&mut tx, &body.profile_name).await?;
        let (catalogue_id, bytes, digest, created_at, created_by):
            (i64, Vec<u8>, String, jiff_sqlx::Timestamp, uuid::Uuid) = sqlx::query_as(
            "SELECT report.account_catalogue_id, report.report_bytes, report.report_sha256,
                    report.created_at, report.created_by
             FROM financial_report_snapshots report JOIN schemas profile ON profile.id = report.schema_id
             WHERE profile.name = $1 AND report.id = $2",
        )
        .bind(&body.profile_name)
        .bind(body.report_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-d16da4bdc5ea"))?;
        self.authorize_catalogue(
            &mut tx,
            &role,
            &body.profile_name,
            catalogue_id,
        )
        .await?;
        if !digest.is_empty() && digest != crate::digest::sha256_hex(&bytes) {
            return Err(crate::i18n::status(tonic::Code::DataLoss, "server-d67c351cc900"));
        }
        let report = FinancialReportBundle::decode(bytes.as_slice())
            .map_err(crate::error::internal)?;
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
            created_at: created_at.to_jiff().to_string(),
            created_by_user_id: created_by.to_string(),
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
        let mut tx = self.begin_read().await?;
        require_source_access(&mut tx, &body.profile_name).await?;
        let rows = sqlx::query!(
            r#"SELECT report.id, report.period_id, report.account_catalogue_id, report.period_start, report.period_end,
                      report.calculation_version, report.created_at AS "created_at: jiff_sqlx::Timestamp", report.created_by
               FROM financial_report_snapshots report JOIN schemas profile ON profile.id = report.schema_id
               WHERE profile.name = $1 AND ($2::BIGINT = 0 OR report.id < $2)
               ORDER BY report.id DESC LIMIT $3"#,
            &body.profile_name, body.before_id, i64::from(limit) + 1,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        let has_more = rows.len() > limit as usize;
        let mut next_before_id = 0;
        let mut reports = Vec::new();
        for row in rows.into_iter().take(limit as usize) {
            let id = row.id;
            if has_more {
                next_before_id = id;
            }
            match self
                .authorize_catalogue(&mut tx, &role, &body.profile_name, row.account_catalogue_id)
                .await
            {
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                result => result?,
            }
            reports.push(FinancialReportSummary {
                id,
                period_id: row.period_id,
                period_start: row.period_start,
                period_end: row.period_end,
                calculation_version: u32::try_from(row.calculation_version)
                    .map_err(crate::error::internal)?,
                created_at: row.created_at.to_jiff().to_string(),
                created_by_user_id: row.created_by.to_string(),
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
