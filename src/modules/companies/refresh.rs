use super::*;
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings_by_table,
    row_data::ColumnNames,
    schema_qualifier::quote_identifier,
    table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table},
    table_source,
};
use crate::column_types::temporal::InstantText;
use crate::modules::company_directory::is_company_link;
use crate::tables_data::{
    grpc::{UserTablePreferences, authorize_table_action, load_user_table_preferences},
    operations::{
        get_table_data::{load_link_rows_batch, load_table_read_plan, unavailable_link},
        link_positions::LinkPosition,
        owner_move,
        row_batch::RowBatch,
    },
    retry::is_passing_failure,
    write_transaction,
};
use common::proto::kompress::tables_data::{OwnerMovePreview, OwnerMoveReview, PutTableDataRequest, ResolvedTableLinkStatus};
use std::collections::{BTreeSet, HashSet};

const MAX_ROWS: usize = 200;

#[path = "notifications.rs"]
mod notifications;
pub(super) use notifications::{Pending, watch};

struct Link {
    column_id: i64,
    directory: ResolvedTable,
    version_column: String,
    schema_id: i64,
    table_id: i64,
    supports_review: bool,
    relation: String,
    column: String,
}

async fn resolve(
    connection: &mut sqlx::PgConnection,
    target: &CompanyLinkTarget,
) -> Result<Link, Status> {
    require_data_scope(&mut *connection, &target.profile_name).await?;
    let table =
        resolve_visible_table(&mut *connection, &target.profile_name, &target.table_name).await?;
    let id = table.table_definition_id;
    crate::catalog::repo::tables::lock_for_share(&mut *connection, id)
        .await
        .map_err(db)?;
    let mappings = load_table_column_mappings_by_table(&mut *connection, &[id])
        .await
        .map_err(db)?
        .remove(&id)
        .unwrap_or_default();
    let names = ColumnNames::from_mappings(&mappings)?;
    let physical = names.physical(&target.link_column)?;
    let column = mappings
        .iter()
        .find(|m| m.physical_name == physical && is_company_link(&m.field_type))
        .ok_or_else(|| Status::invalid_argument("Expected a company directory link"))?;
    let modules = crate::capabilities::for_table_on(&mut *connection, id).await?;
    modules.require_modules(&[DIRECTORY_MODULE])?;
    let directory = resolve_visible_table(&mut *connection, &table.schema_name, DIRECTORY_TABLE).await?;
    let version_column = sqlx::query_scalar(
        "SELECT version_column_name FROM table_definition_links
         WHERE column_id = $1 AND mode = $2 AND linked_table_id = $3
           AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = $1)",
    ).bind(column.id).bind(common::proto::kompress::table_definition::LinkMode::Copied as i16)
        .bind(directory.table_definition_id).fetch_optional(&mut *connection).await.map_err(db)?
        .ok_or_else(|| Status::failed_precondition("Expected a versioned company reference"))?;
    let storage = table_source::load(connection, id).await?;
    Ok(Link {
        directory,
        version_column,
        schema_id: table.schema_id,
        table_id: id,
        supports_review: !table.is_global && storage.storage.is_none(),
        relation: format!("(SELECT * FROM {} WHERE {})", storage.physical_relation(), storage.scope_predicate()),
        column: physical.to_owned(),
        column_id: column.id,
    })
}

async fn authorize<T>(
    service: &CompaniesService,
    request: &Request<T>,
    target: &CompanyLinkTarget,
) -> Result<i64, Status> {
    authorize_table_action(
        &service.pool,
        request,
        &target.profile_name,
        &target.table_name,
        action::READ,
    )
    .await?;
    let owner =
        resolve_visible_table(&service.pool, &target.profile_name, &target.table_name).await?;
    rbac::authorize(
        &service.pool,
        request,
        &table_object(&owner.schema_name, DIRECTORY_TABLE),
        action::READ,
    )
    .await?;
    Ok(owner.table_definition_id)
}

#[derive(serde::Serialize)]
struct Offer {
    proposal: CompanyUpdateProposal,
    manual_link: bool,
    source: CompanySource,
    outcome: CompanyCheckOutcome,
}

// The notice, the review page and the final locked decision all use the same
// eligibility rules. Only the review page needs the actual linked values.
async fn offers(
    connection: &mut sqlx::PgConnection,
    link: &Link,
    after: i64,
    limit: usize,
    lock_row: Option<i64>,
) -> Result<Vec<Offer>, Status> {
    let lock = if lock_row.is_some() { " FOR UPDATE OF r FOR SHARE OF d" } else { "" };
    // Accepting a version may retain a manual link, but must never pin an automatic script result.
    let sql = format!(
        "SELECT r.id, r.row_revision, r.{version} AS accepted, d.id AS company_id,
                d.row_revision AS company_revision, d.source, d.status, d.registry_missing,
                script.id IS NOT NULL AS manual_link
         FROM {} r JOIN company_directory d ON d.schema_id = $1 AND d.id = r.{}
         LEFT JOIN table_scripts script ON script.table_definitions_id = $5
              AND script.target_column = $6 AND script.enforcement = $8
         WHERE NOT r.deleted AND NOT d.deleted AND r.id > $2 AND ($3::bigint IS NULL OR r.id = $3)
           AND (d.registry_missing OR (
               COALESCE(d.registry_details_revision, d.row_revision) > r.{version}
               AND (script.id IS NULL OR EXISTS (
                   SELECT 1 FROM table_row_value_overrides o
                   WHERE o.table_definition_id = $5 AND o.row_id = r.id AND o.target_column = $6
               ))
               AND NOT EXISTS (
                   SELECT 1 FROM company_update_refusals f
                   WHERE f.column_id = $4 AND f.row_id = r.id AND f.company_id = d.id
                     AND f.accepted_version = r.{version}
                     AND f.proposed_version >= COALESCE(d.registry_details_revision, d.row_revision)
               )
           ))
           AND NOT EXISTS (
               SELECT 1 FROM table_row_locks held
               WHERE held.schema_id = $1 AND held.table_definition_id = $5 AND held.row_id = r.id
                 AND {in_force} AND (held.lock_level IN ('frozen', 'sealed') OR $6 = ANY(held.locked_columns))
           )
         ORDER BY r.id LIMIT $7{lock}",
        link.relation, quote_identifier(&link.column), version = quote_identifier(&link.version_column),
        in_force = crate::tables_data::row_locks::in_force_sql("held"),
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(link.schema_id).bind(after).bind(lock_row).bind(link.column_id)
        .bind(link.table_id).bind(&link.column).bind(limit as i64)
        .bind(common::blueprint::ScriptEnforcement::Overridable.as_db())
        .fetch_all(connection).await.map_err(db)?;
    rows.iter().map(|row| {
        let source = row.try_get::<Option<i32>, _>("source").map_err(db)?.unwrap_or(CompanySource::Manual as i32);
        let status = row.try_get::<Option<i32>, _>("status").map_err(db)?.unwrap_or_default();
        let outcome = if row.try_get::<bool, _>("registry_missing").map_err(db)? {
            CompanyCheckOutcome::NotFound
        } else if CompanyStatus::try_from(status).map_err(crate::error::data_loss)? == CompanyStatus::Terminated {
            CompanyCheckOutcome::Terminated
        } else {
            CompanyCheckOutcome::Changed
        };
        Ok(Offer {
            manual_link: row.try_get("manual_link").map_err(db)?,
            proposal: CompanyUpdateProposal {
                row_id: row.try_get("id").map_err(db)?,
                expected_revision: row.try_get("row_revision").map_err(db)?,
                company_id: row.try_get("company_id").map_err(db)?,
                column_id: link.column_id,
                accepted_version: row.try_get("accepted").map_err(db)?,
                proposed_version: row.try_get("company_revision").map_err(db)?,
                company_revision: row.try_get("company_revision").map_err(db)?,
            },
            source: CompanySource::try_from(source).map_err(crate::error::data_loss)?,
            outcome,
        })
    }).collect()
}

pub(super) async fn list(
    service: &CompaniesService,
    request: Request<ListCompanyUpdatesRequest>,
) -> Result<ListCompanyUpdatesResponse, Status> {
    let input = request.get_ref();
    let target = input
        .target
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("Missing company link target"))?;
    let limit = if input.page_size == 0 {
        50
    } else {
        input.page_size as usize
    };
    if limit > MAX_ROWS || input.after_row_id < 0 {
        return Err(Status::invalid_argument("Invalid company update page"));
    }
    let table_id = authorize(service, &request, target).await?;
    let plans = crate::catalog::shared::read_plan_cache::read(&service.pool).await;
    let mut tx = service.pool.begin().await.map_err(db)?;
    let link = resolve(&mut tx, target).await?;
    if table_id != link.table_id {
        return Err(Status::aborted("The company table changed"));
    }
    let mut page = offers(&mut tx, &link, input.after_row_id, limit + 1, None).await?;
    let requires_impact_review = !page.is_empty() && link.supports_review
        && owner_move::review_links(&mut tx, link.table_id).await?.iter()
            .any(|candidate| candidate.physical_name == link.column);
    let ids = page.iter().map(|offer| offer.proposal.row_id).collect::<Vec<_>>();
    let baselines = sqlx::query_as::<_, (i64, sqlx::types::Json<LinkPosition>)>(
        "SELECT row_id, public.read_link_positions(jsonb_build_object($2::text, positions -> $2::text)) -> $2::text
         FROM table_row_link_positions
         WHERE table_definition_id = $1 AND positions ? $2::text AND row_id = ANY($3)",
    ).bind(link.table_id).bind(&link.version_column).bind(ids)
        .fetch_all(&mut *tx).await.map_err(db)?
        .into_iter().map(|(row, pin)| (row, pin.0)).collect::<HashMap<_, _>>();
    tx.commit().await.map_err(db)?;
    let mut response = ListCompanyUpdatesResponse::default();
    if page.is_empty() { return Ok(response) }
    if page.len() > limit {
        page.truncate(limit);
        response.next_after_row_id = page[limit - 1].proposal.row_id;
    }

    let profile = &link.directory.schema_name;
    let plan = plans.load(link.directory.table_definition_id, || {
        load_table_read_plan(&service.pool, link.directory.clone())
    }).await?;
    let requested = page.iter().map(|offer| (offer.proposal.company_id, 0))
        .collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
    let rows = load_link_rows_batch(&service.pool, profile, &plan, &requested, InstantText::Canonical, true).await?;
    for offer in page {
        let proposal = offer.proposal;
        // A company update does not archive a directory row. Compare the
        // baseline of this specific buyer or supplier with the current offer.
        let resolved = match (rows.get(&(proposal.company_id, 0)), baselines.get(&proposal.row_id)) {
            (Some(row), Some(pin)) if row.current_revision == proposal.company_revision
                && pin.table == link.directory.table_definition_id && pin.id == proposal.company_id
                && pin.revision == proposal.accepted_version =>
                    row.resolve_copy(&service.pool, profile, pin, &plan).await?,
            _ => unavailable_link(proposal.company_id),
        };
        let missing = offer.outcome == CompanyCheckOutcome::NotFound;
        let available = resolved.status() == ResolvedTableLinkStatus::Superseded
            && resolved.newer.as_ref().is_some_and(|newer| newer.revision == proposal.company_revision);
        response.updates.push(CompanyUpdate {
            row_id: proposal.row_id,
            source: offer.source.into(),
            outcome: (if missing || available { offer.outcome } else { CompanyCheckOutcome::Unavailable }).into(),
            link: Some(resolved),
            proposal: (available && !missing).then_some(proposal),
            requires_impact_review: available && !missing && requires_impact_review,
        });
    }
    Ok(response)
}

struct Writer<'a> {
    service: &'a CompaniesService,
    target: &'a CompanyLinkTarget,
    table_id: i64,
    actor: uuid::Uuid,
    preferences: UserTablePreferences,
}

pub(super) async fn preview(
    service: &CompaniesService,
    request: Request<PreviewCompanyUpdateRequest>,
) -> Result<OwnerMovePreview, Status> {
    let input = request.get_ref();
    let target = input.target.as_ref().ok_or_else(|| Status::invalid_argument("Missing company link target"))?;
    let proposal = input.proposal.as_ref().ok_or_else(|| Status::invalid_argument("Missing company update proposal"))?;
    let writer = Writer::new(service, &request, target).await?;
    write_transaction::retry(|| writer.review(proposal, None))
        .await
}

impl<'a> Writer<'a> {
    async fn new<T>(
        service: &'a CompaniesService,
        request: &Request<T>,
        target: &'a CompanyLinkTarget,
    ) -> Result<Self, Status> {
        let actor = authorize_table_action(
            &service.pool, request, &target.profile_name, &target.table_name, action::UPDATE,
        ).await?;
        Ok(Self {
            table_id: authorize(service, request, target).await?,
            service,
            target,
            actor,
            preferences: load_user_table_preferences(&service.pool, actor).await?,
        })
    }

    async fn lock_offer(
        &self,
        connection: &mut sqlx::PgConnection,
        proposal: &CompanyUpdateProposal,
    ) -> Result<Option<Offer>, Status> {
        let link = resolve(connection, self.target).await?;
        if link.table_id != self.table_id || link.column_id != proposal.column_id {
            return Ok(None);
        }
        Ok(offers(connection, &link, 0, 1, Some(proposal.row_id)).await?.pop()
            .filter(|offer| &offer.proposal == proposal))
    }

    fn update(&self, offer: &Offer) -> Result<PutTableDataRequest, Status> {
        use common::proto::kompress::common::CellWrite;
        let proposal = &offer.proposal;
        let value = common::cell_input::accepted_link_value(proposal.company_id, proposal.proposed_version)
            .map_err(Status::invalid_argument)?;
        let value = if offer.manual_link { CellWrite::manual(value) } else { value.into() };
        Ok(PutTableDataRequest {
            profile_name: self.target.profile_name.clone(),
            table_name: self.target.table_name.clone(),
            id: proposal.row_id,
            expected_revision: proposal.expected_revision,
            data: HashMap::from([(self.target.link_column.clone(), value)]),
        })
    }

    async fn review(
        &self,
        proposal: &CompanyUpdateProposal,
        confirmation: Option<&str>,
    ) -> Result<OwnerMovePreview, Status> {
        let mut tx = owner_move::begin_review(&self.service.pool).await?;
        let offer = self.lock_offer(&mut tx, proposal).await?
            .filter(|offer| offer.outcome != CompanyCheckOutcome::NotFound)
            .ok_or_else(owner_move::stale)?;
        // The user can authorize only this version of this link. The ordinary
        // review computes and binds the resulting row, copies and ledger effects.
        let review = OwnerMoveReview {
            preview_token: confirmation.unwrap_or_default().to_owned(),
            ..Default::default()
        };
        let (_, preview) = owner_move::run_locked(
            tx, &self.service.pool, &self.service.indexer, self.update(&offer)?, self.actor,
            &self.preferences.timezone, Some(&self.preferences.phone_country),
            None, review, confirmation.is_some(),
        ).await?;
        Ok(preview)
    }

    async fn save(
        &self,
        approval: &CompanyUpdateApproval,
        proposal: &CompanyUpdateProposal,
    ) -> Result<CompanyApplyOutcome, Status> {
        write_transaction::retry(|| self.save_attempt(approval, proposal)).await
    }

    // Reopen the transaction and recheck the link and revision on every attempt.
    async fn save_attempt(
        &self,
        approval: &CompanyUpdateApproval,
        proposal: &CompanyUpdateProposal,
    ) -> Result<CompanyApplyOutcome, Status> {
        if !approval.preview_token.is_empty() {
            if approval.keep_current {
                return Err(Status::invalid_argument("A dismissal cannot confirm a link update"));
            }
            self.review(proposal, Some(&approval.preview_token)).await?;
            return Ok(CompanyApplyOutcome::Applied);
        }
        let mut batch = RowBatch::begin(
            &self.service.pool,
            &self.service.indexer,
            crate::capabilities::RowOptions::new(Default::default(), Vec::new()),
        )
        .await?;
        let Some(offer) = self.lock_offer(batch.connection(), proposal).await? else {
            return Ok(CompanyApplyOutcome::Stale);
        };
        if offer.outcome == CompanyCheckOutcome::NotFound {
            return Ok(CompanyApplyOutcome::NotFound);
        }
        if approval.keep_current {
            sqlx::query(
                "INSERT INTO company_update_refusals (column_id, row_id, company_id, accepted_version, proposed_version)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (column_id, row_id) DO UPDATE SET company_id = EXCLUDED.company_id,
                     accepted_version = EXCLUDED.accepted_version, proposed_version = EXCLUDED.proposed_version",
            ).bind(proposal.column_id).bind(proposal.row_id).bind(proposal.company_id)
                .bind(proposal.accepted_version).bind(proposal.proposed_version)
                .execute(batch.connection()).await.map_err(db)?;
            batch.commit().await?;
            return Ok(CompanyApplyOutcome::Kept);
        }
        batch
            .update(
                self.update(&offer)?,
                self.actor,
                &self.preferences.timezone,
                Some(&self.preferences.phone_country),
            )
            .await?;
        batch.commit().await?;
        Ok(CompanyApplyOutcome::Applied)
    }
}

fn save_failure(error: &Status) -> CompanyApplyOutcome {
    use common::grpc_error::{ERROR_REASON_METADATA_KEY, ROW_STALE_REASON};
    if error.metadata().get(ERROR_REASON_METADATA_KEY).is_some_and(|reason| reason == ROW_STALE_REASON) {
        CompanyApplyOutcome::Stale
    } else if is_passing_failure(error) {
        CompanyApplyOutcome::Unavailable
    } else {
        CompanyApplyOutcome::Rejected
    }
}

pub(super) async fn apply(
    service: &CompaniesService,
    request: Request<ApplyCompanyUpdatesRequest>,
) -> Result<ApplyCompanyUpdatesResponse, Status> {
    let input = request.get_ref();
    let target = input
        .target
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("Missing company link target"))?;
    if input.approvals.is_empty() || input.approvals.len() > MAX_ROWS {
        return Err(Status::invalid_argument(
            "Invalid company update batch size",
        ));
    }
    let mut ids = HashSet::new();
    let mut approved = Vec::new();
    for approval in &input.approvals {
        let proposal = approval
            .proposal
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("Missing company update proposal"))?;
        if proposal.row_id <= 0 || !ids.insert(proposal.row_id) {
            return Err(Status::invalid_argument(
                "Expected distinct positive row IDs",
            ));
        }
        approved.push((approval, proposal));
    }
    let writer = Writer::new(service, &request, target).await?;
    let mut results = Vec::with_capacity(approved.len());
    for (approval, proposal) in approved {
        let mut result = CompanyUpdateResult { row_id: proposal.row_id, ..Default::default() };
        let outcome = match writer.save(approval, proposal).await {
            Ok(outcome) => outcome,
            Err(error) => {
                result.error_message = error.message().to_owned();
                result.error_details = error.details().to_vec();
                save_failure(&error)
            }
        };
        if matches!(outcome, CompanyApplyOutcome::Applied | CompanyApplyOutcome::Kept) {
            result.company_id = proposal.company_id;
            result.version = if approval.keep_current { proposal.accepted_version } else { proposal.proposed_version };
        }
        result.outcome = outcome.into();
        results.push(result);
    }
    service.review_wake.notify_one();
    Ok(ApplyCompanyUpdatesResponse { results })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_conflicts_are_distinct_from_stale_rows_and_validation_errors() {
        let stale = crate::tables_data::status::row_stale("server-detail-fcc3736dc10b", &[("v0", "42".into())]);
        assert_eq!(save_failure(&stale), CompanyApplyOutcome::Stale);
        assert_eq!(save_failure(&owner_move::stale()), CompanyApplyOutcome::Stale);
        assert_eq!(save_failure(&Status::aborted("serialization conflict")), CompanyApplyOutcome::Unavailable);
        assert_eq!(save_failure(&Status::failed_precondition("locked")), CompanyApplyOutcome::Rejected);
    }
}
