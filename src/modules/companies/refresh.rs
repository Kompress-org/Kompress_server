use super::*;
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings_by_table,
    row_data::ColumnNames,
    schema_qualifier::quote_identifier,
    table_resolution::{require_data_scope, resolve_visible_table},
    table_source,
};
use crate::modules::{companies_cz, companies_sk, company_directory::is_company_link};
use crate::tables_data::{
    grpc::{UserTablePreferences, authorize_table_action, load_user_table_preferences},
    operations::{computed_value::ComputedValues, row_batch::RowBatch},
    retry::{TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry},
};
use common::proto::kompress::{
    common::{CellValue, LinkValue, cell_value},
    tables_data::PutTableDataRequest,
};
use futures::{StreamExt, stream};
use std::collections::{HashMap, HashSet};

const MAX_ROWS: usize = 200;

#[path = "notifications.rs"]
mod notifications;
pub(super) use notifications::{Pending, watch};

struct Link {
    column_id: i64,
    directory: i64,
    version_column: String,
    schema_id: i64,
    table_id: i64,
    relation: String,
    column: String,
    sources: Vec<i32>,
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
    let mut sources = Vec::new();
    if modules.contains(companies_sk::MODULE) {
        sources.push(CompanySource::SlovakRpo as i32);
    }
    if modules.contains(companies_cz::MODULE) {
        sources.push(CompanySource::CzechAres as i32);
    }
    let (directory, version_column): (i64, String) = sqlx::query_as(
        "SELECT linked_table_id, version_column_name FROM table_definition_links
         WHERE column_id = $1 AND mode = $2
           AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = $1)",
    ).bind(column.id).bind(common::proto::kompress::table_definition::LinkMode::Copied as i16)
        .fetch_optional(&mut *connection).await.map_err(db)?
        .ok_or_else(|| Status::failed_precondition("Expected a versioned company reference"))?;
    let storage = table_source::load(connection, id).await?;
    Ok(Link {
        directory,
        version_column,
        schema_id: table.schema_id,
        table_id: id,
        relation: format!("(SELECT * FROM {} WHERE {})", storage.physical_relation(), storage.scope_predicate()),
        column: physical.to_owned(),
        column_id: column.id,
        sources,
    })
}

#[derive(Clone)]
struct Saved {
    id: i64,
    revision: i64,
    company_id: i64,
    accepted: i64,
    latest: i64,
    latest_hash: String,
    refused: bool,
    key: CompanyKey,
    hash: String,
    current: CompanyDetails,
}

async fn load<T>(
    service: &CompaniesService,
    request: &Request<T>,
    target: &CompanyLinkTarget,
    after: i64,
    ids: Option<&[i64]>,
    limit: usize,
) -> Result<(Link, Vec<Saved>), Status> {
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
    let mut tx = service.pool.begin().await.map_err(db)?;
    let link = resolve(&mut tx, target).await?;
    if owner.table_definition_id != link.table_id {
        return Err(Status::aborted("The company table changed"));
    }
    let saved = read_page(&mut tx, &link, after, ids, limit).await?;
    tx.commit().await.map_err(db)?;
    Ok((link, saved))
}

async fn read_page(
    connection: &mut sqlx::PgConnection,
    link: &Link,
    after: i64,
    ids: Option<&[i64]>,
    limit: usize,
) -> Result<Vec<Saved>, Status> {
    let sql = format!(
        "SELECT r.id AS record_id, r.row_revision AS revision, d.version AS latest_version,
                d.content_hash AS latest_hash, accepted.*,
                EXISTS (
                    SELECT 1 FROM company_update_refusals f
                    WHERE f.column_id = $9 AND f.row_id = r.id AND f.company_id = d.id
                      AND f.accepted_version = r.{version} AND f.proposed_version = d.version
                ) AS refused
        FROM {} r JOIN company_directory d ON d.schema_id = $1 AND d.id = r.{}
        LEFT JOIN table_row_versions v ON v.table_definition_id = $8 AND v.source_row_id = d.id
            AND v.version_number = r.{version}
        CROSS JOIN LATERAL jsonb_populate_record(NULL::company_directory,
            CASE WHEN d.version = r.{version} THEN to_jsonb(d) ELSE v.snapshot END) accepted
        WHERE NOT r.deleted AND NOT d.deleted AND d.source = ANY($2)
          AND r.id > $3 AND ($4::bigint[] IS NULL OR r.id = ANY($4))
          AND NOT EXISTS (
              SELECT 1 FROM table_row_locks held
              WHERE held.schema_id = $1 AND held.table_definition_id = $6 AND held.row_id = r.id
                AND (held.lock_level IN ('frozen', 'sealed') OR $7 = ANY(held.locked_columns))
          )
        ORDER BY r.id LIMIT $5",
        link.relation, quote_identifier(&link.column), version = quote_identifier(&link.version_column)
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(link.schema_id)
        .bind(&link.sources)
        .bind(after)
        .bind(ids)
        .bind(limit as i64)
        .bind(link.table_id)
        .bind(&link.column)
        .bind(link.directory)
        .bind(link.column_id)
        .fetch_all(connection)
        .await
        .map_err(db)?;
    let mut saved = Vec::with_capacity(rows.len());
    for row in rows {
        let key = CompanyKey {
            source: row.try_get("source").map_err(db)?,
            id: row.try_get("source_id").map_err(db)?,
        };
        let current = details(&row)?;
        saved.push(Saved {
            id: row.try_get("record_id").map_err(db)?,
            revision: row.try_get("revision").map_err(db)?,
            company_id: row.try_get("id").map_err(db)?,
            accepted: row.try_get("version").map_err(db)?,
            latest: row.try_get("latest_version").map_err(db)?,
            latest_hash: row.try_get("latest_hash").map_err(db)?,
            refused: row.try_get("refused").map_err(db)?,
            key,
            hash: content_hash(&current)?,
            current,
        });
    }
    Ok(saved)
}

enum Lookup {
    Found(CompanyDetails),
    WithoutVat(CompanyDetails),
    Missing,
    Unavailable,
}

async fn czech(service: &CompaniesService, key: &CompanyKey) -> Result<Lookup, Status> {
    let Some(local) = companies_cz::detail(&service.data, &key.id).await? else {
        return Ok(Lookup::Missing);
    };
    // Selection caches previews. Approval must see an intervening ARES change.
    let ares = service.fresh_detail(key).await?.details;
    let (details, _) = service.czech_details(local, ares).await?;
    Ok(Lookup::Found(details))
}

#[derive(Clone, Copy)]
enum LookupMode {
    Background,
    Review,
}

#[derive(Default)]
struct RegistryPage {
    companies: HashMap<CompanyKey, Lookup>,
    tax_ready: bool,
    vat_ready: bool,
}

impl RegistryPage {
    // The same registry key can have several saved snapshots with different tax data.
    fn lookup(&self, row: &Saved) -> Option<&Lookup> {
        let value = self.companies.get(&row.key)?;
        if let Lookup::Found(company) = value {
            if row.key.source() == CompanySource::SlovakRpo {
                let lost_tax = !row.current.tax_id.is_empty() && company.tax_id.is_empty();
                let lost_vat = !row.current.vat_id.is_empty() && company.vat_id.is_empty();
                if (lost_tax && !self.tax_ready) || (lost_vat && !self.vat_ready) {
                    return None;
                }
            }
        }
        Some(value)
    }
}

async fn latest(
    service: &CompaniesService,
    rows: &[Saved],
    mode: LookupMode,
) -> Result<RegistryPage, Status> {
    let mut page = RegistryPage::default();
    let found = &mut page.companies;
    let mut sk = HashMap::new();
    let mut cz = HashSet::new();
    for row in rows {
        match validate_key(&row.key).map_err(crate::error::internal)? {
            CompanySource::SlovakRpo => {
                sk.insert(
                    row.key.id.parse::<i64>().map_err(crate::error::internal)?,
                    row.key.clone(),
                );
            }
            CompanySource::CzechAres => {
                cz.insert(row.key.clone());
            }
            _ => return Err(crate::error::internal("Unexpected registry source")),
        }
    }
    if !sk.is_empty() && matches!(companies_sk::ready(&service.data).await, Ok(true)) {
        (page.tax_ready, page.vat_ready) = companies_sk::tax_feeds_ready(&service.data)
            .await
            .unwrap_or_default();
        let ids = sk.keys().copied().collect::<Vec<_>>();
        if let Ok(records) = companies_sk::refresh_details(&service.data, &ids).await {
            for key in sk.into_values() {
                found.insert(key, Lookup::Missing);
            }
            for item in records {
                if let (Some(key), Some(company)) = (item.key, item.details) {
                    found.insert(key, Lookup::Found(company));
                }
            }
        }
    }
    if !cz.is_empty() && matches!(companies_cz::ready(&service.data).await, Ok(true)) {
        if matches!(mode, LookupMode::Background) {
            let ids = cz.iter().map(|key| key.id.clone()).collect::<Vec<_>>();
            if let Ok(records) = companies_cz::refresh_details(&service.data, &ids).await {
                for key in cz {
                    found.insert(key, Lookup::Missing);
                }
                for (mut company, vat) in records {
                    let key = CompanyKey {
                        source: CompanySource::CzechAres.into(),
                        id: company.registration_number.clone(),
                    };
                    let result = if let Some(vat) = vat {
                        company.vat_id = vat;
                        Lookup::Found(company)
                    } else {
                        Lookup::WithoutVat(company)
                    };
                    found.insert(key, result);
                }
            }
            return Ok(page);
        }
        let results = stream::iter(cz)
            .map(|key| async move {
                let result = czech(service, &key).await.unwrap_or(Lookup::Unavailable);
                (key, result)
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        found.extend(results);
    }
    Ok(page)
}

fn changed_fields(old: &CompanyDetails, new: &CompanyDetails) -> Vec<i32> {
    let mut fields = Vec::new();
    macro_rules! compare {
        ($field:ident, $kind:ident) => {
            if old.$field != new.$field {
                fields.push(CompanyField::$kind as i32);
            }
        };
    }
    compare!(name, Name);
    compare!(registration_number, RegistrationNumber);
    compare!(country_code, CountryCode);
    compare!(address, Address);
    compare!(street, Street);
    compare!(postal_code, PostalCode);
    compare!(city, City);
    compare!(vat_id, VatId);
    compare!(tax_id, TaxId);
    compare!(legal_form, LegalForm);
    compare!(status, Status);
    compare!(established_on, EstablishedOn);
    compare!(terminated_on, TerminatedOn);
    compare!(headquarters_address, HeadquartersAddress);
    compare!(registration_authority, RegistrationAuthority);
    fields
}

fn preview(
    column_id: i64,
    row: &Saved,
    lookup: Option<&Lookup>,
) -> Result<Option<CompanyUpdate>, Status> {
    let mut update = CompanyUpdate {
        row_id: row.id,
        key: Some(row.key.clone()),
        current: Some(row.current.clone()),
        ..Default::default()
    };
    let outcome = match lookup {
        Some(Lookup::Found(company)) => {
            let hash = content_hash(company)?;
            if row.refused || hash == row.hash {
                return Ok(None);
            }
            if hash != row.latest_hash || row.latest <= row.accepted {
                // A provider change raced the scan. Never offer an unversioned value.
                update.outcome = CompanyCheckOutcome::Unavailable.into();
                return Ok(Some(update));
            }
            update.changed_fields = changed_fields(&row.current, company);
            update.proposed = Some(company.clone());
            update.proposal = Some(CompanyUpdateProposal {
                row_id: row.id,
                expected_revision: row.revision,
                company_id: row.company_id,
                accepted_version: row.accepted,
                proposed_version: row.latest,
                proposed_content_hash: hash,
                column_id,
            });
            if company.status() == CompanyStatus::Terminated {
                CompanyCheckOutcome::Terminated
            } else {
                CompanyCheckOutcome::Changed
            }
        }
        Some(Lookup::Missing) => CompanyCheckOutcome::NotFound,
        _ => CompanyCheckOutcome::Unavailable,
    };
    update.outcome = outcome.into();
    Ok(Some(update))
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
    let mut response = ListCompanyUpdatesResponse::default();
    let mut ids = service
        .pending
        .borrow()
        .iter()
        .find(|group| &group.target == target)
        .map(|group| {
            let start = group.ids.partition_point(|id| *id <= input.after_row_id);
            group.ids[start..]
                .iter()
                .take(limit + 1)
                .copied()
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if ids.len() > limit {
        ids.truncate(limit);
        response.next_after_row_id = ids[limit - 1];
    }
    let (link, rows) = load(service, &request, target, 0, Some(&ids), limit).await?;
    let registry = latest(service, &rows, LookupMode::Review).await?;
    for row in rows {
        if let Some(update) = preview(link.column_id, &row, registry.lookup(&row))? {
            response.updates.push(update);
        }
    }
    Ok(response)
}

struct Writer<'a> {
    service: &'a CompaniesService,
    target: &'a CompanyLinkTarget,
    actor: uuid::Uuid,
    preferences: UserTablePreferences,
}

impl Writer<'_> {
    async fn save(
        &self,
        approval: &CompanyUpdateApproval,
        row: &Saved,
        company: &CompanyDetails,
        column_id: i64,
    ) -> Result<Option<i64>, Status> {
        let mut attempt = 1;
        loop {
            match self.save_attempt(approval, row, company, column_id).await {
                Err(error) if attempt < TRANSACTION_MAX_ATTEMPTS && is_retryable_transaction_failure(&error) => {
                    wait_before_transaction_retry(attempt).await;
                    attempt += 1;
                }
                result => return result,
            }
        }
    }

    // Reopen the transaction and recheck the link and revision on every attempt.
    async fn save_attempt(
        &self,
        approval: &CompanyUpdateApproval,
        row: &Saved,
        company: &CompanyDetails,
        column_id: i64,
    ) -> Result<Option<i64>, Status> {
        let mut batch = RowBatch::begin(
            &self.service.pool,
            &self.service.indexer,
            crate::capabilities::RowOptions::new(Default::default(), Vec::new()),
        )
        .await?;
        let link = resolve(batch.connection(), self.target).await?;
        if link.column_id != column_id || !link.sources.contains(&row.key.source) {
            return Ok(None);
        }
        let sql = format!(
            "SELECT r.id FROM {} r JOIN company_directory d ON d.id = r.{} AND d.schema_id = $1
             WHERE r.id = $2 AND NOT r.deleted AND r.row_revision = $3 AND d.id = $4
               AND r.{} = $5 AND d.version = $6 AND d.content_hash = $7 AND NOT d.deleted
               AND NOT EXISTS (SELECT 1 FROM table_row_locks held
                   WHERE held.table_definition_id = $9 AND held.row_id = r.id
                     AND (held.lock_level IN ('frozen', 'sealed') OR $10 = ANY(held.locked_columns)))
               AND NOT EXISTS (SELECT 1 FROM company_update_refusals f
                   WHERE f.column_id = $8 AND f.row_id = r.id AND f.company_id = d.id
                     AND f.accepted_version = $5 AND f.proposed_version = $6)
             FOR UPDATE OF r FOR SHARE OF d",
            link.relation, quote_identifier(&link.column), quote_identifier(&link.version_column),
        );
        let matches = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(link.schema_id).bind(row.id).bind(row.revision).bind(row.company_id)
            .bind(row.accepted).bind(row.latest).bind(content_hash(company)?).bind(column_id)
            .bind(link.table_id).bind(&link.column)
            .fetch_optional(batch.connection()).await.map_err(db)?;
        if matches.is_none() {
            return Ok(None);
        }
        let id = row.company_id;
        if approval.keep_current {
            sqlx::query(
                "INSERT INTO company_update_refusals (column_id, row_id, company_id, accepted_version, proposed_version)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (column_id, row_id) DO UPDATE SET company_id = EXCLUDED.company_id,
                     accepted_version = EXCLUDED.accepted_version, proposed_version = EXCLUDED.proposed_version",
            ).bind(column_id).bind(row.id).bind(id).bind(row.accepted).bind(row.latest)
                .execute(batch.connection()).await.map_err(db)?;
            batch.commit().await?;
            return Ok(Some(id));
        }
        let value = CellValue {
            kind: Some(cell_value::Kind::Link(LinkValue { id, version: Some(row.latest) })),
        };
        let update = PutTableDataRequest {
            profile_name: self.target.profile_name.clone(),
            table_name: self.target.table_name.clone(),
            id: row.id,
            expected_revision: row.revision,
            data: HashMap::from([(self.target.link_column.clone(), value)]),
        };
        batch
            .update(
                update,
                self.actor,
                &self.preferences.timezone,
                Some(&self.preferences.phone_country),
                !approval.expected_affected_profiles.is_empty(),
                &approval.expected_affected_profiles,
                ComputedValues::Server,
            )
            .await?;
        batch.commit().await?;
        Ok(Some(id))
    }
}

fn save_failure(error: &Status) -> CompanyApplyOutcome {
    use common::grpc_error::{ERROR_REASON_METADATA_KEY, ROW_STALE_REASON};
    if error.metadata().get(ERROR_REASON_METADATA_KEY).is_some_and(|reason| reason == ROW_STALE_REASON) {
        CompanyApplyOutcome::Stale
    } else if is_retryable_transaction_failure(error) {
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
    let mut ids = Vec::new();
    let mut approved = Vec::new();
    for approval in &input.approvals {
        let proposal = approval
            .proposal
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("Missing company update proposal"))?;
        if proposal.row_id <= 0 || ids.contains(&proposal.row_id) {
            return Err(Status::invalid_argument(
                "Expected distinct positive row IDs",
            ));
        }
        ids.push(proposal.row_id);
        approved.push((approval, proposal));
    }
    let actor = authorize_table_action(
        &service.pool,
        &request,
        &target.profile_name,
        &target.table_name,
        action::UPDATE,
    )
    .await?;
    let writer = Writer {
        service,
        target,
        actor,
        preferences: load_user_table_preferences(&service.pool, actor).await?,
    };
    let (link, rows) = load(service, &request, target, 0, Some(&ids), ids.len()).await?;
    let registry = latest(service, &rows, LookupMode::Review).await?;
    let rows = rows
        .into_iter()
        .map(|row| (row.id, row))
        .collect::<HashMap<_, _>>();
    let mut results = Vec::new();
    for (approval, proposal) in approved {
        let mut result = CompanyUpdateResult {
            row_id: proposal.row_id,
            outcome: CompanyApplyOutcome::Stale.into(),
            ..Default::default()
        };
        let Some(row) = rows.get(&proposal.row_id) else {
            results.push(result);
            continue;
        };
        let lookup = registry.lookup(row);
        let outcome = match lookup {
            Some(Lookup::Found(company)) => {
                let current = preview(link.column_id, row, lookup)?.and_then(|u| u.proposal);
                if current.as_ref() != Some(proposal) {
                    results.push(result);
                    continue;
                }
                match writer.save(approval, row, company, link.column_id).await {
                    Ok(None) => CompanyApplyOutcome::Stale,
                    Ok(Some(id)) => {
                        result.company_id = id;
                        if approval.keep_current {
                            result.version = row.accepted;
                            CompanyApplyOutcome::Kept
                        } else {
                            result.version = row.latest;
                            CompanyApplyOutcome::Applied
                        }
                    }
                    Err(error) => {
                        result.error_message = error.message().to_owned();
                        result.error_details = error.details().to_vec();
                        save_failure(&error)
                    }
                }
            }
            Some(Lookup::Missing) => CompanyApplyOutcome::NotFound,
            _ => CompanyApplyOutcome::Unavailable,
        };
        result.outcome = outcome.into();
        results.push(result);
    }
    service.wake.notify_one();
    Ok(ApplyCompanyUpdatesResponse { results })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_feeds_only_block_snapshots_that_would_lose_identifiers() {
        let key = CompanyKey { source: CompanySource::SlovakRpo.into(), id: "42".into() };
        let mut page = RegistryPage::default();
        page.companies.insert(key.clone(), Lookup::Found(CompanyDetails::default()));
        let plain = Saved {
            id: 1, revision: 1, company_id: 1, accepted: 1, latest: 1, latest_hash: String::new(),
            refused: false, key, hash: String::new(), current: CompanyDetails::default(),
        };
        let mut saved = plain.clone();
        saved.current.tax_id = "123".into();
        assert!(page.lookup(&saved).is_none());
        assert!(page.lookup(&plain).is_some());
        page.tax_ready = true;
        assert!(page.lookup(&saved).is_some());
        saved.current.vat_id = "SK123".into();
        assert!(page.lookup(&saved).is_none());
        assert!(page.lookup(&plain).is_some());
        page.vat_ready = true;
        assert!(page.lookup(&saved).is_some());
    }

    #[test]
    fn write_conflicts_are_distinct_from_stale_rows_and_validation_errors() {
        let stale = crate::tables_data::status::row_stale("server-detail-fcc3736dc10b", &[("v0", "42".into())]);
        assert_eq!(save_failure(&stale), CompanyApplyOutcome::Stale);
        assert_eq!(save_failure(&Status::aborted("serialization conflict")), CompanyApplyOutcome::Unavailable);
        assert_eq!(save_failure(&Status::failed_precondition("locked")), CompanyApplyOutcome::Rejected);
    }

    #[test]
    fn czech_preview_covers_tax_and_termination_and_skips_unavailable_records() {
        let current = CompanyDetails {
            name: "Company".into(),
            country_code: "CZ".into(),
            registration_number: "00123456".into(),
            status: CompanyStatus::Active.into(),
            ..Default::default()
        };
        let mut row = Saved {
            id: 12,
            revision: 3,
            company_id: 45,
            accepted: 2,
            latest: 3,
            latest_hash: String::new(),
            refused: false,
            key: CompanyKey {
                source: CompanySource::CzechAres.into(),
                id: current.registration_number.clone(),
            },
            hash: content_hash(&current).unwrap(),
            current: current.clone(),
        };
        let updated = CompanyDetails {
            vat_id: "CZ00123456".into(),
            status: CompanyStatus::Terminated.into(),
            terminated_on: "2026-10-10".into(),
            ..current
        };
        let hash = content_hash(&updated).unwrap();
        row.latest_hash = hash.clone();
        let change = preview(4, &row, Some(&Lookup::Found(updated)))
            .unwrap()
            .unwrap();
        assert_eq!(change.outcome(), CompanyCheckOutcome::Terminated);
        assert_eq!(
            change.changed_fields,
            [
                CompanyField::VatId as i32,
                CompanyField::Status as i32,
                CompanyField::TerminatedOn as i32
            ]
        );
        assert_eq!(change.proposal.unwrap().proposed_content_hash, hash);
        let unavailable = preview(4, &row, None).unwrap().unwrap();
        assert_eq!(unavailable.outcome(), CompanyCheckOutcome::Unavailable);
        assert!(unavailable.proposal.is_none());
    }
}
