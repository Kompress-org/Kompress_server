use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::company_registry::{
    DIRECTORY_MODULE, DIRECTORY_TABLE, RegistryClient, RegistryRecord, merge_suggestions,
    registry_table, validate_key,
};
use common::proto::kompress::companies::{companies_server::Companies, *};
use jiff_sqlx::ToSqlx;
use sqlx::{PgPool, QueryBuilder, Row};

use super::search::CompanySearch;
use crate::modules::{companies_cz, companies_sk};
use tonic::{Request, Response, Status};

use crate::auth::rbac::{
    self,
    objects::{action, table_object},
};
use crate::tables_data::write_transaction;

#[path = "refresh.rs"]
mod refresh;

#[derive(Clone)]
pub struct CompaniesService {
    pool: crate::db::DatabaseContext,
    indexer: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    /// The data database holding the Slovak and Czech mirrors.
    data: PgPool,
    registry: RegistryClient,
    pending: tokio::sync::watch::Sender<Arc<Vec<refresh::Pending>>>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    review_wake: Arc<tokio::sync::Notify>,
    recent: Arc<Mutex<VecDeque<(Instant, RegistryRecord)>>>,
    requests: Arc<tokio::sync::Semaphore>,
}

impl CompaniesService {
    pub fn new(
        pool: crate::db::DatabaseContext,
        data: PgPool,
        indexer: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    ) -> Result<Self, Status> {
        Ok(Self {
            pool,
            indexer,
            data,
            registry: RegistryClient::new(Duration::from_secs(6)).map_err(Status::internal)?,
            pending: tokio::sync::watch::channel(Arc::new(Vec::new())).0,
            wake: Arc::new(tokio::sync::Notify::new()),
            review_wake: Arc::new(tokio::sync::Notify::new()),
            recent: Arc::new(Mutex::new(VecDeque::new())),
            requests: Arc::new(tokio::sync::Semaphore::new(8)),
        })
    }

    async fn enabled(&self, profile: &str, directory: CompanyDirectory) -> Result<(), Status> {
        crate::capabilities::runtime::selection::for_profile(&self.pool, profile)
            .await?
            .require_modules(&required_modules(directory))
    }

    async fn czech_details(
        &self,
        local: CompanyDetails,
        mut ares: CompanyDetails,
    ) -> Result<(CompanyDetails, Option<CompanyDetails>), Status> {
        if ares.legal_form.is_empty() {
            ares.legal_form.clone_from(&local.legal_form);
        } else if let Some(name) = crate::modules::companies_cz::legal_form_name(&self.data, &ares.legal_form).await? {
            ares.legal_form = name;
        }
        if ares.status() == CompanyStatus::Unspecified {
            ares.status = local.status;
        }
        if ares.status() == CompanyStatus::Terminated && ares.terminated_on.is_empty() {
            ares.terminated_on.clone_from(&local.terminated_on);
        }
        // Only DIČ can be added without reconfirming the local search result.
        let mut searched = local;
        searched.vat_id.clone_from(&ares.vat_id);
        let same = searched == ares;
        searched.vat_id.clear();
        Ok((ares, same.then_some(searched)))
    }

    fn cached_detail(&self, key: &CompanyKey) -> Result<Option<RegistryRecord>, Status> {
        let recent = self
            .recent
            .lock()
            .map_err(|_| crate::i18n::status(tonic::Code::Internal, "server-87bf7b6968b3"))?;
        Ok(recent.iter().find(|(time, record)| {
            record.key == *key && time.elapsed() < Duration::from_secs(120)
        }).map(|(_, record)| record.clone()))
    }

    async fn detail(&self, key: &CompanyKey) -> Result<RegistryRecord, Status> {
        match self.cached_detail(key)? {
            Some(record) => Ok(record),
            None => self.fresh_detail(key).await,
        }
    }

    async fn fresh_detail(&self, key: &CompanyKey) -> Result<RegistryRecord, Status> {
        let _permit = self.requests.try_acquire().map_err(|_| {
            crate::i18n::status(tonic::Code::ResourceExhausted, "server-4e34b4dc6267")
        })?;
        if key.source() == CompanySource::CzechAres {
            crate::modules::companies_cz::wait_for_ares().await;
        }
        let record = self.registry.detail(key).await.map_err(|error| {
            tracing::warn!("Company registry detail lookup failed: {error}");
            crate::i18n::status(tonic::Code::Unavailable, "server-4c1f36d79936")
        })?;
        let mut recent = self
            .recent
            .lock()
            .map_err(|_| crate::i18n::status(tonic::Code::Internal, "server-87bf7b6968b3"))?;
        recent.retain(|(_, previous)| previous.key != *key);
        while recent.len() >= 16 {
            recent.pop_front();
        }
        recent.push_back((Instant::now(), record.clone()));
        Ok(record)
    }
}

#[tonic::async_trait]
impl Companies for CompaniesService {
    async fn list_company_sources(
        &self,
        request: Request<ListCompanySourcesRequest>,
    ) -> Result<Response<ListCompanySourcesResponse>, Status> {
        let profile = &request.get_ref().profile_name;
        rbac::authorize(&self.pool, &request, &table_object(profile, DIRECTORY_TABLE), action::READ).await?;
        let enabled = crate::capabilities::runtime::selection::for_profile(&self.pool, profile).await?;
        enabled.require_modules(&[DIRECTORY_MODULE])?;
        let directories = crate::modules::company_directory::sources()
            .map(|(directory, _)| directory)
            .filter(|directory| directory.provider_module().is_some_and(|module| enabled.contains(module)))
            .map(i32::from)
            .collect();
        Ok(Response::new(ListCompanySourcesResponse { directories }))
    }

    async fn search_companies(
        &self,
        request: Request<SearchCompaniesRequest>,
    ) -> Result<Response<SearchCompaniesResponse>, Status> {
        let directory = CompanyDirectory::parse(request.get_ref().directory)
            .map_err(Status::invalid_argument)?;
        let profile = &request.get_ref().profile_name;
        rbac::authorize(
            &self.pool,
            &request,
            &table_object(profile, DIRECTORY_TABLE),
            action::READ,
        )
        .await?;
        // Reading company_directory grants the registry caches it is filled from.
        self.enabled(profile, directory).await?;
        let input = request.into_inner();
        let mode = RegistryLookup::try_from(input.registry_lookup)
            .ok()
            .filter(|mode| *mode != RegistryLookup::Unspecified)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-b2104944ee7c")
            })?;
        let query = common::company_registry::validate_query(&input.query)
            .map_err(Status::invalid_argument)?;
        if query.chars().count() < 2 {
            return Ok(Response::new(SearchCompaniesResponse {
                suggestions: Vec::new(),
                registry_unavailable: false,
            }));
        }
        let search = CompanySearch::new(&self.pool, query).await?;
        if search.is_empty() {
            return Ok(Response::new(SearchCompaniesResponse {
                suggestions: Vec::new(),
                registry_unavailable: false,
            }));
        }
        if directory == CompanyDirectory::Cz {
            if !crate::modules::companies_cz::ready(&self.data).await? {
                return Err(crate::i18n::status(tonic::Code::Unavailable, "server-cz-register-not-ready"));
            }
            let suggestions = crate::modules::companies_cz::search(&self.data, &search).await?;
            return Ok(Response::new(SearchCompaniesResponse { suggestions, registry_unavailable: false }));
        }
        if directory == CompanyDirectory::Sk {
            // The local copy of RPO is complete once loaded, so there is no remote fallback to try.
            if !crate::modules::companies_sk::ready(&self.data).await? {
                return Err(crate::i18n::status(tonic::Code::Unavailable, "server-af0b8892dd35"));
            }
            let suggestions = crate::modules::companies_sk::search(&self.data, &search).await?;
            return Ok(Response::new(SearchCompaniesResponse {
                suggestions,
                registry_unavailable: false,
            }));
        }
        let mut sql = if directory == CompanyDirectory::Manual {
            let mut sql = QueryBuilder::new(
                "SELECT id::TEXT AS source_id, name, registration_number, country_code, address,
                        street, postal_code, city, vat_id, tax_id, legal_form, status, established_on, terminated_on,
                        headquarters_address, registration_authority, source
                 FROM company_directory WHERE schema_id = (SELECT id FROM schemas WHERE name = ",
            );
            sql.push_bind(&input.profile_name)
                .push(") AND COALESCE(source, 2) = ")
                .push_bind(CompanySource::Manual as i32)
                .push(" AND deleted = FALSE AND ");
            search.push_filter(&mut sql, "name_search", &["registration_number"]);
            sql.push(" ORDER BY ");
            search.push_rank(&mut sql, "name_search", &["registration_number"]);
            sql.push(", name, id LIMIT 20");
            sql
        } else {
            let mut sql = QueryBuilder::new(format!(
                "SELECT source_id, name, registration_number, country_code, address, street, postal_code, city, vat_id,
                        '' AS tax_id, legal_form, status, established_on, terminated_on, headquarters_address, registration_authority, source
                 FROM {} WHERE source = ANY(",
                scope_registry_table(directory).expect("validated registry scope"),
            ));
            sql.push_bind(scope_sources(directory)).push(") AND ");
            search.push_filter(&mut sql, "name_search", &["registration_number", "source_id"]);
            sql.push(" ORDER BY ");
            search.push_rank(&mut sql, "name_search", &["registration_number", "source_id"]);
            sql.push(", name, source, source_id LIMIT 20");
            sql
        };
        let rows = sql.build().fetch_all(&self.pool).await.map_err(db)?;
        let mut suggestions = rows
            .iter()
            .map(|row| {
                Ok(CompanySuggestion {
                    key: Some(CompanyKey {
                        source: row.try_get::<Option<i32>, _>("source").map_err(db)?.unwrap_or(CompanySource::Manual as i32),
                        id: row.try_get("source_id").map_err(db)?,
                    }),
                    details: Some(details(row)?),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let mut registry_unavailable = false;
        if mode == RegistryLookup::Fallback && directory != CompanyDirectory::Manual {
            let remote = match self.requests.try_acquire() {
                Ok(_permit) => self.registry.search(directory, query).await,
                Err(_) => Err("Company lookup is busy".into()),
            };
            match remote {
                Ok(remote) => {
                    suggestions = merge_suggestions(suggestions, remote.suggestions);
                    registry_unavailable = remote.registry_unavailable;
                }
                Err(error) => {
                    tracing::warn!("Company suggestion lookup failed: {error}");
                    registry_unavailable = true;
                }
            }
        }
        Ok(Response::new(SearchCompaniesResponse {
            suggestions: merge_suggestions(Vec::new(), suggestions),
            registry_unavailable,
        }))
    }

    type WatchCompanyUpdatesStream = tokio_stream::wrappers::ReceiverStream<Result<CompanyUpdateSummary, Status>>;

    async fn watch_company_updates(
        &self,
        request: Request<WatchCompanyUpdatesRequest>,
    ) -> Result<Response<Self::WatchCompanyUpdatesStream>, Status> {
        refresh::watch(self, request).await.map(Response::new)
    }

    async fn list_company_updates(
        &self,
        request: Request<ListCompanyUpdatesRequest>,
    ) -> Result<Response<ListCompanyUpdatesResponse>, Status> {
        refresh::list(self, request).await.map(Response::new)
    }

    async fn preview_company_update(
        &self,
        request: Request<PreviewCompanyUpdateRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::OwnerMovePreview>, Status> {
        refresh::preview(self, request).await.map(Response::new)
    }

    async fn apply_company_updates(
        &self,
        request: Request<ApplyCompanyUpdatesRequest>,
    ) -> Result<Response<ApplyCompanyUpdatesResponse>, Status> {
        refresh::apply(self, request).await.map(Response::new)
    }

    async fn select_company(
        &self,
        request: Request<SelectCompanyRequest>,
    ) -> Result<Response<SelectCompanyResponse>, Status> {
        let input = request.get_ref();
        let directory =
            CompanyDirectory::parse(input.directory).map_err(Status::invalid_argument)?;
        let key = input.key.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-8f7eac5cbfe8")
        })?;
        let source = validate_key(key).map_err(Status::invalid_argument)?;
        if !directory.allows(source) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-15759205f153",
            ));
        }
        rbac::authorize(
            &self.pool,
            &request,
            &table_object(&input.profile_name, DIRECTORY_TABLE),
            action::READ,
        )
        .await?;
        // Reading company_directory grants the registry caches it is filled from.
        self.enabled(&input.profile_name, directory).await?;
        // Compare again under lock after the provider request. A delayed response
        // must never roll a newer directory version back.
        let observed = sqlx::query(
            "SELECT d.* FROM company_directory d JOIN schemas s ON s.id = d.schema_id
             WHERE s.name = $1 AND d.source = $2 AND d.source_id = $3",
        ).bind(&input.profile_name).bind(source as i32).bind(&key.id)
            .fetch_optional(&self.pool).await.map_err(db)?;
        let previous = observed.as_ref().map(DirectoryRecord::read).transpose()?;
        let remote = match directory {
            CompanyDirectory::International => Some(self.detail(key).await?),
            CompanyDirectory::Cz | CompanyDirectory::Sk | CompanyDirectory::Manual => None,
            CompanyDirectory::Unspecified => unreachable!("scope validated at boundary"),
        };
        // ARES can change any field since the local suggestion was shown.
        let mut searched = None;
        let czech = if directory == CompanyDirectory::Cz {
            let local = crate::modules::companies_cz::detail(&self.data, &key.id)
                .await?
                .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-6b6e54318c85"))?;
            let cached = self.cached_detail(key)?;
            let (company, preview) = if let Some(record) = cached {
                let details = self.czech_details(local.clone(), record.details).await?;
                // Never overwrite a distinct directory version from a cached preview.
                if previous.as_ref().is_some_and(|saved| saved.missing || saved.details != details.0) {
                    self.czech_details(local, self.fresh_detail(key).await?.details).await?
                } else {
                    details
                }
            } else {
                self.czech_details(local, self.fresh_detail(key).await?.details).await?
            };
            searched = preview;
            Some(company)
        } else {
            None
        };
        // The register is in the data database, outside the transaction below; the company
        // is copied into company_directory, so nothing points back into the register.
        let slovak = if directory == CompanyDirectory::Sk {
            let rpo_id = key.id.parse::<i64>().map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-986a41607fba"))?;
            Some(
                crate::modules::companies_sk::refresh_details(&self.data, &[rpo_id])
                    .await?.into_iter().next()
                    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-6b6e54318c85"))?
                    .details.ok_or_else(|| crate::i18n::status(tonic::Code::Unavailable, "server-company-register-unavailable"))?,
            )
        } else {
            None
        };
        if let (Some(saved), Some(proposed)) = (&previous, &slovak)
            && loses_unverified_tax_id(&saved.details, proposed, companies_sk::tax_feeds_ready(&self.data).await?)
        {
            return Err(crate::i18n::status(tonic::Code::Unavailable, "server-company-register-unavailable"));
        }
        let selection = Selection {
            input,
            directory,
            key,
            source,
            actor: rbac::claims(&request)?.sub,
            previous,
            remote,
            national: slovak.or(czech),
            searched,
        };
        let response = write_transaction::retry(|| self.select_attempt(&selection)).await?;
        if !response.get_ref().preview_changed && source != CompanySource::Manual
            && let Some(saved) = &selection.previous
            && (saved.missing || response.get_ref().details.as_ref() != Some(&saved.details))
        {
            self.review_wake.notify_one();
        }
        Ok(response)
    }
}

/// A company to select, with what its register answered before the transaction.
struct Selection<'a> {
    input: &'a SelectCompanyRequest,
    directory: CompanyDirectory,
    key: &'a CompanyKey,
    source: CompanySource,
    actor: uuid::Uuid,
    previous: Option<DirectoryRecord>,
    remote: Option<RegistryRecord>,
    national: Option<CompanyDetails>,
    searched: Option<CompanyDetails>,
}

impl CompaniesService {
    async fn select_attempt(&self, selection: &Selection<'_>) -> Result<Response<SelectCompanyResponse>, Status> {
        let &Selection { input, directory, key, source, actor, ref previous, ref remote, ref national, ref searched } = selection;
        let mut tx = write_transaction::begin(&self.pool).await?;
        crate::capabilities::runtime::selection::for_profile_on(&mut tx, &input.profile_name)
            .await?
            .require_modules(&required_modules(directory))?;
        let schema_id: i64 = crate::catalog::repo::profiles::id_by_name(&mut *tx, &input.profile_name)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(db)?;
        let company = if let Some(record) = remote {
            record.details.clone()
        } else if let Some(company) = national {
            company.clone()
        } else {
            let row = sqlx::query!(
                r#"SELECT name, registration_number, country_code, address,
                    street, postal_code, city, vat_id, tax_id, legal_form, status,
                    established_on AS "established_on: jiff_sqlx::Date", terminated_on AS "terminated_on: jiff_sqlx::Date",
                    headquarters_address, registration_authority FROM company_directory
                WHERE id = $1 AND schema_id = $2 AND COALESCE(source, 2) = $3 AND deleted = FALSE FOR SHARE"#,
                key.id.parse::<i64>().map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-986a41607fba"))?,
                schema_id, CompanySource::Manual as i32)
                .fetch_optional(&mut *tx).await.map_err(db)?
                .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-6b6e54318c85"))?;
            CompanyDetails {
                name: row.name,
                registration_number: row.registration_number.unwrap_or_default(),
                country_code: row.country_code,
                address: row.address.unwrap_or_default(),
                street: row.street.unwrap_or_default(),
                postal_code: row.postal_code.unwrap_or_default(),
                city: row.city.unwrap_or_default(),
                vat_id: row.vat_id.unwrap_or_default(),
                tax_id: row.tax_id.unwrap_or_default(),
                legal_form: row.legal_form.unwrap_or_default(),
                status: row.status.unwrap_or_default(),
                established_on: date_text(row.established_on),
                terminated_on: date_text(row.terminated_on),
                headquarters_address: row.headquarters_address.unwrap_or_default(),
                registration_authority: row.registration_authority.unwrap_or_default(),
            }
        };
        // The DIČ comes only from ARES, never from the client, so confirming without it is enough.
        let confirmed = input.preview.as_ref() == Some(&company)
            || searched.as_ref().is_some_and(|searched| input.preview.as_ref() == Some(searched));
        if !confirmed {
            return Ok(Response::new(SelectCompanyResponse {
                id: 0,
                version: 0,
                details: Some(company),
                preview_changed: true,
            }));
        }
        if source == CompanySource::Manual {
            let version = sqlx::query_scalar::<_, i64>(
                "SELECT version FROM company_directory WHERE schema_id = $1 AND id = $2",
            ).bind(schema_id).bind(key.id.parse::<i64>().map_err(crate::error::internal)?)
                .fetch_one(&mut *tx).await.map_err(db)?;
            tx.commit().await.map_err(db)?;
            return Ok(Response::new(SelectCompanyResponse {
                version,
                id: key.id.parse::<i64>().map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-986a41607fba"))?,
                details: Some(company),
                preview_changed: false,
            }));
        }
        if let Some(record) = remote {
            let status = CompanyStatus::try_from(company.status)
                .map_err(|error| Status::invalid_argument(error.to_string()))? as i32;
            let established_on = date_param(&company.established_on)?;
            let terminated_on = date_param(&company.terminated_on)?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {} (source, source_id, name, registration_number, country_code, address, street, postal_code, city,
                    vat_id, legal_form, status, established_on, terminated_on, headquarters_address, registration_authority, payload)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
                 ON CONFLICT (source, source_id) DO UPDATE SET name = EXCLUDED.name, registration_number = EXCLUDED.registration_number,
                    country_code = EXCLUDED.country_code, address = EXCLUDED.address, street = EXCLUDED.street,
                    postal_code = EXCLUDED.postal_code, city = EXCLUDED.city, vat_id = EXCLUDED.vat_id,
                    legal_form = EXCLUDED.legal_form, status = EXCLUDED.status, established_on = EXCLUDED.established_on,
                    terminated_on = EXCLUDED.terminated_on, headquarters_address = EXCLUDED.headquarters_address,
                    registration_authority = EXCLUDED.registration_authority, payload = EXCLUDED.payload, fetched_at = now()",
                registry_table(source).expect("validated registry source"),
            ))).bind(source as i32).bind(&record.key.id).bind(&company.name).bind(&company.registration_number).bind(&company.country_code)
                .bind(&company.address).bind(&company.street).bind(&company.postal_code).bind(&company.city).bind(&company.vat_id)
                .bind(&company.legal_form).bind(status).bind(established_on).bind(terminated_on)
                .bind(&company.headquarters_address).bind(&company.registration_authority).bind(&record.payload)
                .execute(&mut *tx).await.map_err(db)?;
        }
        let (id, version) = store_company(
            &mut tx, &input.profile_name, schema_id, key, &company, previous.as_ref().map(|saved| saved.revision),
        ).await?;
        write_transaction::commit(tx, Some(actor)).await?;
        Ok(Response::new(SelectCompanyResponse {
            id, version,
            details: Some(company),
            preview_changed: false,
        }))
    }
}

enum MirrorEntry {
    Slovak(CompanyDetails),
    Czech(CompanyDetails, Option<String>),
    Unreadable,
}

struct DirectoryRecord {
    id: i64,
    revision: i64,
    key: CompanyKey,
    details: CompanyDetails,
    missing: bool,
}

impl DirectoryRecord {
    fn read(row: &sqlx::postgres::PgRow) -> Result<Self, Status> {
        Ok(Self {
            id: row.try_get("id").map_err(db)?,
            revision: row.try_get("row_revision").map_err(db)?,
            key: CompanyKey {
                source: row.try_get("source").map_err(db)?,
                id: row.try_get("source_id").map_err(db)?,
            },
            details: details(row)?,
            missing: row.try_get("registry_missing").map_err(db)?,
        })
    }
}

fn loses_unverified_tax_id(old: &CompanyDetails, new: &CompanyDetails, (tax, vat): (bool, bool)) -> bool {
    (!tax && !old.tax_id.is_empty() && new.tax_id.is_empty())
        || (!vat && !old.vat_id.is_empty() && new.vat_id.is_empty())
}

impl CompaniesService {
    pub(crate) fn start_reconciliation(&self, background: PgPool) -> tokio::task::JoinHandle<()> {
        let service = Self { pool: self.pool.on(background), ..self.clone() };
        tokio::spawn(async move {
            // A slow registry must never delay local reviews or their notifications.
            tokio::join!(service.run_directory_sync(), service.run_notifications());
        })
    }

    async fn run_directory_sync(&self) {
        loop {
            if let Err(error) = self.sync_directory().await {
                tracing::warn!(%error, "Company directory synchronization deferred");
            }
            tokio::select! {
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(300)) => {}
            }
        }
    }

    /// The only background consumer of the registry mirrors. This includes
    /// companies with no references and companies used solely by locked rows.
    pub async fn sync_directory(&self) -> Result<(), Status> {
        let directories: Vec<(i64, i64, String)> = sqlx::query_as(
            "SELECT d.id, s.id, s.name FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
             WHERE d.canonical_table_name = $1 AND NOT d.deleted",
        ).bind(DIRECTORY_TABLE).fetch_all(&self.pool).await.map_err(db)?;
        for (table, schema, profile) in directories {
            let modules = crate::capabilities::for_table(&self.pool, table).await?;
            for (module, source) in [
                (companies_sk::MODULE, CompanySource::SlovakRpo),
                (companies_cz::MODULE, CompanySource::CzechAres),
            ] {
                if modules.contains(module)
                    && let Err(error) = self.sync_source(&profile, schema, source).await
                {
                    tracing::warn!(%error, %profile, ?source, "Company source sync deferred");
                }
            }
        }
        Ok(())
    }

    async fn sync_source(&self, profile: &str, schema: i64, source: CompanySource) -> Result<(), Status> {
        let mut after = 0;
        loop {
            let rows = sqlx::query(
                "SELECT * FROM company_directory WHERE schema_id = $1 AND source = $2
                 AND id > $3 AND NOT deleted ORDER BY id LIMIT 1000",
            ).bind(schema).bind(source as i32).bind(after).fetch_all(&self.pool).await.map_err(db)?;
            let records = rows.iter().map(DirectoryRecord::read).collect::<Result<Vec<_>, _>>()?;
            let Some(last) = records.last() else { break };
            after = last.id;
            let mut found = HashMap::new();
            let mut tax_feeds = (false, false);
            match source {
                CompanySource::SlovakRpo => {
                    if !companies_sk::ready(&self.data).await? { break }
                    tax_feeds = companies_sk::tax_feeds_ready(&self.data).await.unwrap_or_default();
                    let ids = records.iter().map(|r| r.key.id.parse::<i64>())
                        .collect::<Result<Vec<_>, _>>().map_err(crate::error::internal)?;
                    for item in companies_sk::refresh_details(&self.data, &ids).await? {
                        if let Some(key) = item.key {
                            found.insert(key.id, item.details.map_or(MirrorEntry::Unreadable, MirrorEntry::Slovak));
                        }
                    }
                }
                CompanySource::CzechAres => {
                    if !companies_cz::ready(&self.data).await? { break }
                    let ids = records.iter().map(|r| r.key.id.clone()).collect::<Vec<_>>();
                    for (company, vat) in companies_cz::refresh_details(&self.data, &ids).await? {
                        found.insert(company.registration_number.clone(), MirrorEntry::Czech(company, vat));
                    }
                }
                _ => return Err(crate::error::internal("Unexpected company mirror")),
            }
            let mut changed = false;
            for record in &records {
                let Some(entry) = found.remove(&record.key.id) else {
                    if !record.missing {
                        write_transaction::retry(|| async {
                            let mut tx = write_transaction::begin(&self.pool).await?;
                            sqlx::query(
                                "UPDATE company_directory SET registry_missing = TRUE
                                 WHERE schema_id = $1 AND id = $2 AND row_revision = $3 AND NOT deleted",
                            ).bind(schema).bind(record.id).bind(record.revision).execute(&mut *tx).await.map_err(db)?;
                            write_transaction::commit(tx, None).await
                        }).await?;
                        changed = true;
                    }
                    continue;
                };
                let company = match entry {
                    MirrorEntry::Unreadable => continue,
                    MirrorEntry::Slovak(company) => {
                        if loses_unverified_tax_id(&record.details, &company, tax_feeds) { continue }
                        company
                    }
                    MirrorEntry::Czech(mut company, vat) => {
                        company.vat_id = vat.unwrap_or_else(|| record.details.vat_id.clone());
                        // The mirror can lag behind a more recent selection.
                        if company == record.details {
                            company
                        } else {
                            let Ok(verified) = self.fresh_detail(&record.key).await else { continue };
                            self.czech_details(company, verified.details).await?.0
                        }
                    }
                };
                if company == record.details && !record.missing { continue }
                // A result that cannot follow this company must not stop the others.
                if let Err(error) = write_transaction::retry(|| async {
                    let mut tx = write_transaction::begin(&self.pool).await?;
                    store_company(
                        &mut tx, profile, schema, &record.key, &company, Some(record.revision),
                    ).await?;
                    write_transaction::commit(tx, None).await
                }).await {
                    tracing::warn!(company_id = record.id, %error, "Company synchronization deferred");
                    continue;
                }
                changed = true;
            }
            if changed { self.review_wake.notify_one() }
            if records.len() < 1000 { break }
        }
        Ok(())
    }
}

/// A reviewed register selection may insert a company in the caller's row
/// transaction. A concurrent selection never replaces the existing facts.
pub(crate) async fn insert_registered(
    connection: &mut sqlx::PgConnection,
    schema_id: i64,
    key: &CompanyKey,
    company: &CompanyDetails,
) -> Result<Option<i64>, Status> {
    let source = validate_key(key).map_err(Status::invalid_argument)?;
    let status = CompanyStatus::try_from(company.status)
        .map_err(|error| Status::invalid_argument(error.to_string()))? as i32;
    let established_on = date_param(&company.established_on)?;
    let terminated_on = date_param(&company.terminated_on)?;
    sqlx::query_scalar(
        "INSERT INTO company_directory (schema_id, source, source_id, name, registration_number, country_code, address, street, postal_code,
            city, vat_id, tax_id, legal_form, status, established_on, terminated_on, headquarters_address, registration_authority)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
         ON CONFLICT (schema_id, source, source_id) WHERE source <> 2 DO NOTHING RETURNING id",
    ).bind(schema_id).bind(source as i32).bind(&key.id).bind(&company.name).bind(&company.registration_number)
        .bind(&company.country_code).bind(&company.address).bind(&company.street).bind(&company.postal_code).bind(&company.city)
        .bind(&company.vat_id).bind(&company.tax_id).bind(&company.legal_form).bind(status).bind(&established_on).bind(&terminated_on)
        .bind(&company.headquarters_address).bind(&company.registration_authority).fetch_optional(connection).await.map_err(db)
}

async fn store_company(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile: &str,
    schema_id: i64,
    key: &CompanyKey,
    company: &CompanyDetails,
    observed_revision: Option<i64>,
) -> Result<(i64, i64), Status> {
    use crate::catalog::shared::{table_resolution::resolve_visible_table, table_source};
    use crate::tables_data::{operations::row_versioning, row_locks};

    let source = validate_key(key).map_err(Status::invalid_argument)?;
    if observed_revision.is_none()
        && let Some(id) = insert_registered(tx, schema_id, key, company).await?
    {
        return Ok((id, 1));
    }
    let row = sqlx::query(
        "SELECT * FROM company_directory
         WHERE schema_id = $1 AND source = $2 AND source_id = $3 AND NOT deleted FOR UPDATE",
    ).bind(schema_id).bind(source as i32).bind(&key.id)
        .fetch_one(&mut **tx).await.map_err(db)?;
    let current = DirectoryRecord::read(&row)?;
    let id = current.id;
    let version = row.try_get("version").map_err(db)?;
    if current.details == *company && !current.missing {
        return Ok((id, version));
    }
    if observed_revision != Some(current.revision) {
        return Err(crate::modules::stale_change(Status::aborted("The company changed during verification")));
    }
    if current.details == *company {
        sqlx::query("UPDATE company_directory SET registry_missing = FALSE WHERE schema_id = $1 AND id = $2")
            .bind(schema_id).bind(id).execute(&mut **tx).await.map_err(db)?;
        return Ok((id, version));
    }
    let status = CompanyStatus::try_from(company.status)
        .map_err(|error| Status::invalid_argument(error.to_string()))? as i32;
    let established_on = date_param(&company.established_on)?;
    let terminated_on = date_param(&company.terminated_on)?;
    let target = resolve_visible_table(&mut **tx, profile, DIRECTORY_TABLE).await?;
    if target.schema_id != schema_id {
        return Err(crate::modules::stale_change(Status::aborted("The company directory changed")));
    }
    let table = target.table_definition_id;
    let storage = table_source::load(&mut **tx, table).await?;
    let fields = [
        "name", "registration_number", "country_code", "address", "street", "postal_code", "city",
        "vat_id", "tax_id", "legal_form", "status", "established_on", "terminated_on",
        "headquarters_address", "registration_authority",
    ].map(str::to_owned);
    row_locks::guard_row_mutation(
        tx, schema_id, table, id, &fields, row_locks::RowMutationKind::Update,
    ).await?;
    // The provider owns these facts. Always preserve the preceding state,
    // even for two changes in one day and even without a current reference.
    let saved = row_versioning::save_row_version_in_tx(tx, &target, &storage, id, uuid::Uuid::nil()).await?;
    sqlx::query(
        "UPDATE company_directory SET name = $3, registration_number = $4, country_code = $5,
             address = $6, street = $7, postal_code = $8, city = $9, vat_id = $10, tax_id = $11,
             legal_form = $12, status = $13, established_on = $14, terminated_on = $15,
             headquarters_address = $16, registration_authority = $17, registry_missing = FALSE
         WHERE schema_id = $1 AND id = $2",
    ).bind(schema_id).bind(id).bind(&company.name).bind(&company.registration_number).bind(&company.country_code)
        .bind(&company.address).bind(&company.street).bind(&company.postal_code).bind(&company.city)
        .bind(&company.vat_id).bind(&company.tax_id).bind(&company.legal_form).bind(status)
        .bind(established_on).bind(terminated_on).bind(&company.headquarters_address)
        .bind(&company.registration_authority).execute(&mut **tx).await.map_err(db)?;
    Ok((id, saved.current_version))
}

fn required_modules(directory: CompanyDirectory) -> [&'static str; 2] {
    [DIRECTORY_MODULE, directory.provider_module().expect("scope validated at boundary")]
}

fn scope_registry_table(directory: CompanyDirectory) -> Option<&'static str> {
    match directory {
        CompanyDirectory::International => registry_table(CompanySource::Gleif),
        CompanyDirectory::Cz | CompanyDirectory::Sk | CompanyDirectory::Manual => None,
        CompanyDirectory::Unspecified => unreachable!("scope validated at boundary"),
    }
}

fn scope_sources(directory: CompanyDirectory) -> Vec<i32> {
    match directory {
        CompanyDirectory::Sk => vec![CompanySource::SlovakRpo as i32],
        CompanyDirectory::Cz => vec![CompanySource::CzechAres as i32],
        CompanyDirectory::International => vec![CompanySource::Gleif as i32],
        CompanyDirectory::Manual => vec![CompanySource::Manual as i32],
        CompanyDirectory::Unspecified => unreachable!("scope validated at boundary"),
    }
}

fn details(row: &sqlx::postgres::PgRow) -> Result<CompanyDetails, Status> {
    Ok(CompanyDetails {
        name: row.try_get("name").map_err(db)?,
        registration_number: row.try_get::<Option<String>, _>("registration_number").map_err(db)?.unwrap_or_default(),
        country_code: row.try_get("country_code").map_err(db)?,
        address: row.try_get::<Option<String>, _>("address").map_err(db)?.unwrap_or_default(),
        street: row.try_get::<Option<String>, _>("street").map_err(db)?.unwrap_or_default(),
        postal_code: row.try_get::<Option<String>, _>("postal_code").map_err(db)?.unwrap_or_default(),
        city: row.try_get::<Option<String>, _>("city").map_err(db)?.unwrap_or_default(),
        vat_id: row.try_get::<Option<String>, _>("vat_id").map_err(db)?.unwrap_or_default(),
        tax_id: row.try_get::<Option<String>, _>("tax_id").map_err(db)?.unwrap_or_default(),
        legal_form: row.try_get::<Option<String>, _>("legal_form").map_err(db)?.unwrap_or_default(),
        status: row.try_get::<Option<i32>, _>("status").map_err(db)?.unwrap_or_default(),
        established_on: date_text(row.try_get("established_on").map_err(db)?),
        terminated_on: date_text(row.try_get("terminated_on").map_err(db)?),
        headquarters_address: row.try_get::<Option<String>, _>("headquarters_address").map_err(db)?.unwrap_or_default(),
        registration_authority: row.try_get::<Option<String>, _>("registration_authority").map_err(db)?.unwrap_or_default(),
    })
}

fn date_text(date: Option<jiff_sqlx::Date>) -> String {
    date.map(|date| date.to_jiff().to_string()).unwrap_or_default()
}

fn date_param(text: &str) -> Result<Option<jiff_sqlx::Date>, Status> {
    if text.is_empty() {
        return Ok(None);
    }
    text.parse::<jiff::civil::Date>()
        .map(|date| Some(date.to_sqlx()))
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(error.to_string())
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
