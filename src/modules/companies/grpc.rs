use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::company_registry::{RegistryClient, RegistryRecord, merge_suggestions, validate_key};
use common::proto::komp_ac::companies::{companies_server::Companies, *};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use tonic::{Request, Response, Status};

use crate::auth::rbac::{
    self,
    objects::{action, table_object},
};

#[derive(Clone)]
pub struct CompaniesService {
    pool: PgPool,
    registry: RegistryClient,
    recent: Arc<Mutex<VecDeque<(Instant, RegistryRecord)>>>,
    requests: Arc<tokio::sync::Semaphore>,
}

impl CompaniesService {
    pub fn new(pool: PgPool) -> Result<Self, Status> {
        Ok(Self {
            pool,
            registry: RegistryClient::new(Duration::from_secs(6)).map_err(Status::internal)?,
            recent: Arc::new(Mutex::new(VecDeque::new())),
            requests: Arc::new(tokio::sync::Semaphore::new(8)),
        })
    }

    async fn enabled(&self, profile: &str, directory: CompanyDirectory) -> Result<(), Status> {
        crate::capabilities::runtime::selection::for_profile(&self.pool, profile)
            .await?
            .require_modules(&[directory.module()])
    }

    async fn detail(&self, key: &CompanyKey) -> Result<RegistryRecord, Status> {
        {
            let recent = self
                .recent
                .lock()
                .map_err(|_| crate::i18n::status(tonic::Code::Internal, "server-87bf7b6968b3"))?;
            if let Some((_, record)) = recent.iter().find(|(time, record)| {
                record.key == *key && time.elapsed() < Duration::from_secs(120)
            }) {
                return Ok(record.clone());
            }
        }
        let _permit = self.requests.try_acquire().map_err(|_| {
            crate::i18n::status(tonic::Code::ResourceExhausted, "server-4e34b4dc6267")
        })?;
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
            &table_object(profile, directory.selections_table()),
            action::READ,
        )
        .await?;
        rbac::authorize(
            &self.pool,
            &request,
            &table_object(profile, directory.manual_table()),
            action::READ,
        )
        .await?;
        rbac::authorize(
            &self.pool,
            &request,
            &table_object("global", directory.registry_table()),
            action::READ,
        )
        .await?;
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
        let pattern = format!(
            "%{}%",
            query
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_")
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT id::TEXT AS source_id, name, COALESCE(registration_number, '') AS registration_number, country_code,
                    COALESCE(address, '') AS address, $3::INTEGER AS source
             FROM {manual} WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)
               AND deleted = FALSE AND (name ILIKE $2 OR registration_number ILIKE $2)
             UNION ALL
             SELECT source_id, name, registration_number, country_code, address, source
             FROM {registry} WHERE name ILIKE $2 OR registration_number ILIKE $2 OR source_id ILIKE $2
             ORDER BY name, source, source_id LIMIT 20",
            manual = directory.manual_table(), registry = directory.registry_table(),
        )))
        .bind(&input.profile_name)
        .bind(pattern)
        .bind(CompanySource::Manual as i32)
        .fetch_all(&self.pool)
        .await
        .map_err(db)?;
        let mut suggestions = rows
            .iter()
            .map(|row| {
                Ok(CompanySuggestion {
                    key: Some(CompanyKey {
                        source: row.try_get("source").map_err(db)?,
                        id: row.try_get("source_id").map_err(db)?,
                    }),
                    details: Some(details(row)?),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let mut registry_unavailable = false;
        if mode == RegistryLookup::Fallback {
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
            &table_object(&input.profile_name, directory.selections_table()),
            action::READ,
        )
        .await?;
        let source_object = match source {
            CompanySource::Manual => table_object(&input.profile_name, directory.manual_table()),
            CompanySource::SlovakRpo | CompanySource::CzechAres | CompanySource::Gleif => {
                table_object("global", directory.registry_table())
            }
            CompanySource::Unspecified => unreachable!(),
        };
        rbac::authorize(&self.pool, &request, &source_object, action::READ).await?;
        self.enabled(&input.profile_name, directory).await?;
        let remote = if source != CompanySource::Manual {
            Some(self.detail(key).await?)
        } else {
            None
        };
        let mut tx = self.pool.begin().await.map_err(db)?;
        crate::capabilities::runtime::selection::for_profile_on(&mut tx, &input.profile_name)
            .await?
            .require_modules(&[directory.module()])?;
        let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(&input.profile_name)
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
        let company = if let Some(record) = &remote {
            record.details.clone()
        } else {
            let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT name, COALESCE(registration_number, '') AS registration_number, country_code,
                    COALESCE(address, '') AS address FROM {}
                WHERE id = $1 AND schema_id = $2 AND deleted = FALSE FOR SHARE", directory.manual_table())))
                .bind(key.id.parse::<i64>().map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-986a41607fba"))?).bind(schema_id).fetch_optional(&mut *tx).await.map_err(db)?
                .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-6b6e54318c85"))?;
            details(&row)?
        };
        if input.preview.as_ref() != Some(&company) {
            return Ok(Response::new(SelectCompanyResponse {
                id: 0,
                details: Some(company),
                preview_changed: true,
            }));
        }
        if let Some(record) = remote {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {} (source, source_id, name, registration_number, country_code, address, payload)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (source, source_id) DO UPDATE SET name = EXCLUDED.name, registration_number = EXCLUDED.registration_number,
                    country_code = EXCLUDED.country_code, address = EXCLUDED.address, payload = EXCLUDED.payload, fetched_at = now()",
                directory.registry_table(),
            ))).bind(source as i32).bind(&record.key.id).bind(&company.name).bind(&company.registration_number).bind(&company.country_code)
                .bind(&company.address).bind(record.payload).execute(&mut *tx).await.map_err(db)?;
        }
        let hash = format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&[
                    &company.name,
                    &company.registration_number,
                    &company.country_code,
                    &company.address,
                ])
                .map_err(crate::error::internal)?
            )
        );
        let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {} (schema_id, source, source_id, name, registration_number, country_code, address, content_hash)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (schema_id, source, source_id, content_hash) DO UPDATE SET content_hash = EXCLUDED.content_hash RETURNING id",
            directory.selections_table(),
        ))).bind(schema_id).bind(source as i32).bind(&key.id).bind(&company.name).bind(&company.registration_number)
            .bind(&company.country_code).bind(&company.address).bind(hash).fetch_one(&mut *tx).await.map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(Response::new(SelectCompanyResponse {
            id,
            details: Some(company),
            preview_changed: false,
        }))
    }
}

fn details(row: &sqlx::postgres::PgRow) -> Result<CompanyDetails, Status> {
    Ok(CompanyDetails {
        name: row.try_get("name").map_err(db)?,
        registration_number: row.try_get("registration_number").map_err(db)?,
        country_code: row.try_get("country_code").map_err(db)?,
        address: row.try_get("address").map_err(db)?,
    })
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(error.to_string())
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
