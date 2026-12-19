use super::*;
use tokio_stream::wrappers::ReceiverStream;

#[derive(Clone)]
pub(crate) struct Pending {
    pub(super) target: CompanyLinkTarget,
    pub(super) ids: Vec<i64>,
    fingerprint: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Availability {
    Present,
    Missing,
}

impl CompaniesService {
    // Sync the directory independently of the records that use it. Even an
    // unreferenced company, or one used only on sealed rows, keeps its history.
    async fn sync_directory(&self) -> Result<HashMap<i64, Availability>, Status> {
        let directories: Vec<(i64, i64, String)> = sqlx::query_as(
            "SELECT d.id, s.id, s.name FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
             WHERE d.canonical_table_name = $1 AND NOT d.deleted",
        ).bind(DIRECTORY_TABLE).fetch_all(&self.pool).await.map_err(db)?;
        let mut available = HashMap::new();
        for (table, schema, profile) in directories {
            let modules = crate::capabilities::for_table(&self.pool, table).await?;
            let mut sources = Vec::new();
            if modules.contains(companies_sk::MODULE) {
                sources.push(CompanySource::SlovakRpo as i32);
            }
            if modules.contains(companies_cz::MODULE) {
                sources.push(CompanySource::CzechAres as i32);
            }
            if sources.is_empty() { continue }
            let mut after = 0;
            loop {
                let rows = sqlx::query(
                    "SELECT * FROM company_directory WHERE schema_id = $1 AND source = ANY($2)
                     AND id > $3 AND NOT deleted ORDER BY id LIMIT 1000",
                ).bind(schema).bind(&sources).bind(after).fetch_all(&self.pool).await.map_err(db)?;
                let mut companies = Vec::with_capacity(rows.len());
                for row in &rows {
                    after = row.try_get::<i64, _>("id").map_err(db)?;
                    let version = row.try_get("version").map_err(db)?;
                    let hash: String = row.try_get("content_hash").map_err(db)?;
                    companies.push(Saved {
                        id: after, revision: row.try_get("row_revision").map_err(db)?,
                        company_id: after, accepted: version, latest: version, latest_hash: hash.clone(),
                        key: CompanyKey {
                            source: row.try_get("source").map_err(db)?,
                            id: row.try_get("source_id").map_err(db)?,
                        },
                        hash, refused: false, current: details(row)?,
                    });
                }
                let registry = latest(self, &companies, LookupMode::Background).await?;
                for row in &companies {
                    let mut company = match registry.lookup(row) {
                        Some(Lookup::Found(company)) => company.clone(),
                        Some(Lookup::WithoutVat(company)) => {
                            let mut company = company.clone();
                            company.vat_id.clone_from(&row.current.vat_id);
                            company
                        }
                        Some(Lookup::Missing) => {
                            available.insert(row.id, Availability::Missing);
                            continue;
                        }
                        _ => continue,
                    };
                    if content_hash(&company)? != row.hash {
                        // The Czech mirror can lag behind a more recent selection.
                        if row.key.source() == CompanySource::CzechAres {
                            let Ok(Lookup::Found(verified)) = czech(self, &row.key).await else { continue };
                            company = verified;
                        }
                        let mut tx = self.pool.begin().await.map_err(db)?;
                        if let Err(error) = store_company(
                            &mut tx, &profile, schema, &row.key, &company, Some(row.latest),
                        ).await {
                            tracing::warn!(company_id = row.id, %error, "Company synchronization deferred");
                            continue;
                        }
                        tx.commit().await.map_err(db)?;
                    }
                    available.insert(row.id, Availability::Present);
                }
                if rows.len() < 1000 { break }
            }
        }
        Ok(available)
    }

    pub(crate) fn start_reconciliation(&self) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move {
            loop {
                if let Err(error) = service.reconcile().await {
                    tracing::warn!(%error, "Company reconciliation failed");
                }
                // Also catch new links, restores and syncs run by another server sharing the data database.
                tokio::select! {
                    _ = service.wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(300)) => {}
                }
            }
        })
    }

    /// Build a replacement from the physical owners, so a global table is scanned only once.
    pub async fn reconcile(&self) -> Result<(), Status> {
        let targets = sqlx::query_as::<_, (String, String, String)>(
            "SELECT owner.name, source.table_name, c.display_name
             FROM table_definition_links l
             JOIN table_definitions directory ON directory.id = l.linked_table_id
             JOIN table_definitions source ON source.id = l.source_table_id
             JOIN schemas owner ON owner.id = source.schema_id
             JOIN table_definition_columns c ON c.id = l.column_id
             WHERE directory.canonical_table_name = $1 AND NOT directory.deleted AND NOT source.deleted
               AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = c.id)
             ORDER BY l.column_id"
        ).bind(DIRECTORY_TABLE).fetch_all(&self.pool).await.map_err(db)?;
        let previous = self.pending.borrow().clone();
        let mut pending = Vec::new();
        let available = self.sync_directory().await?;
        for (profile_name, table_name, link_column) in targets {
            let target = CompanyLinkTarget {
                profile_name,
                table_name,
                link_column,
            };
            let prior = previous.iter().find(|group| group.target == target);
            match self.scan_target(&target, prior, &available).await {
                Ok(Some(group)) => pending.push(group),
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(?target, %error, "Company link reconciliation failed");
                    pending.extend(prior.cloned());
                }
            }
        }
        self.pending.send_replace(Arc::new(pending));
        Ok(())
    }

    async fn scan_target(
        &self,
        target: &CompanyLinkTarget,
        prior: Option<&Pending>,
        available: &HashMap<i64, Availability>,
    ) -> Result<Option<Pending>, Status> {
        let mut tx = self.pool.begin().await.map_err(db)?;
        let link = resolve(&mut tx, target).await?;
        tx.commit().await.map_err(db)?;
        if link.sources.is_empty() {
            return Ok(None);
        }
        let mut after = 0;
        let mut changes = Vec::new();
        loop {
            let rows = {
                let mut connection = self.pool.acquire().await.map_err(db)?;
                read_page(&mut connection, &link, after, None, 1000).await?
            };
            let Some(last) = rows.last() else { break };
            after = last.id;
            for row in &rows {
                let state = available.get(&row.company_id);
                let changed = match state {
                    Some(Availability::Present) => !row.refused && row.hash != row.latest_hash,
                    Some(Availability::Missing) => true,
                    None => !row.refused && prior.is_some_and(|group| group.ids.binary_search(&row.id).is_ok()),
                };
                if changed {
                    changes.push((row.id, row.company_id, row.accepted, row.latest, row.revision,
                        state == Some(&Availability::Missing)));
                }
            }
            if rows.len() < 1000 {
                break;
            }
        }
        if changes.is_empty() {
            return Ok(None);
        }
        let fingerprint = crate::digest::sha256_hex(
            &serde_json::to_vec(&changes).map_err(crate::error::internal)?,
        );
        Ok(Some(Pending {
            target: target.clone(),
            ids: changes.into_iter().map(|change| change.0).collect(),
            fingerprint,
        }))
    }
}

async fn visible(
    pool: &PgPool,
    request: &Request<WatchCompanyUpdatesRequest>,
    groups: &[Pending],
) -> Result<CompanyUpdateSummary, Status> {
    let role = rbac::role_of(pool, request).await?;
    let mut summary = CompanyUpdateSummary::default();
    for group in groups {
        let target = &group.target;
        let profile = &target.profile_name;
        if !rbac::enforce(&role, &table_object(profile, DIRECTORY_TABLE), action::READ)
            .map_err(crate::error::internal)?
        {
            continue;
        }
        if rbac::authorize_table_for_role(pool, &role, profile, &target.table_name, action::READ)
            .await
            .is_err()
            || rbac::authorize_table_for_role(
                pool,
                &role,
                profile,
                &target.table_name,
                action::UPDATE,
            )
            .await
            .is_err()
        {
            continue;
        }
        summary.groups.push(CompanyUpdateGroup {
            target: Some(target.clone()),
            count: group.ids.len() as u64,
            fingerprint: group.fingerprint.clone(),
        });
    }
    Ok(summary)
}

pub(crate) async fn watch(
    service: &CompaniesService,
    mut request: Request<WatchCompanyUpdatesRequest>,
) -> Result<ReceiverStream<Result<CompanyUpdateSummary, Status>>, Status> {
    let pool = service.pool.pool().clone();
    let mut changes = service.pending.subscribe();
    let initial = changes.borrow_and_update().clone();
    let mut previous = visible(&pool, &request, &initial).await?;
    let (sender, receiver) = tokio::sync::mpsc::channel(2);
    sender
        .try_send(Ok(previous.clone()))
        .map_err(crate::error::internal)?;
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = sender.closed() => break,
                changed = changes.changed() => if changed.is_err() { break },
            }
            // The auth layer checked the opening request. Recheck before each subsequent delivery.
            if let Err(error) = crate::auth::middleware::authenticate(&pool, &mut request).await {
                let _ = sender.send(Err(error)).await;
                break;
            }
            let pending = changes.borrow_and_update().clone();
            let next = match visible(&pool, &request, &pending).await {
                Ok(summary) => summary,
                Err(error) => {
                    let _ = sender.send(Err(error)).await;
                    break;
                }
            };
            if next != previous {
                if sender.send(Ok(next.clone())).await.is_err() {
                    break;
                }
                previous = next;
            }
        }
    });
    Ok(ReceiverStream::new(receiver))
}
