use super::*;
use tokio_stream::wrappers::ReceiverStream;

#[derive(Clone)]
pub(crate) struct Pending {
    pub(super) target: CompanyLinkTarget,
    pub(super) ids: Vec<i64>,
    fingerprint: String,
}

impl CompaniesService {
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
        let mut hashes = HashMap::new();
        for (profile_name, table_name, link_column) in targets {
            let target = CompanyLinkTarget {
                profile_name,
                table_name,
                link_column,
            };
            let prior = previous.iter().find(|group| group.target == target);
            match self.scan_target(&target, prior, &mut hashes).await {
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
        hashes: &mut HashMap<(CompanyKey, String, String), Option<String>>,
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
            let unknown = rows
                .iter()
                .filter(|r| !hashes.contains_key(&identity(r)))
                .cloned()
                .collect::<Vec<_>>();
            let registry = latest(self, &unknown, LookupMode::Background).await?;
            for row in unknown {
                let key = identity(&row);
                if hashes.contains_key(&key) {
                    continue;
                }
                let hash = match registry.lookup(&row) {
                    Some(Lookup::Found(company)) => Some(content_hash(company)?),
                    Some(Lookup::WithoutVat(company)) => {
                        // The full Czech export cannot tell us whether DIČ changed.
                        let mut company = company.clone();
                        company.vat_id = row.current.vat_id;
                        Some(content_hash(&company)?)
                    }
                    Some(Lookup::Missing) => None,
                    _ => continue,
                };
                hashes.insert(key, hash);
            }
            for row in &rows {
                let hash = hashes.get(&identity(row));
                let changed = match hash {
                    Some(value) => value.as_ref() != Some(&row.hash),
                    // A feed outage cannot establish that a previous difference disappeared.
                    None => prior.is_some_and(|group| group.ids.binary_search(&row.id).is_ok()),
                };
                if changed {
                    changes.push((row.id, row.snapshot, row.revision, hash.cloned()));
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

// Include the saved identifiers because missing tax feeds are handled per snapshot.
fn identity(row: &Saved) -> (CompanyKey, String, String) {
    (
        row.key.clone(),
        row.current.vat_id.clone(),
        row.current.tax_id.clone(),
    )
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
