use super::*;
use sha2::{Digest, Sha256};
use tokio_stream::wrappers::ReceiverStream;

#[derive(Clone)]
pub(crate) struct Pending {
    target: CompanyLinkTarget,
    count: u64,
    fingerprint: String,
}

impl CompaniesService {
    pub(in crate::modules::companies::grpc) async fn run_notifications(&self) {
        loop {
            if let Err(error) = self.reconcile().await {
                tracing::warn!(%error, "Company reconciliation failed");
            }
            // Also catch new links, restores and writes by another server.
            tokio::select! {
                _ = self.review_wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(300)) => {}
            }
        }
    }

    /// Build a replacement from the physical owners, so a global table is scanned only once.
    pub async fn reconcile(&self) -> Result<(), Status> {
        let step = self.pool.setup_pause.step().await;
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
        drop(step);
        let previous = self.pending.borrow().clone();
        let mut pending = Vec::new();
        for (profile_name, table_name, link_column) in targets {
            let _step = self.pool.setup_pause.step().await;
            let target = CompanyLinkTarget {
                profile_name,
                table_name,
                link_column,
            };
            let prior = previous.iter().find(|group| group.target == target);
            match self.scan_target(&target).await {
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

    async fn scan_target(&self, target: &CompanyLinkTarget) -> Result<Option<Pending>, Status> {
        let mut tx = self.pool.begin().await.map_err(db)?;
        let link = resolve(&mut tx, target).await?;
        tx.commit().await.map_err(db)?;
        let mut after = 0;
        let mut count = 0;
        let mut fingerprint = Sha256::new();
        loop {
            let mut connection = self.pool.acquire().await.map_err(db)?;
            let page = offers(&mut connection, &link, after, 1000, None).await?;
            let Some(last) = page.last() else { break };
            after = last.proposal.row_id;
            count += page.len() as u64;
            fingerprint.update(serde_json::to_vec(&page).map_err(crate::error::internal)?);
            if page.len() < 1000 { break }
        }
        if count == 0 { return Ok(None) }
        Ok(Some(Pending {
            target: target.clone(),
            count,
            fingerprint: format!("{:x}", fingerprint.finalize()),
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
            count: group.count,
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
