use super::*;
use crate::{
    auth::rbac,
    db::DatabaseContext,
    search::IndexCommand,
    tables_data::{operations::row_batch::RowBatch, write_transaction},
};
use tokio::sync::mpsc;
use tonic::{Request, Response};
#[derive(Debug)]
pub struct Service {
    pub db: DatabaseContext,
    pub indexer: mpsc::Sender<IndexCommand>,
}
pub(super) async fn enabled(c: &mut sqlx::PgConnection, p: &str) -> Result<i64> {
    if p == "global"
        || !crate::capabilities::for_profile_on(&mut *c, p)
            .await?
            .contains(ID)
    {
        return Err(invalid());
    }
    crate::catalog::shared::table_resolution::require_data_scope(c, p).await
}
impl Service {
    async fn writer<T>(&self, r: &Request<T>) -> Result<Writer> {
        let actor = rbac::claims(r)?.sub;
        let prefs = crate::tables_data::grpc::load_user_table_preferences(&self.db, actor).await?;
        Ok(Writer {
            actor,
            timezone: prefs.timezone,
            country: Some(prefs.phone_country),
        })
    }
    pub(super) async fn batch(&self) -> Result<RowBatch<'_>> {
        RowBatch::begin(
            &self.db,
            &self.indexer,
            crate::capabilities::RowOptions::new(Default::default(), vec![]),
        )
        .await
    }
}
#[tonic::async_trait]
impl api::workflow_server::Workflow for Service {
    async fn settings(&self, r: Request<api::Profile>) -> Result<Response<api::SettingsReply>> {
        let role = rbac::role_of(&self.db, &r).await?;
        let mut c = self.db.acquire().await.map_err(crate::error::database)?;
        let id = enabled(&mut c, &r.get_ref().profile).await?;
        let saved = blueprint::capture(&mut c, id, Mode::Resolve).await?;
        let installed = saved.as_ref().is_some_and(|s| s.confirmed);
        let catalog = Catalog::load(&mut c, &r.get_ref().profile).await?;
        let mut reply = api::SettingsReply {
            installed,
            ..Default::default()
        };
        if role != rbac::SUPERADMIN {
            if let Some(s) = &saved {
                rbac::authorize_catalogue_on(
                    &mut c, &role, need(&s.orders)?.id, rbac::action::READ,
                ).await?;
            }
            reply.settings = saved;
            return Ok(Response::new(reply));
        }
        let mut s = saved
            .clone()
            .or_else(|| setup::preset(&catalog))
            .ok_or_else(invalid)?;
        reply.chart = accounts::chart(&catalog, &mut c, &role).await?;
        if saved.is_none() {
            s.accounts = accounts::defaults(&reply.chart)?;
        }
        let parties = catalog.get(&table(PARTIES, true))?.id;
        let mut reads = [parties]
            .into_iter()
            .collect::<std::collections::HashSet<_>>();
        let pairs = catalog.get(&table(PAIRS, true)).ok().map(|t| t.id);
        reads.extend(pairs);
        let erp = s.firms.as_ref().map(|t| t.id).filter(|id| *id > 0);
        reads.extend(erp);
        let data = catalog.snapshot(&mut c, &role, &reads, &[]).await?;
        if let Some(pairs) = pairs {
            for row in data.rows(pairs)? {
                if catalog.read(row, "Our firm")? == Cell::Integer(1) {
                    reply.seller = catalog
                        .read(row, "eFaktúra firm")?
                        .link_id()
                        .unwrap_or_default();
                }
            }
        }
        for row in data.rows(parties)? {
            if reply.seller == 0 || reply.seller == row.id {
                let mut choice = firms::choice(&catalog, row)?;
                if reply.seller == row.id
                    && let Some(iban) = starter::iban(&s)
                {
                    choice.iban = iban;
                }
                reply.sellers.push(choice);
            }
        }
        if let Some(id) = erp
            && let Some(col) = s
                .starter
                .as_ref()
                .and_then(|a| a.firm_name.as_ref())
                .filter(|c| c.id > 0)
        {
            for row in data.rows(id)? {
                let iban = s
                    .bank_account
                    .as_ref()
                    .filter(|c| c.id > 0)
                    .map(|c| row.read(c))
                    .transpose()?
                    .unwrap_or(Cell::Empty);
                reply.firms.push(api::Party {
                    id: row.id,
                    name: row.read(col)?.to_string(),
                    iban: iban.to_string(),
                });
            }
        }
        reply.settings = Some(s);
        Ok(Response::new(reply))
    }
    async fn configure(
        &self,
        r: Request<api::Configuration>,
    ) -> Result<Response<api::SettingsReply>> {
        if rbac::role_of(&self.db, &r).await? != rbac::SUPERADMIN {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-0d6a8c3f9e71",
            ));
        }
        let w = self.writer(&r).await?;
        let r = r.into_inner();
        let settings = setup::install(
            self,
            &r.profile,
            r.settings.ok_or_else(invalid)?,
            &w,
            r.seller,
            r.firm,
            &r.iban,
        )
        .await?;
        Ok(Response::new(api::SettingsReply {
            settings: Some(settings),
            installed: true,
            ..Default::default()
        }))
    }
    async fn run(&self, r: Request<api::Request>) -> Result<Response<api::Result>> {
        let role = rbac::role_of(&self.db, &r).await?;
        let w = self.writer(&r).await?;
        let r = r.into_inner();
        let _plans = crate::catalog::shared::read_plan_cache::read(&self.db).await;
        let automatic = match Action::try_from(r.action).map_err(|_| invalid())? {
            Action::Create | Action::Advance => r.number.is_empty(),
            Action::Receive => r.goods.iter().any(|g| !g.service && g.item > 0 && g.card.is_empty()),
            _ => false,
        };
        if !automatic || !r.apply {
            return write_transaction::retry(|| actions::attempt(self, &r, &role, &w))
                .await
                .map(Response::new);
        }
        // A unique index can reject a suggestion before serialization fails.
        // Each attempt needs a new snapshot, including the number sequence.
        let mut retries = 0;
        loop {
            match actions::attempt(self, &r, &role, &w).await {
                Err(e) if retries < 3 && (e.code() == tonic::Code::AlreadyExists
                    || crate::tables_data::retry::is_retryable_transaction_failure(&e)) =>
                {
                    retries += 1;
                }
                result => return result.map(Response::new),
            }
        }
    }
}
