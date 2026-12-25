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
        rbac::role_of(&self.db, &r).await?;
        let mut c = self.db.acquire().await.map_err(crate::error::database)?;
        let id = enabled(&mut c, &r.get_ref().profile).await?;
        let saved = blueprint::capture(&mut c, id, Mode::Resolve).await?;
        let installed = saved.is_some();
        let catalog = Catalog::load(&mut c, &r.get_ref().profile).await?;
        let settings = saved.or_else(|| setup::preset(&catalog));
        let mut sellers = vec![];
        if !installed {
            let parties = catalog.get(&table("einvoice_adresar", true))?.id;
            let role = rbac::role_of(&self.db, &r).await?;
            let mut reads = [parties]
                .into_iter()
                .collect::<std::collections::HashSet<_>>();
            let pairs = catalog.get(&table(PAIRS, true)).ok().map(|t| t.id);
            reads.extend(pairs);
            let data = catalog.snapshot(&mut c, &role, &reads, &[]).await?;
            let mut seller = None;
            if let Some(pairs) = pairs {
                for row in data.rows(pairs)? {
                    if catalog.read(row, "Our firm")? == Cell::Integer(1) {
                        seller = catalog.read(row, "eFaktúra firm")?.link_id();
                    }
                }
            }
            for row in data.rows(parties)? {
                if seller.is_some_and(|id| id != row.id) {
                    continue;
                }
                sellers.push(api::Party {
                    id: row.id,
                    name: catalog.read(row, "Nazov")?.to_string(),
                    paired: 0,
                });
            }
        }
        Ok(Response::new(api::SettingsReply {
            settings,
            installed,
            sellers,
        }))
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
        )
        .await?;
        Ok(Response::new(api::SettingsReply {
            settings: Some(settings),
            installed: true,
            sellers: vec![],
        }))
    }
    async fn run(&self, r: Request<api::Request>) -> Result<Response<api::Result>> {
        let role = rbac::role_of(&self.db, &r).await?;
        let w = self.writer(&r).await?;
        let r = r.into_inner();
        let _plans = crate::catalog::shared::read_plan_cache::read(&self.db).await;
        write_transaction::retry(|| actions::attempt(self, &r, &role, &w))
            .await
            .map(Response::new)
    }
}
