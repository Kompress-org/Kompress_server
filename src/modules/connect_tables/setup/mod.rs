pub(super) mod blueprint;
mod catalog;
mod provision;
mod references;
mod storage;
mod validate;
mod values;

use common::proto::kompress::connect_tables as api;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Request, Response, Status};

use crate::auth::rbac;
use crate::capabilities::runtime::selection::require_enabled_on;
use crate::catalog::shared::{
    read_plan_cache::begin_schema_change, table_resolution::require_data_scope,
};
use crate::db::DatabaseContext;
use crate::error::database;
use crate::tables_data::write_transaction;

use catalog::{Catalog, Mode};

pub(crate) struct SetupService {
    pub db: DatabaseContext,
}

fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-connect-invalid")
}

fn problem(key: &'static str, name: &str) -> Status {
    crate::i18n::status_args(Code::InvalidArgument, key, &[("name", name.into())])
}

fn key_error(name: &str) -> Status {
    problem("server-connect-key", name)
}

fn require<T>(item: &Option<T>) -> Result<&T, Status> {
    item.as_ref().ok_or_else(invalid)
}

async fn enabled(conn: &mut PgConnection, profile: &str) -> Result<i64, Status> {
    require_enabled_on(conn, profile, super::ID).await?;
    require_data_scope(conn, profile).await
}

pub(super) async fn load(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<api::Connection, Status> {
    let def = storage::read(connection, schema_id, Some(name))
        .await?
        .pop()
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-connect-missing"))?;
    require_enabled_on(connection, &def.profile, super::ID).await?;
    Ok(def)
}

pub(super) async fn put(
    tx: &mut Transaction<'_, Postgres>,
    mut def: api::Connection,
    previous: &str,
) -> Result<api::Connection, Status> {
    let schema = enabled(tx, &def.profile).await?;
    def.name = def.name.trim().to_owned();
    let existing = storage::revision(tx, schema, &def.name, def.revision, previous).await?;
    let catalog = Catalog::resolve(tx, schema, &mut def, Mode::Put).await?;
    let changes = validate::check(&def, &catalog)?;
    if let Some((_, saved)) = &existing {
        storage::protect_links(tx, saved, Some(&def)).await?;
    }
    if !changes.links.is_empty() || !changes.tables.is_empty() {
        changes.apply(tx, &def.profile).await?;
        let catalog = Catalog::resolve(tx, schema, &mut def, Mode::Existing).await?;
        validate::check(&def, &catalog)?;
    }
    storage::save(tx, schema, existing.map(|(id, _)| id), def).await
}

pub(super) async fn presets(
    conn: &mut PgConnection,
    schema: i64,
    profile: &str,
) -> Result<Vec<api::Connection>, Status> {
    let mut result = Vec::new();
    for json in [include_str!("prijem_tovaru.json"), include_str!("faktura_zo_zakazky.json")] {
        let mut def: api::Connection =
            serde_json::from_str(json).map_err(crate::error::internal)?;
        def.profile = profile.into();
        let checked = Catalog::resolve(conn, schema, &mut def, Mode::Preset)
            .await
            .and_then(|catalog| validate::check(&def, &catalog));
        match checked {
            Ok(_) => result.push(def),
            Err(error) if error.code() == Code::InvalidArgument => {}
            Err(error) => return Err(error),
        }
    }
    Ok(result)
}

#[tonic::async_trait]
impl api::connect_tables_setup_server::ConnectTablesSetup for SetupService {
    async fn list_connections(
        &self,
        request: Request<api::ConnectionsRequest>,
    ) -> Result<Response<api::Connections>, Status> {
        let role = rbac::role_of(&self.db, &request).await?;
        let manager = rbac::may_manage_area(&role, rbac::area::TABLE)?;
        let mut tx = self.db.begin().await.map_err(database)?;
        let schema = enabled(&mut tx, &request.get_ref().profile).await?;
        let mut connections = Vec::new();
        'definition: for mut def in storage::read(&mut tx, schema, None).await? {
            if !manager {
                for table in storage::identities(&mut def)?.0 {
                    match rbac::authorize_catalogue_read_on(&mut tx, &role, table).await {
                        Err(error) if error.code() == Code::PermissionDenied => {
                            continue 'definition;
                        }
                        other => other?,
                    }
                }
            }
            connections.push(def);
        }
        Ok(Response::new(api::Connections { connections }))
    }

    async fn put_connection(
        &self,
        request: Request<api::PutConnectionRequest>,
    ) -> Result<Response<api::Connection>, Status> {
        rbac::authorize_area(&self.db, &request, rbac::area::TABLE).await?;
        let request = request.into_inner();
        let def = request.connection.ok_or_else(invalid)?;
        let saved = write_transaction::retry(|| async {
            let change = begin_schema_change(&self.db).await;
            let mut tx = write_transaction::begin(&self.db).await?;
            let saved = put(&mut tx, def.clone(), &request.previous_name).await?;
            write_transaction::commit_schema(tx, None, change).await?;
            Ok(saved)
        })
        .await?;
        Ok(Response::new(saved))
    }

    async fn delete_connection(
        &self,
        request: Request<api::DeleteConnectionRequest>,
    ) -> Result<Response<api::DeleteConnectionResponse>, Status> {
        rbac::authorize_area(&self.db, &request, rbac::area::TABLE).await?;
        let request = request.into_inner();
        write_transaction::retry(|| async {
            let mut tx = write_transaction::begin(&self.db).await?;
            let schema = enabled(&mut tx, &request.profile).await?;
            storage::delete(&mut tx, schema, &request).await?;
            tx.commit().await.map_err(database)
        }).await?;
        Ok(Response::new(api::DeleteConnectionResponse {}))
    }

    async fn list_presets(
        &self,
        request: Request<api::ConnectionsRequest>,
    ) -> Result<Response<api::Connections>, Status> {
        rbac::authorize_area(&self.db, &request, rbac::area::TABLE).await?;
        let profile = &request.get_ref().profile;
        let mut tx = self.db.begin().await.map_err(database)?;
        let schema = enabled(&mut tx, profile).await?;
        let connections = presets(&mut tx, schema, profile).await?;
        Ok(Response::new(api::Connections { connections }))
    }
}

#[cfg(test)]
pub(super) mod tests;
