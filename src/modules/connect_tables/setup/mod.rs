pub(super) mod blueprint;
pub(super) mod button;
mod catalog;
pub(super) mod files;
mod provision;
mod references;
mod storage;
mod validate;
mod values;

use std::collections::BTreeSet;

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

pub(super) fn group_inputs(source: &api::Table, group: &api::Group) -> Result<Vec<i64>, Status> {
    let mut def = api::Connection {
        source: Some(source.clone()),
        groups: vec![group.clone()],
        ..Default::default()
    };
    let mut inputs = Vec::new();
    references::visit(&mut def, &mut |reference, role| {
        if let references::Reference::Column(column) = reference
            && role == references::Role::Input && require(&column.table)?.id == source.id
        {
            inputs.push(column.id);
        }
        Ok(())
    })?;
    Ok(inputs)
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

async fn file_snapshot(db: &DatabaseContext) -> Result<Transaction<'static, Postgres>, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    Ok(tx)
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
    if let Some((id, saved)) = &existing {
        storage::protect_links(tx, *id, saved, Some(&def)).await?;
    }
    if !changes.links.is_empty() || !changes.tables.is_empty() {
        changes.apply(tx, &def.profile).await?;
        let catalog = Catalog::resolve(tx, schema, &mut def, Mode::Existing).await?;
        validate::check(&def, &catalog)?;
    }
    storage::save(tx, schema, existing.map(|(id, _)| id), def).await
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
        let mut hidden_starts = Vec::new();
        for mut def in storage::read(&mut tx, schema, None).await? {
            let mut hidden = BTreeSet::new();
            if !manager {
                for table in storage::identities(&mut def)?.0 {
                    match rbac::authorize_catalogue_read_on(&mut tx, &role, table).await {
                        Err(error) if error.code() == Code::PermissionDenied => {
                            hidden.insert(table);
                        }
                        other => other?,
                    }
                }
            }
            if hidden.is_empty() {
                connections.push(def);
            } else if def.follow && super::remaining(&def).is_none() {
                // Say only that something starts here, never what it is or what else it uses.
                for table in super::starts(&def) {
                    if !hidden.contains(&table.id) && !hidden_starts.contains(table) {
                        hidden_starts.push(table.clone());
                    }
                }
            }
        }
        Ok(Response::new(api::Connections { connections, hidden_starts }))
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

    async fn export_connections(
        &self,
        request: Request<api::ExportConnectionsRequest>,
    ) -> Result<Response<api::ConnectionsFile>, Status> {
        rbac::authorize_area(&self.db, &request, rbac::area::TABLE).await?;
        let mut tx = file_snapshot(&self.db).await?;
        files::export(&mut tx, request.get_ref()).await.map(Response::new)
    }

    async fn plan_connections_import(
        &self,
        request: Request<api::ConnectionsImportRequest>,
    ) -> Result<Response<api::ConnectionsImportPlan>, Status> {
        rbac::authorize_area(&self.db, &request, rbac::area::TABLE).await?;
        let mut tx = file_snapshot(&self.db).await?;
        files::plan(&mut tx, request.get_ref()).await.map(Response::new)
    }

    async fn import_connections(
        &self,
        request: Request<api::ApplyConnectionsImportRequest>,
    ) -> Result<Response<api::ImportConnectionsResponse>, Status> {
        rbac::authorize_area(&self.db, &request, rbac::area::TABLE).await?;
        let request = request.into_inner();
        write_transaction::retry(|| async {
            let change = begin_schema_change(&self.db).await;
            let mut tx = write_transaction::begin(&self.db).await?;
            files::apply(&mut tx, &request).await?;
            write_transaction::commit_schema(tx, None, change).await
        })
        .await?;
        Ok(Response::new(api::ImportConnectionsResponse {}))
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
}

#[cfg(test)]
pub(super) mod tests;
