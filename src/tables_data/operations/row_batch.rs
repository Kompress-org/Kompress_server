use common::proto::kompress::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::RowOptions;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::write_transaction;

use super::delete_table_data::delete_row_in_transaction;
use crate::catalog::shared::link_paths::LinkDisplayCache;
use super::post_table_data::{TransactionalInsert, insert_row_in_transaction_with_options};
use super::put_table_data::update_row_in_transaction;

/// Record writes that commit together in one serializable transaction. Each
/// write takes the ordinary table-data path and row hooks with the batch's
/// module options. `commit` runs the modules' `rows_written` checks for those
/// options, commits and notifies the search indexer. A failed attempt rolls
/// every write back; the caller retries it on serialization conflicts.
pub(crate) struct RowBatch<'a> {
    pool: &'a PgPool,
    indexer: &'a mpsc::Sender<IndexCommand>,
    tx: Transaction<'static, Postgres>,
    actor: Option<Uuid>,
    options: RowOptions,
    link_display: LinkDisplayCache,
    written: Vec<IndexCommand>,
}

impl<'a> RowBatch<'a> {
    /// Starts one attempt. Every retry begins a fresh batch with newly built
    /// `options`, so state the row hooks collect never carries into a retry;
    /// never pass clones of existing options. The attempt runs again on each
    /// retry, so it must keep its effects inside the batch transaction.
    pub(crate) async fn begin(
        pool: &'a PgPool,
        indexer: &'a mpsc::Sender<IndexCommand>,
        options: RowOptions,
    ) -> Result<Self, Status> {
        Ok(Self {
            pool,
            indexer,
            tx: write_transaction::begin(pool).await?,
            actor: None,
            options,
            link_display: LinkDisplayCache::default(),
            written: Vec::new(),
        })
    }

    /// The batch transaction, for reads and locks that belong with its writes.
    pub(crate) fn connection(&mut self) -> &mut PgConnection {
        &mut self.tx
    }

    pub(crate) fn transaction(&mut self) -> &mut Transaction<'static, Postgres> {
        &mut self.tx
    }

    /// Start collecting module-specific writes after ordinary rows in another
    /// profile. Never drop pending module checks from an earlier group.
    pub(crate) fn begin_module_writes(&mut self, options: RowOptions) -> Result<(), Status> {
        if !self.options.values().module_ids().is_empty() {
            return Err(crate::error::internal("The batch already has module-specific writes"));
        }
        self.options = options;
        Ok(())
    }

    pub(crate) async fn insert(&mut self, insert: TransactionalInsert<'_>) -> Result<i64, Status> {
        let profile_name = insert.profile_name.clone();
        let table_name = insert.table_name.clone();
        self.actor = Some(insert.actor);
        let inserted = insert_row_in_transaction_with_options(
            self.pool,
            &mut self.tx,
            insert,
            self.indexer,
            &mut self.link_display,
            Some(self.options.clone()),
        )
        .await?;
        self.written.push(IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name,
            table_name,
            row_id: inserted.inserted_id,
        }));
        Ok(inserted.inserted_id)
    }

    pub(crate) async fn update(
        &mut self,
        request: PutTableDataRequest,
        actor: Uuid,
        user_timezone: &str,
        phone_country: Option<&str>,
        confirmed: bool,
        affected_profiles: &[String],
    ) -> Result<(), Status> {
        let command = IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.id,
        });
        self.actor = Some(actor);
        update_row_in_transaction(
            self.pool,
            &mut self.tx,
            request,
            actor,
            self.indexer,
            user_timezone,
            phone_country,
            confirmed,
            affected_profiles,
            self.options.clone(),
        )
        .await?;
        self.written.push(command);
        Ok(())
    }

    pub(crate) async fn delete(
        &mut self,
        request: DeleteTableDataRequest,
        actor: Uuid,
    ) -> Result<(), Status> {
        let command = IndexCommand::Delete(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.record_id,
        });
        self.actor = Some(actor);
        delete_row_in_transaction(
            self.pool,
            &mut self.tx,
            request,
            self.indexer,
            actor,
            self.options.clone(),
        )
        .await?;
        self.written.push(command);
        Ok(())
    }

    pub(crate) async fn commit(self) -> Result<(), Status> {
        self.finish(None).await
    }

    pub(crate) async fn finish(
        mut self,
        change: Option<crate::catalog::shared::read_plan_cache::SchemaChange>,
    ) -> Result<(), Status> {
        self.options.values().rows_written(&mut self.tx).await?;
        if let Some(change) = change {
            write_transaction::commit_schema(self.tx, self.actor, change).await?;
        } else {
            write_transaction::commit(self.tx, self.actor).await?;
        }
        for command in self.written {
            notify_indexer(self.indexer, command);
        }
        Ok(())
    }
}
