use common::proto::kompress::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::RowOptions;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};

use super::delete_table_data::delete_row_in_transaction;
use super::dependents::Pending;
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
    options: RowOptions,
    link_display: LinkDisplayCache,
    written: Vec<IndexCommand>,
    pending: std::collections::BTreeMap<(String, Uuid), Pending>,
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
        let mut tx = pool.begin().await.map_err(crate::error::internal)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        Ok(Self {
            pool,
            indexer,
            tx,
            options,
            link_display: LinkDisplayCache::default(),
            written: Vec::new(),
            pending: Default::default(),
        })
    }

    /// The batch transaction, for reads and locks that belong with its writes.
    pub(crate) fn connection(&mut self) -> &mut PgConnection {
        &mut self.tx
    }

    pub(crate) async fn insert(&mut self, insert: TransactionalInsert<'_>) -> Result<i64, Status> {
        let profile_name = insert.profile_name.clone();
        let table_name = insert.table_name.clone();
        let pending = self.pending.entry((profile_name.clone(), insert.actor)).or_default();
        let inserted = insert_row_in_transaction_with_options(
            self.pool,
            &mut self.tx,
            insert,
            self.indexer,
            &mut self.link_display,
            Some(self.options.clone()),
            Some(pending),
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
        let pending = self.pending.entry((request.profile_name.clone(), actor)).or_default();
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
            pending,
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
        let pending = self.pending.entry((request.profile_name.clone(), actor)).or_default();
        delete_row_in_transaction(
            self.pool,
            &mut self.tx,
            request,
            self.indexer,
            actor,
            self.options.clone(),
            pending,
        )
        .await?;
        self.written.push(command);
        Ok(())
    }

    pub(crate) async fn commit(mut self) -> Result<(), Status> {
        for ((profile_name, actor), pending) in self.pending {
            let changes = Box::pin(pending.finish(&mut self.tx, &profile_name, Some(actor), None)).await?;
            for row in changes.records {
                self.written.push(IndexCommand::AddOrUpdate(IndexCommandData {
                    profile_name: profile_name.clone(), table_name: row.table_name, row_id: row.id,
                }));
            }
        }
        self.options.values().rows_written(&mut self.tx).await?;
        self.tx.commit().await.map_err(crate::error::database)?;
        for command in self.written {
            notify_indexer(self.indexer, command);
        }
        Ok(())
    }
}
