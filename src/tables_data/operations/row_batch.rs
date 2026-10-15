use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::RowOptions;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

use super::delete_table_data::delete_row_in_transaction;
use super::link_display::LinkDisplayCache;
use super::post_table_data::{TransactionalInsert, insert_row_in_transaction_with_options};
use super::put_table_data::update_row_in_transaction;

/// Record writes that commit together in one serializable transaction. Each
/// write takes the ordinary table-data path and row hooks with the batch's
/// module options. `run` drives the batch: it runs the modules' `rows_written`
/// checks for those options, commits, notifies the search indexer and retries
/// the whole attempt on serialization conflicts. A failed attempt rolls every
/// write back.
pub(crate) struct RowBatch<'a> {
    pool: &'a PgPool,
    indexer: &'a mpsc::Sender<IndexCommand>,
    tx: Transaction<'static, Postgres>,
    options: RowOptions,
    link_display: LinkDisplayCache,
    written: Vec<IndexCommand>,
}

impl<'a> RowBatch<'a> {
    /// Runs `work` in a fresh batch and commits it, retrying on serialization
    /// conflicts. Every attempt gets new options from `options`, so state the
    /// row hooks collect never carries into a retry; `options` must build new
    /// values and never return clones of existing ones. `work` runs again on
    /// each attempt, so it must keep its effects inside the batch transaction.
    pub(crate) async fn run<T>(
        pool: &'a PgPool,
        indexer: &'a mpsc::Sender<IndexCommand>,
        options: impl Fn() -> RowOptions,
        mut work: impl AsyncFnMut(&mut RowBatch<'a>) -> Result<T, Status>,
    ) -> Result<T, Status> {
        for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
            let result = async {
                let mut batch = Self::begin(pool, indexer, options()).await?;
                let value = work(&mut batch).await?;
                batch.commit().await?;
                Ok(value)
            }
            .await;
            match result {
                Err(status)
                    if attempt < TRANSACTION_MAX_ATTEMPTS
                        && is_retryable_transaction_failure(&status) =>
                {
                    tracing::warn!(attempt, "Retrying row batch transaction");
                    wait_before_transaction_retry(attempt).await;
                }
                result => return result,
            }
        }
        Err(crate::error::internal(
            "Serializable row batch retry loop exhausted",
        ))
    }

    async fn begin(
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
        })
    }

    /// The batch transaction, for reads and locks that belong with its writes.
    pub(crate) fn connection(&mut self) -> &mut PgConnection {
        &mut self.tx
    }

    pub(crate) async fn insert(&mut self, insert: TransactionalInsert) -> Result<i64, Status> {
        let profile_name = insert.profile_name.clone();
        let table_name = insert.table_name.clone();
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

    async fn commit(mut self) -> Result<(), Status> {
        self.options.values().rows_written(&mut self.tx).await?;
        self.tx.commit().await.map_err(crate::error::internal)?;
        for command in self.written {
            notify_indexer(self.indexer, command);
        }
        Ok(())
    }
}
