use common::proto::kompress::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use futures::future::BoxFuture;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::{mpsc, oneshot};
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::RowOptions;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::write_transaction;

use super::delete_table_data::{DeletePurpose, delete_row_in_transaction};
use crate::catalog::shared::link_paths::LinkDisplayCache;
use super::post_table_data::{TransactionalInsert, insert_row_in_transaction_with_options};
use super::put_table_data::{UpdatePurpose, update_row_in_transaction};
use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};

pub(crate) struct MappedRow<'a> {
    pub data: PhysicalRow<Cell>,
    pub sources: &'a [crate::table_validation::calculated::InputSource],
}

#[derive(Clone, Copy)]
pub(crate) enum MappedLinks {
    RequireReview,
    AcceptedAtSource,
}

type Recalculation = std::sync::Arc<crate::tables_data::protection::Pass>;

pub(crate) enum TransactionScope<'pool, 'borrow> {
    Batch(&'borrow mut BatchTransaction<'pool>),
    Owned(Transaction<'pool, Postgres>),
    Borrowed(&'borrow mut Transaction<'pool, Postgres>),
    Recalculating(&'borrow mut Transaction<'pool, Postgres>, Recalculation),
}

impl<'pool, 'borrow> TransactionScope<'pool, 'borrow> {
    pub(crate) fn as_mut(&mut self) -> &mut Transaction<'pool, Postgres> {
        match self {
            Self::Batch(batch) => batch.transaction(),
            Self::Owned(transaction) => transaction,
            Self::Borrowed(transaction) | Self::Recalculating(transaction, _) => transaction,
        }
    }

    // A connected save drains live changes before returning to the protected writer.
    pub(crate) fn recalculation(&self) -> Option<Recalculation> {
        match self {
            Self::Recalculating(_, pass) => Some(pass.clone()),
            Self::Batch(batch) => batch.recalculation.clone(),
            _ => None,
        }
    }
}

type Frame<'a> = BoxFuture<'a, Result<(), Status>>;

pub(crate) struct BatchTransaction<'a> {
    tx: Option<Transaction<'a, Postgres>>,
    recalculation: Option<Recalculation>,
    next: Option<mpsc::Sender<Frame<'a>>>,
}

impl<'a> BatchTransaction<'a> {
    fn transaction(&mut self) -> &mut Transaction<'a, Postgres> {
        let Some(tx) = self.tx.as_mut() else {
            unreachable!("only the active batch uses the transaction");
        };
        tx
    }

    fn take(&mut self) -> Transaction<'a, Postgres> {
        let Some(tx) = self.tx.take() else {
            unreachable!("only the active batch passes on the transaction");
        };
        tx
    }
}

// Poll only the newest batch. A parent awaiting a child keeps its place in
// the row write, including any remaining events and the rest of a delete.
async fn drive<'a, T>(
    mut root: BoxFuture<'a, Result<T, Status>>,
    mut next: mpsc::Receiver<Frame<'a>>,
) -> Result<T, Status> {
    let mut stack: Vec<Frame<'a>> = Vec::new();
    loop {
        tokio::select! {
            biased;
            Some(child) = next.recv() => stack.push(child),
            result = async {
                match stack.last_mut() {
                    Some(active) => active.await.map(|()| None),
                    None => root.as_mut().await.map(Some),
                }
            } => match result? {
                Some(value) => return Ok(value),
                None => { stack.pop(); }
            }
        }
    }
}

impl TransactionScope<'_, '_> {
    pub(crate) async fn nested<T: Send + 'static>(
        &mut self,
        pool: &PgPool,
        indexer: &mpsc::Sender<IndexCommand>,
        apply: impl for<'a> FnOnce(RowBatch<'a>) -> BoxFuture<'a, Result<(BatchTransaction<'a>, T), Status>>
            + Send + 'static,
    ) -> Result<T, Status> {
        let options = RowOptions::new(Default::default(), vec![]);
        let recalculation = self.recalculation();
        if let Self::Batch(parent) = self && let Some(next) = parent.next.clone() {
            let (reply, result) = oneshot::channel();
            let tx = BatchTransaction { tx: Some(parent.take()), recalculation, next: Some(next.clone()) };
            let mut batch = RowBatch::in_transaction(pool, indexer, options, tx);
            // SQLx's nested Transaction borrows its parent. Keep one SQLx
            // savepoint around the stack and nest PostgreSQL savepoints inside
            // it. Any error drops the whole stack and rolls back that outer one.
            next.try_send(Box::pin(async move {
                sqlx::query("SAVEPOINT following_batch")
                    .execute(batch.connection()).await.map_err(crate::error::database)?;
                let (mut tx, value) = apply(batch).await?;
                sqlx::query("RELEASE SAVEPOINT following_batch")
                    .execute(&mut **tx.transaction()).await.map_err(crate::error::database)?;
                let _ = reply.send((tx.take(), value));
                Ok(())
            })).map_err(|_| crate::error::internal("cannot schedule child batch"))?;
            let (tx, value) = result.await.map_err(crate::error::internal)?;
            parent.tx = Some(tx);
            return Ok(value);
        }

        let tx = sqlx::Acquire::begin(self.as_mut()).await.map_err(crate::error::database)?;
        let (send, next) = mpsc::channel(1);
        let tx = BatchTransaction { tx: Some(tx), recalculation, next: Some(send) };
        let batch = RowBatch::in_transaction(pool, indexer, options, tx);
        let (mut tx, value) = drive(apply(batch), next).await?;
        tx.take().commit().await.map_err(crate::error::database)?;
        Ok(value)
    }
}

/// Record writes that commit together in one serializable transaction. Each
/// write takes the ordinary table-data path and row hooks with the batch's
/// module options. `commit` runs the modules' `rows_written` checks for those
/// options, commits and notifies the search indexer. A failed attempt rolls
/// every write back; the caller retries it on serialization conflicts.
pub(crate) struct RowBatch<'a> {
    pool: PgPool,
    indexer: mpsc::Sender<IndexCommand>,
    tx: BatchTransaction<'a>,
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
        Ok(Self::in_transaction(pool, indexer, options, BatchTransaction {
            tx: Some(write_transaction::begin(pool).await?), recalculation: None, next: None,
        }))
    }

    fn in_transaction(
        pool: &PgPool,
        indexer: &mpsc::Sender<IndexCommand>,
        options: RowOptions,
        tx: BatchTransaction<'a>,
    ) -> Self {
        Self {
            pool: pool.clone(),
            indexer: indexer.clone(),
            tx,
            actor: None,
            options,
            link_display: LinkDisplayCache::default(),
            written: Vec::new(),
        }
    }

    /// The batch transaction, for reads and locks that belong with its writes.
    pub(crate) fn connection(&mut self) -> &mut PgConnection {
        self.tx.transaction()
    }

    pub(crate) async fn insert(&mut self, insert: TransactionalInsert<'_>) -> Result<i64, Status> {
        let profile_name = insert.profile_name.clone();
        let table_name = insert.table_name.clone();
        self.actor = Some(insert.actor);
        let inserted = insert_row_in_transaction_with_options(
            &self.pool,
            TransactionScope::Batch(&mut self.tx),
            insert,
            &self.indexer,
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
    ) -> Result<(), Status> {
        self.update_with(request, actor, user_timezone, phone_country,
            UpdatePurpose::ModuleOrBatch).await
    }

    pub(crate) async fn update_mapped(
        &mut self,
        request: PutTableDataRequest,
        data: MappedRow<'_>,
        links: MappedLinks,
        keep_empty: &[String],
        actor: Uuid,
        user_timezone: &str,
        phone_country: Option<&str>,
    ) -> Result<(), Status> {
        self.update_with(request, actor, user_timezone, phone_country,
            UpdatePurpose::Mapped(&data, links, keep_empty)).await
    }

    async fn update_with(
        &mut self,
        request: PutTableDataRequest,
        actor: Uuid,
        user_timezone: &str,
        phone_country: Option<&str>,
        purpose: UpdatePurpose<'_>,
    ) -> Result<(), Status> {
        let command = IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.id,
        });
        self.actor = Some(actor);
        update_row_in_transaction(
            &self.pool,
            TransactionScope::Batch(&mut self.tx),
            request,
            actor,
            &self.indexer,
            user_timezone,
            phone_country,
            self.options.clone(),
            purpose,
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
        self.delete_with(request, actor, DeletePurpose::Ordinary).await.map(|_| ())
    }

    pub(crate) async fn delete_with(
        &mut self, request: DeleteTableDataRequest, actor: Uuid, purpose: DeletePurpose,
    ) -> Result<bool, Status> {
        let command = IndexCommand::Delete(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.record_id,
        });
        self.actor = Some(actor);
        let result = delete_row_in_transaction(
            &self.pool,
            TransactionScope::Batch(&mut self.tx),
            request,
            &self.indexer,
            actor,
            self.options.clone(),
            purpose,
        )
        .await?;
        if result.success {
            self.written.push(command);
        }
        Ok(result.success)
    }

    /// A savepoint leaves its durable index jobs for the outer write's wake-up.
    pub(crate) async fn finish_nested(mut self) -> Result<BatchTransaction<'a>, Status> {
        self.options.values().rows_written(self.tx.transaction()).await?;
        let pass = self.tx.recalculation.clone();
        super::live_results::settle_with_pass(self.tx.transaction(), self.actor, pass).await?;
        Ok(self.tx)
    }

    pub(crate) async fn commit(self) -> Result<(), Status> {
        self.finish(None).await
    }

    pub(crate) async fn commit_in_profile(self, profile: &str) -> Result<(), Status> {
        self.finish(Some(profile)).await
    }

    async fn finish(mut self, profile: Option<&str>) -> Result<(), Status> {
        self.options.values().rows_written(self.tx.transaction()).await?;
        match profile {
            Some(profile) => write_transaction::commit_rows(self.tx.take(), self.actor, profile).await?,
            None => write_transaction::commit(self.tx.take(), self.actor).await?,
        }
        for command in self.written {
            notify_indexer(&self.indexer, command);
        }
        Ok(())
    }
}
