use common::proto::kompress::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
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

#[derive(Clone, Copy)]
pub(crate) enum MappedLinks {
    RequireReview,
    AcceptedAtSource,
}

/// Record writes that commit together in one serializable transaction. Each
/// write takes the ordinary table-data path and row hooks with the batch's
/// module options. `commit` runs the modules' `rows_written` checks for those
/// options, commits and notifies the search indexer. A failed attempt rolls
/// every write back; the caller retries it on serialization conflicts.
pub(crate) struct RowBatch<'a> {
    pool: &'a PgPool,
    indexer: &'a mpsc::Sender<IndexCommand>,
    tx: Transaction<'a, Postgres>,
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
        Ok(Self::in_transaction(pool, indexer, options, write_transaction::begin(pool).await?))
    }

    pub(crate) fn in_transaction(
        pool: &'a PgPool,
        indexer: &'a mpsc::Sender<IndexCommand>,
        options: RowOptions,
        tx: Transaction<'a, Postgres>,
    ) -> Self {
        Self {
            pool,
            indexer,
            tx,
            actor: None,
            options,
            link_display: LinkDisplayCache::default(),
            written: Vec::new(),
        }
    }

    /// The batch transaction, for reads and locks that belong with its writes.
    pub(crate) fn connection(&mut self) -> &mut PgConnection {
        &mut self.tx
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
        self.update_with(request, actor, user_timezone, phone_country, confirmed, affected_profiles,
            UpdatePurpose::ModuleOrBatch).await
    }

    pub(crate) async fn update_mapped(
        &mut self,
        request: PutTableDataRequest,
        data: PhysicalRow<Cell>,
        links: MappedLinks,
        actor: Uuid,
        user_timezone: &str,
        phone_country: Option<&str>,
    ) -> Result<(), Status> {
        self.update_with(request, actor, user_timezone, phone_country, false, &[],
            UpdatePurpose::Mapped(&data, links)).await
    }

    async fn update_with(
        &mut self,
        request: PutTableDataRequest,
        actor: Uuid,
        user_timezone: &str,
        phone_country: Option<&str>,
        confirmed: bool,
        affected_profiles: &[String],
        purpose: UpdatePurpose<'_>,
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
            self.pool,
            &mut self.tx,
            request,
            self.indexer,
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
    pub(crate) async fn commit_nested(mut self) -> Result<(), Status> {
        self.options.values().rows_written(&mut self.tx).await?;
        write_transaction::commit(self.tx, self.actor).await
    }

    pub(crate) async fn commit(mut self) -> Result<(), Status> {
        let indexer = self.indexer;
        let written = std::mem::take(&mut self.written);
        self.commit_nested().await?;
        for command in written {
            notify_indexer(indexer, command);
        }
        Ok(())
    }
}
