use super::{IndexWriterRegistry, ProfileIndexWriter};
use std::path::PathBuf;
use tokio::sync::{mpsc, oneshot};

// A lost reply stops this owner before any later command can reuse its writers.
type Command = Box<dyn FnOnce(&mut IndexWriterRegistry) -> bool + Send>;

pub(super) struct WriterThread {
    sender: mpsc::Sender<Command>,
    stopped: oneshot::Receiver<anyhow::Result<()>>,
}

impl WriterThread {
    pub(super) fn start() -> anyhow::Result<Self> {
        // The coordinator awaits every reply; this also bounds accidental extra submissions.
        let (sender, mut receiver) = mpsc::channel::<Command>(1);
        let (stopped_tx, stopped) = oneshot::channel();
        std::thread::Builder::new()
            .name("tantivy-writer".to_string())
            .spawn(move || {
                let mut writers = IndexWriterRegistry::default();
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    while let Some(command) = receiver.blocking_recv() {
                        if !command(&mut writers) {
                            break;
                        }
                    }
                }));
                receiver.close();
                let finish_result = writers.finish();
                let result = match result {
                    Ok(()) => finish_result,
                    Err(payload) => Err(anyhow::anyhow!(
                        "Tantivy writer thread panicked: {}",
                        crate::error::panic_detail(payload.as_ref())
                    )),
                };
                if let Err(error) = &result {
                    tracing::error!(%error, "Tantivy writer thread stopped with an error");
                }
                let _ = stopped_tx.send(result);
            })?;
        Ok(Self { sender, stopped })
    }

    pub(super) fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    pub(super) async fn execute<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut IndexWriterRegistry) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        execute(&self.sender, operation).await
    }

    pub(super) async fn get_or_open(&self, profile_name: &str) -> anyhow::Result<WriterHandle> {
        let name = profile_name.to_string();
        self.execute(move |writers| writers.get_or_open(&name).map(|_| ()))
            .await?;
        Ok(WriterHandle {
            profile_name: profile_name.to_string(),
            sender: self.sender.clone(),
        })
    }

    pub(super) async fn create_at(
        &self,
        profile_name: &str,
        path: PathBuf,
    ) -> anyhow::Result<WriterHandle> {
        let name = profile_name.to_string();
        self.execute(move |writers| {
            writers.close(&name)?;
            let writer = ProfileIndexWriter::create_at(&path)?;
            writers.writers.insert(name, (writer, writers.usage_clock));
            Ok(())
        })
        .await?;
        Ok(WriterHandle {
            profile_name: profile_name.to_string(),
            sender: self.sender.clone(),
        })
    }

    pub(super) async fn close(&self, profile_name: &str) -> anyhow::Result<()> {
        let name = profile_name.to_string();
        self.execute(move |writers| writers.close(&name)).await
    }

    pub(super) async fn rollback(&self, profile_name: &str) -> anyhow::Result<()> {
        let name = profile_name.to_string();
        self.execute(move |writers| writers.rollback(&name)).await
    }

    pub(super) async fn apply_and_commit(
        &self,
        profile_name: &str,
        apply: impl FnOnce(&mut ProfileIndexWriter) -> anyhow::Result<()> + Send + 'static,
    ) -> anyhow::Result<()> {
        let name = profile_name.to_string();
        self.execute(move |writers| {
            let writer = writers.get_or_open(&name)?;
            // Application, commit and failure recovery are one indivisible command.
            let result = apply(writer).and_then(|()| writer.commit());
            if let Err(error) = result {
                if let Err(rollback_error) = writers.rollback(&name) {
                    return Err(anyhow::anyhow!(
                        "{error}; writer rollback also failed: {rollback_error}"
                    ));
                }
                return Err(error);
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn finish(self) -> anyhow::Result<()> {
        drop(self.sender);
        self.stopped
            .await
            .map_err(|_| anyhow::anyhow!("Tantivy writer shutdown reply was lost"))?
    }
}

async fn execute<T: Send + 'static>(
    sender: &mpsc::Sender<Command>,
    operation: impl FnOnce(&mut IndexWriterRegistry) -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    let (reply, completion) = oneshot::channel();
    sender
        .send(Box::new(move |writers| {
            if reply.is_closed() {
                return false;
            }
            let result = operation(writers);
            reply.send(result).is_ok()
        }))
        .await
        .map_err(|_| anyhow::anyhow!("Tantivy writer thread is not running"))?;
    completion
        .await
        .map_err(|_| anyhow::anyhow!("Tantivy writer command reply was lost"))?
}

pub(super) struct WriterHandle {
    profile_name: String,
    sender: mpsc::Sender<Command>,
}

impl WriterHandle {
    pub(super) async fn execute<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut ProfileIndexWriter) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let name = self.profile_name.clone();
        execute(&self.sender, move |writers| {
            let (writer, _) = writers
                .writers
                .get_mut(&name)
                .ok_or_else(|| anyhow::anyhow!("Search-index writer for '{name}' is closed"))?;
            operation(writer)
        })
        .await
    }

    pub(super) async fn commit(&self) -> anyhow::Result<()> {
        self.execute(|writer| writer.commit()).await
    }

    pub(super) async fn rollback(&self) -> anyhow::Result<()> {
        let name = self.profile_name.clone();
        execute(&self.sender, move |writers| writers.rollback(&name)).await
    }

    pub(super) async fn finish(self) -> anyhow::Result<()> {
        let name = self.profile_name;
        execute(&self.sender, move |writers| writers.close(&name)).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::{IndexedRow, PreparedIndexBatch};
    use super::*;
    use crate::catalog::shared::row_data::PhysicalRow;
    use std::collections::HashMap;
    use tantivy::{Index, Term};

    fn row(value: &str) -> IndexedRow {
        IndexedRow {
            row_revision: 1,
            deleted: false,
            values: PhysicalRow::from_storage(HashMap::from([(
                "name".to_string(),
                value.to_string(),
            )])),
            link_ids: HashMap::new(),
        }
    }

    fn batch(value: &str) -> PreparedIndexBatch {
        PreparedIndexBatch {
            profile_name: "profile".to_string(),
            table_name: "customers".to_string(),
            table_definition_id: 40,
            row_ids: vec![7],
            rows: vec![(7, row(value))],
            retired_ids: std::collections::HashSet::new(),
            saved_versions: vec![(7, 1, row("original"))],
            started: std::time::Instant::now(),
        }
    }

    async fn install_index(worker: &WriterThread) -> Index {
        worker
            .execute(|writers| {
                let index = Index::create_in_ram(common::search::create_search_schema());
                common::search::register_tokenizers(&index)?;
                let writer = ProfileIndexWriter::from_index(index.clone())?;
                writers.writers.insert("profile".to_string(), (writer, 0));
                Ok(index)
            })
            .await
            .expect("in-memory writer should open")
    }

    #[tokio::test]
    async fn writer_thread_commits_replayed_batches_without_duplicates() {
        let worker = WriterThread::start().unwrap();
        let index = install_index(&worker).await;
        let handle = worker.get_or_open("profile").await.unwrap();
        let caller = std::thread::current().id();
        for _ in 0..2 {
            worker
                .apply_and_commit("profile", move |writer| {
                    assert_ne!(std::thread::current().id(), caller);
                    batch("current").apply(writer)
                })
                .await
                .unwrap();
            let reader = index.reader().unwrap();
            let searcher = reader.searcher();
            assert_eq!(searcher.num_docs(), 2);
            let field = index.schema().get_field(common::search::F_ROW_KEY).unwrap();
            assert_eq!(
                searcher
                    .search(
                        &tantivy::query::TermQuery::new(
                            Term::from_field_text(field, "customers:7"),
                            tantivy::schema::IndexRecordOption::Basic,
                        ),
                        &tantivy::collector::Count,
                    )
                    .unwrap(),
                1
            );
        }
        worker
            .apply_and_commit("profile", |writer| {
                let mut missing = batch("unused");
                missing.rows.clear();
                missing.saved_versions.clear();
                missing.apply(writer)
            })
            .await
            .unwrap();
        assert_eq!(index.reader().unwrap().searcher().num_docs(), 0);
        handle.finish().await.unwrap();
        worker.finish().await.unwrap();
        let _reopened =
            ProfileIndexWriter::from_index(index).expect("shutdown must release the writer lock");
    }

    #[tokio::test]
    async fn retiring_a_row_removes_live_document_while_keeping_saved_versions() {
        let worker = WriterThread::start().unwrap();
        let index = install_index(&worker).await;
        let handle = worker.get_or_open("profile").await.unwrap();
        worker
            .apply_and_commit("profile", |writer| batch("current").apply(writer))
            .await
            .unwrap();
        worker
            .apply_and_commit("profile", |writer| {
                let mut retired = batch("current");
                retired.retired_ids.insert(7);
                retired.apply(writer)
            })
            .await
            .unwrap();
        let row_key = index
            .schema()
            .get_field(common::search::F_ROW_KEY)
            .unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        assert_eq!(searcher.num_docs(), 1);
        assert_eq!(
            searcher
                .search(
                    &tantivy::query::TermQuery::new(
                        Term::from_field_text(row_key, "customers:7"),
                        tantivy::schema::IndexRecordOption::Basic,
                    ),
                    &tantivy::collector::Count,
                )
                .unwrap(),
            0
        );
        assert_eq!(
            searcher
                .search(
                    &tantivy::query::TermQuery::new(
                        Term::from_field_text(
                            row_key,
                            &common::search::saved_version_search_row_key(40, 7, 1),
                        ),
                        tantivy::schema::IndexRecordOption::Basic,
                    ),
                    &tantivy::collector::Count,
                )
                .unwrap(),
            1
        );
        handle.finish().await.unwrap();
        worker.finish().await.unwrap();
    }

    #[tokio::test]
    async fn writer_thread_rolls_back_failed_work_before_next_commit() {
        let worker = WriterThread::start().unwrap();
        let index = install_index(&worker).await;
        let handle = worker.get_or_open("profile").await.unwrap();
        worker
            .apply_and_commit("profile", |writer| batch("committed").apply(writer))
            .await
            .unwrap();
        let result = worker
            .apply_and_commit("profile", |writer| {
                batch("uncommitted").apply(writer)?;
                Err(anyhow::anyhow!("injected batch failure"))
            })
            .await;
        assert!(result.is_err());
        handle.commit().await.unwrap();
        let field = index
            .schema()
            .get_field(common::search::F_ALL_TEXT)
            .unwrap();
        let reader = index.reader().unwrap();
        for (value, expected) in [("committed", 1), ("uncommitted", 0)] {
            assert_eq!(
                reader
                    .searcher()
                    .search(
                        &tantivy::query::TermQuery::new(
                            Term::from_field_text(field, value),
                            tantivy::schema::IndexRecordOption::Basic,
                        ),
                        &tantivy::collector::Count,
                    )
                    .unwrap(),
                expected
            );
        }
        handle.finish().await.unwrap();
        worker.finish().await.unwrap();
    }

    #[tokio::test]
    async fn writer_thread_reports_panics_and_rejects_more_work() {
        let worker = WriterThread::start().unwrap();
        let result: anyhow::Result<()> = worker.execute(|_| panic!("injected worker panic")).await;
        assert!(result.is_err());
        assert!(worker.execute(|_| Ok(())).await.is_err());
        assert!(worker.finish().await.is_err());
    }

    #[tokio::test]
    async fn writer_thread_stops_after_a_lost_reply() {
        let worker = WriterThread::start().unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let sender = worker.sender.clone();
        let request = tokio::spawn(async move {
            execute(&sender, move |_| {
                let _ = started_tx.send(());
                release_rx.recv().unwrap();
                Ok(())
            })
            .await
        });
        started_rx.await.unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        release_tx.send(()).unwrap();
        worker.finish().await.unwrap();
    }
}
