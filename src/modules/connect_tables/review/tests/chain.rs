use super::*;
use crate::{db::DatabaseContext, modules::connect_tables::setup};
use common::proto::kompress::{table_definition as td, tables_data as rows};
use serde_json::json;
use tokio::sync::mpsc;
use uuid::Uuid;

const PROFILE: &str = "chain_profile";
const TABLES: usize = 12;

struct Chain {
    db: DatabaseContext,
    indexer: mpsc::Sender<crate::search::IndexCommand>,
    actor: Uuid,
}

async fn setup_chain(pool: PgPool, last_name_type: &str) -> Chain {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let actor = fixture::reviewer(&db).await;
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(PROFILE)
        .execute(&db)
        .await
        .unwrap();
    crate::capabilities::runtime::configuration::set_configuration(
        &db,
        td::SetModuleConfigurationRequest {
            scope: Some(td::ModuleScope {
                target: Some(td::module_scope::Target::ProfileName(PROFILE.into())),
            }),
            enabled_modules: vec!["connect_tables".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    for i in 0..TABLES {
        let name = format!("chain_{i}");
        let name_type = if i + 1 == TABLES {
            last_name_type
        } else {
            "text"
        };
        if i == 0 {
            fixture::table(&db, PROFILE, &name, &[("Name", name_type)]).await;
        } else {
            let prev = format!("link(chain_{})", i - 1);
            fixture::table(&db, PROFILE, &name, &[("Name", name_type), ("Prev", &prev)]).await;
        }
    }

    for i in 0..TABLES - 1 {
        let source = format!("chain_{i}");
        let target = format!("chain_{}", i + 1);
        let def: api::Connection = serde_json::from_value(json!({
            "name": format!("c_{i}"),
            "profile": PROFILE,
            "source": {"name": source},
            "follow": true,
            "groups": [{
                "key": "g",
                "label": "g",
                "main": "t",
                "targets": [{
                    "key": "t",
                    "label": "t",
                    "table": {"name": target},
                    "can_create": true,
                    "pairs": [
                        {"column": {"name": "Prev"}, "value": {"kind": {"ThisRecord": {}}}},
                        {"column": {"name": "Name"}, "value": {"kind": {"Source": {"table": {"name": source}, "name": "Name"}}}}
                    ]
                }]
            }]
        }))
        .unwrap();
        let mut tx = db.begin().await.unwrap();
        setup::put(&mut tx, def, "").await.unwrap();
        tx.commit().await.unwrap();
    }

    let (indexer, _) = mpsc::channel(64);
    Chain { db, indexer, actor }
}

// `make test` runs with a 16 MB stack; drive the save on a 2 MB thread so a
// deep stack regression still overflows here.
async fn on_two_mb_stack<T, F>(make: impl FnOnce() -> F + Send + 'static) -> T
where
    T: Send + 'static,
    F: std::future::Future<Output = T>,
{
    let handle = tokio::runtime::Handle::current();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let thread = std::thread::Builder::new()
        .name("chain-2mb".into())
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let value = handle.block_on(make());
            let _ = done_tx.send(value);
        })
        .unwrap();
    let received = done_rx.await;
    thread.join().unwrap();
    received.unwrap()
}

impl Chain {
    async fn post(&self, table: &str, value: &str) -> Result<rows::PostTableDataResponse> {
        let db = self.db.clone();
        let indexer = self.indexer.clone();
        let actor = self.actor;
        let table = table.to_string();
        let value = value.to_string();
        on_two_mb_stack(move || async move {
            tables_data::operations::post_table_data::post_table_data_idempotent_for_timezone(
                &db,
                rows::PostTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: table,
                    data: common::cell_input::value_writes([(
                        "Name".into(),
                        text(&value).to_proto(),
                    )]),
                },
                actor,
                Uuid::new_v4(),
                &indexer,
                "UTC",
                None,
            )
            .await
        })
        .await
    }

    async fn put(
        &self,
        table: &str,
        id: i64,
        expected_revision: i64,
        value: &str,
    ) -> Result<rows::PutTableDataResponse> {
        let db = self.db.clone();
        let indexer = self.indexer.clone();
        let actor = self.actor;
        let table = table.to_string();
        let value = value.to_string();
        on_two_mb_stack(move || async move {
            tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
                &db,
                rows::PutTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: table,
                    id,
                    expected_revision,
                    data: common::cell_input::value_writes([(
                        "Name".into(),
                        text(&value).to_proto(),
                    )]),
                },
                actor,
                &indexer,
                "UTC",
                None,
            )
            .await
        })
        .await
    }

    async fn delete(&self, table: &str, id: i64, expected_revision: i64) -> Result<()> {
        let db = self.db.clone();
        let indexer = self.indexer.clone();
        let actor = self.actor;
        let table = table.to_string();
        on_two_mb_stack(move || async move {
            tables_data::operations::delete_table_data::delete_table_data(
                &db,
                rows::DeleteTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: table,
                    record_id: id,
                    expected_revision,
                },
                &indexer,
                Some(actor),
            )
            .await?;
            Ok(())
        })
        .await
    }

    async fn get(&self, table: &str, id: i64) -> rows::GetTableDataResponse {
        tables_data::get_table_data(
            &self.db,
            rows::GetTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                id,
            },
        )
        .await
        .unwrap()
    }

    async fn active_ids(&self, index: usize) -> Vec<i64> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {PROFILE}.chain_{index} WHERE NOT deleted ORDER BY id"
        )))
        .fetch_all(&self.db)
        .await
        .unwrap()
    }

    async fn total_rows(&self, index: usize) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {PROFILE}.chain_{index}"
        )))
        .fetch_one(&self.db)
        .await
        .unwrap()
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn long_chain_fits_a_normal_stack(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), run_long_chain(pool))
        .await
        .unwrap();
}

async fn run_long_chain(pool: PgPool) {
    let chain = setup_chain(pool, "text").await;
    let first = chain.post("chain_0", "initial").await.unwrap();
    for i in 0..TABLES {
        assert_eq!(chain.active_ids(i).await.len(), 1, "table chain_{i}");
    }
    let last_id = chain.active_ids(TABLES - 1).await[0];
    assert_eq!(
        chain.get(&format!("chain_{}", TABLES - 1), last_id).await.data["Name"],
        "initial"
    );

    let updated = chain
        .put("chain_0", first.inserted_id, first.record_revision, "updated")
        .await
        .unwrap();
    for i in 0..TABLES {
        assert_eq!(chain.active_ids(i).await.len(), 1, "table chain_{i}");
    }
    assert_eq!(
        chain.get(&format!("chain_{}", TABLES - 1), last_id).await.data["Name"],
        "updated"
    );

    chain
        .delete("chain_0", first.inserted_id, updated.record_revision)
        .await
        .unwrap();
    for i in 0..TABLES {
        assert!(chain.active_ids(i).await.is_empty(), "table chain_{i}");
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn refused_save_at_the_end_leaves_nothing(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), run_refused_chain(pool))
        .await
        .unwrap();
}

async fn run_refused_chain(pool: PgPool) {
    let chain = setup_chain(pool, "email_address").await;
    let last = format!("chain_{}", TABLES - 1);
    let expected = chain.post(&last, "not-an-email").await.unwrap_err();
    assert_eq!(expected.code(), Code::InvalidArgument);

    let error = chain.post("chain_0", "not-an-email").await.unwrap_err();
    assert_eq!(error.code(), expected.code());
    assert_eq!(
        error.message(),
        format!("The change cannot be saved because of a new record in {last}.\n{}", expected.message())
    );
    for i in 0..TABLES {
        assert_eq!(chain.total_rows(i).await, 0, "table chain_{i}");
    }
}
