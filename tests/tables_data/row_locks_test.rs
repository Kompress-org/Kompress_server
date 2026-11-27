use std::collections::HashMap;

use common::proto::komp_ac::common::{CellValue as Value, cell_value::Kind};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::{
    ArchiveTableDataRequest, DeleteTableDataRequest, GetTableDataRequest, PostTableDataRequest,
    PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::post_table_definition;
use server::tables_data::row_locks::{
    RowLockLevel, RowLockRecord, RowLockSpec, acquire_row_lock, list_row_locks, release_row_lock,
};
use server::tables_data::{
    delete_table_data, get_table_data, post_table_data, put_table_data, snapshot_row_version,
};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::common::{link_cell, setup_isolated_db, test_profile_name};

type Indexer = mpsc::Sender<server::search::IndexCommand>;

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn integer(value: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(value)),
    }
}

fn suffixed(name: &str) -> String {
    format!("{name}_{}", &Uuid::new_v4().simple().to_string()[..8])
}

struct Fixture {
    pool: DatabaseContext,
    profile: String,
    indexer: Indexer,
    _indexer_rx: mpsc::Receiver<server::search::IndexCommand>,
}

impl Fixture {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        let (indexer, _indexer_rx) = mpsc::channel(256);
        Self {
            pool,
            profile,
            indexer,
            _indexer_rx,
        }
    }

    async fn define(&self, table: &str, columns: Vec<ColumnDefinition>) {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn post(&self, table: &str, data: Vec<(&str, Value)>) -> Result<i64, Status> {
        post_table_data(
            &self.pool,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                data: data
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value))
                    .collect(),
            },
            &self.indexer,
        )
        .await
        .map(|response| response.inserted_id)
    }

    async fn put(&self, table: &str, id: i64, data: Vec<(&str, Value)>) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        put_table_data(
            &self.pool,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                data: data
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value))
                    .collect(),
                expected_revision,
            },
            &self.indexer,
        )
        .await
        .map(|_| ())
    }

    async fn delete(&self, table: &str, id: i64) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        delete_table_data(
            &self.pool,
            DeleteTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                record_id: id,
                expected_revision,
            },
            &self.indexer,
            None,
        )
        .await
        .map(|_| ())
    }

    async fn snapshot(&self, table: &str, id: i64) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        snapshot_row_version(
            &self.pool,
            ArchiveTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                expected_revision,
            },
            Uuid::nil(),
        )
        .await
        .map(|_| ())
    }

    async fn read(&self, table: &str, id: i64, column: &str) -> String {
        get_table_data(
            &self.pool,
            GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
            },
        )
        .await
        .unwrap()
        .data[column]
            .clone()
    }

    fn relation(&self, table: &str) -> String {
        format!("\"{}\".\"{}\"", self.profile, table)
    }

    async fn revision(&self, table: &str, id: i64) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1",
            self.relation(table)
        )))
        .bind(id)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn freeze_state(&self, table: &str, id: i64) -> String {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT freeze_state FROM {} WHERE id = $1",
            self.relation(table)
        )))
        .bind(id)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn ids(&self, table: &str) -> (i64, i64) {
        let table_definition_id = sqlx::query_scalar(
            "SELECT definition.id FROM table_definitions definition \
             JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
             WHERE schema_meta.name = $1 AND definition.table_name = $2",
        )
        .bind(&self.profile)
        .bind(table)
        .fetch_one(&*self.pool)
        .await
        .unwrap();
        let schema_id = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(&self.profile)
            .fetch_one(&*self.pool)
            .await
            .unwrap();
        (schema_id, table_definition_id)
    }

    async fn physical(&self, table: &str, alias: &str) -> String {
        let (_, table_definition_id) = self.ids(table).await;
        sqlx::query_scalar(
            "SELECT physical_name FROM table_definition_columns \
             WHERE table_definition_id = $1 AND display_name = $2",
        )
        .bind(table_definition_id)
        .bind(alias)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn acquire(
        &self,
        table: &str,
        row_id: i64,
        spec: RowLockSpec,
    ) -> Result<RowLockRecord, Status> {
        let (schema_id, table_definition_id) = self.ids(table).await;
        let source = server::catalog::shared::table_source::load(&*self.pool, table_definition_id)
            .await
            .unwrap();
        let mut tx = self.pool.begin().await.unwrap();
        let record = acquire_row_lock(
            &mut tx,
            &source,
            schema_id,
            table_definition_id,
            row_id,
            spec,
        )
        .await?;
        tx.commit().await.unwrap();
        Ok(record)
    }

    async fn release(&self, table: &str, row_id: i64, owner_ref: &str) -> Result<(), Status> {
        let (schema_id, table_definition_id) = self.ids(table).await;
        let source = server::catalog::shared::table_source::load(&*self.pool, table_definition_id)
            .await
            .unwrap();
        let mut tx = self.pool.begin().await.unwrap();
        release_row_lock(
            &mut tx,
            &source,
            schema_id,
            table_definition_id,
            row_id,
            "tests",
            owner_ref,
        )
        .await?;
        tx.commit().await.unwrap();
        Ok(())
    }

    async fn locks(&self, table: &str, row_id: i64) -> Vec<RowLockRecord> {
        let (schema_id, table_definition_id) = self.ids(table).await;
        let mut tx = self.pool.begin().await.unwrap();
        list_row_locks(&mut tx, schema_id, table_definition_id, row_id)
            .await
            .unwrap()
    }

    async fn raw(&self, sql: String, id: i64) -> Result<u64, sqlx::Error> {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .execute(&*self.pool)
            .await
            .map(|result| result.rows_affected())
    }
}

fn spec(owner_ref: &str, lock_level: RowLockLevel) -> RowLockSpec {
    RowLockSpec {
        owner_module: "tests".into(),
        owner_ref: owner_ref.into(),
        lock_level,
        locked_columns: Vec::new(),
        allow_projection_columns: Vec::new(),
        locked_by: None,
        reason: "issued".into(),
    }
}

fn assert_refused<T: std::fmt::Debug>(result: Result<T, Status>) {
    let error = result.expect_err("a locked row must refuse the write");
    assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
}

fn assert_trigger_refused<T: std::fmt::Debug>(result: Result<T, sqlx::Error>) {
    let error = result.expect_err("the immutability trigger must refuse the write");
    assert_eq!(
        error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("55000"),
        "{error:?}"
    );
}

async fn notes(fixture: &Fixture) -> (String, i64) {
    let notes = suffixed("notes");
    fixture
        .define(
            &notes,
            vec![column("title", "text"), column("memo", "text")],
        )
        .await;
    let id = fixture
        .post(
            &notes,
            vec![("title", text("Draft")), ("memo", text("first"))],
        )
        .await
        .unwrap();
    (notes, id)
}

#[tokio::test]
async fn frozen_lock_blocks_api_writes_and_raw_sql() {
    let fixture = Fixture::new().await;
    let (notes, id) = notes(&fixture).await;
    fixture
        .acquire(&notes, id, spec("invoice-1", RowLockLevel::Frozen))
        .await
        .unwrap();
    assert_eq!(fixture.freeze_state(&notes, id).await, "frozen");

    assert_refused(
        fixture
            .put(&notes, id, vec![("memo", text("changed"))])
            .await,
    );
    assert_refused(fixture.delete(&notes, id).await);
    assert_refused(fixture.snapshot(&notes, id).await);

    let relation = fixture.relation(&notes);
    let memo = fixture.physical(&notes, "memo").await;
    assert_trigger_refused(
        fixture
            .raw(
                format!("UPDATE {relation} SET \"{memo}\" = 'raw' WHERE id = $1"),
                id,
            )
            .await,
    );
    assert_trigger_refused(
        fixture
            .raw(
                format!("UPDATE {relation} SET deleted = TRUE WHERE id = $1"),
                id,
            )
            .await,
    );
    assert_trigger_refused(
        fixture
            .raw(
                format!("UPDATE {relation} SET freeze_state = 'open' WHERE id = $1"),
                id,
            )
            .await,
    );
    assert_trigger_refused(
        fixture
            .raw(format!("DELETE FROM {relation} WHERE id = $1"), id)
            .await,
    );
    assert_eq!(fixture.read(&notes, id, "memo").await, "first");
}

#[tokio::test]
async fn open_rows_refuse_a_raw_freeze_state_change() {
    let fixture = Fixture::new().await;
    let (notes, id) = notes(&fixture).await;
    let relation = fixture.relation(&notes);
    assert_trigger_refused(
        fixture
            .raw(
                format!("UPDATE {relation} SET freeze_state = 'frozen' WHERE id = $1"),
                id,
            )
            .await,
    );
    assert_eq!(fixture.freeze_state(&notes, id).await, "open");
}

#[tokio::test]
async fn a_row_reopens_only_when_its_last_frozen_lock_is_released() {
    let fixture = Fixture::new().await;
    let (notes, id) = notes(&fixture).await;
    fixture
        .acquire(&notes, id, spec("owner_a", RowLockLevel::Frozen))
        .await
        .unwrap();
    fixture
        .acquire(&notes, id, spec("owner_b", RowLockLevel::Frozen))
        .await
        .unwrap();
    assert_eq!(fixture.locks(&notes, id).await.len(), 2);

    fixture.release(&notes, id, "owner_a").await.unwrap();
    assert_eq!(fixture.freeze_state(&notes, id).await, "frozen");
    assert_refused(
        fixture
            .put(&notes, id, vec![("memo", text("changed"))])
            .await,
    );

    fixture.release(&notes, id, "owner_b").await.unwrap();
    assert_eq!(fixture.freeze_state(&notes, id).await, "open");
    assert!(fixture.locks(&notes, id).await.is_empty());
    fixture
        .put(&notes, id, vec![("memo", text("changed"))])
        .await
        .unwrap();
    assert_eq!(fixture.read(&notes, id, "memo").await, "changed");
}

#[tokio::test]
async fn a_column_lock_guards_its_columns_and_deletion_only() {
    let fixture = Fixture::new().await;
    let (notes, id) = notes(&fixture).await;
    let title = fixture.physical(&notes, "title").await;
    fixture
        .acquire(
            &notes,
            id,
            RowLockSpec {
                locked_columns: vec![title],
                ..spec("match-1", RowLockLevel::Columns)
            },
        )
        .await
        .unwrap();
    assert_eq!(fixture.freeze_state(&notes, id).await, "open");

    assert_refused(
        fixture
            .put(&notes, id, vec![("title", text("Final"))])
            .await,
    );
    assert_refused(fixture.delete(&notes, id).await);
    fixture
        .put(&notes, id, vec![("memo", text("still editable"))])
        .await
        .unwrap();
    assert_eq!(fixture.read(&notes, id, "memo").await, "still editable");
    assert_eq!(fixture.read(&notes, id, "title").await, "Draft");
}

#[tokio::test]
async fn a_column_lock_rejects_an_unknown_or_system_column() {
    let fixture = Fixture::new().await;
    let (notes, id) = notes(&fixture).await;
    for column in ["title", "freeze_state", "deleted"] {
        let error = fixture
            .acquire(
                &notes,
                id,
                RowLockSpec {
                    locked_columns: vec![column.to_string()],
                    ..spec("bad", RowLockLevel::Columns)
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{column}: {error:?}");
    }
}

async fn goods_and_moves(fixture: &Fixture) -> (String, String) {
    let goods = suffixed("goods");
    let moves = suffixed("moves");
    fixture
        .define(
            &goods,
            vec![
                column("name", "text"),
                ColumnDefinition {
                    quantity_ledger: true,
                    ..column("stock", "int")
                },
            ],
        )
        .await;
    fixture
        .define(
            &moves,
            vec![
                column("goods", &format!("link({goods})")),
                ColumnDefinition {
                    ledger_postings: vec![LedgerPostingDefinition {
                        link_column: "goods".to_string(),
                        target_column: "stock".to_string(),
                        date_column: String::new(),
                        direction: LedgerPostingDirection::Add.into(),
                    }],
                    ..column("quantity", "int")
                },
            ],
        )
        .await;
    (goods, moves)
}

#[tokio::test]
async fn a_frozen_row_accepts_only_allowlisted_ledger_projections() {
    let fixture = Fixture::new().await;
    let (goods, moves) = goods_and_moves(&fixture).await;
    let stock = fixture.physical(&goods, "stock").await;
    let name = fixture.physical(&goods, "name").await;
    let open_stock = fixture
        .post(&goods, vec![("name", text("Chair"))])
        .await
        .unwrap();
    let closed_stock = fixture
        .post(&goods, vec![("name", text("Table"))])
        .await
        .unwrap();
    fixture
        .acquire(
            &goods,
            open_stock,
            RowLockSpec {
                allow_projection_columns: vec![stock.clone()],
                ..spec("inventory-1", RowLockLevel::Frozen)
            },
        )
        .await
        .unwrap();
    fixture
        .acquire(
            &goods,
            closed_stock,
            spec("inventory-2", RowLockLevel::Frozen),
        )
        .await
        .unwrap();

    fixture
        .post(
            &moves,
            vec![("goods", link_cell(open_stock)), ("quantity", integer(3))],
        )
        .await
        .unwrap();
    assert_eq!(fixture.read(&goods, open_stock, "stock").await, "3");
    assert_eq!(fixture.freeze_state(&goods, open_stock).await, "frozen");

    assert_refused(
        fixture
            .post(
                &moves,
                vec![("goods", link_cell(closed_stock)), ("quantity", integer(3))],
            )
            .await,
    );
    assert_refused(
        fixture
            .put(&goods, open_stock, vec![("name", text("Renamed"))])
            .await,
    );

    // The trigger opens exactly the allowlisted columns, and only while the
    // projection setting is in place.
    let relation = fixture.relation(&goods);
    let mut tx = fixture.pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT set_config('komp_ac.allowed_frozen_columns', '{stock}', true)"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_trigger_refused(
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {relation} SET \"{name}\" = 'raw' WHERE id = $1"
        )))
        .bind(open_stock)
        .execute(&mut *tx)
        .await,
    );
    tx.rollback().await.unwrap();
    let mut tx = fixture.pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT set_config('komp_ac.allowed_frozen_columns', '{stock}', true)"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {relation} SET \"{stock}\" = 4 WHERE id = $1"
    )))
    .bind(open_stock)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    assert_trigger_refused(
        fixture
            .raw(
                format!("UPDATE {relation} SET \"{stock}\" = 4 WHERE id = $1"),
                open_stock,
            )
            .await,
    );
}

#[tokio::test]
async fn a_sealed_row_and_its_lock_are_permanent() {
    let fixture = Fixture::new().await;
    let (goods, moves) = goods_and_moves(&fixture).await;
    let id = fixture
        .post(&goods, vec![("name", text("Chair"))])
        .await
        .unwrap();
    fixture
        .acquire(&goods, id, spec("ledger-close", RowLockLevel::Sealed))
        .await
        .unwrap();
    assert_eq!(fixture.freeze_state(&goods, id).await, "sealed");

    assert_refused(
        fixture
            .put(&goods, id, vec![("name", text("Renamed"))])
            .await,
    );
    assert_refused(fixture.delete(&goods, id).await);
    assert_refused(fixture.snapshot(&goods, id).await);
    assert_refused(
        fixture
            .post(
                &moves,
                vec![("goods", link_cell(id)), ("quantity", integer(1))],
            )
            .await,
    );
    assert_refused(fixture.release(&goods, id, "ledger-close").await);
    assert_refused(
        fixture
            .acquire(&goods, id, spec("ledger-close", RowLockLevel::Frozen))
            .await,
    );

    let relation = fixture.relation(&goods);
    let name = fixture.physical(&goods, "name").await;
    assert_trigger_refused(
        fixture
            .raw(
                format!("UPDATE {relation} SET \"{name}\" = 'raw' WHERE id = $1"),
                id,
            )
            .await,
    );
    assert_trigger_refused(
        fixture
            .raw(format!("DELETE FROM {relation} WHERE id = $1"), id)
            .await,
    );
    let (schema_id, table_definition_id) = fixture.ids(&goods).await;
    let lock_target = format!(
        "schema_id = {schema_id} AND table_definition_id = {table_definition_id} AND row_id = $1"
    );
    assert_trigger_refused(
        fixture
            .raw(
                format!("UPDATE table_row_locks SET reason = 'raw' WHERE {lock_target}"),
                id,
            )
            .await,
    );
    assert_trigger_refused(
        fixture
            .raw(
                format!("DELETE FROM table_row_locks WHERE {lock_target}"),
                id,
            )
            .await,
    );
    assert_trigger_refused(
        sqlx::query("TRUNCATE table_row_locks")
            .execute(&*fixture.pool)
            .await,
    );
    assert_eq!(fixture.locks(&goods, id).await.len(), 1);
    assert_eq!(fixture.read(&goods, id, "name").await, "Chair");
}
