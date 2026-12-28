//! A request keeps to one connection. If it asked for a second one while it has
//! the first, a few such requests at once would wait for each other until all of
//! them gave up, however many connections there are.

use common::proto::kompress::tables_data::{ImportLinkMatch, import_link_match::By};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use super::*;

async fn fixture(options: PgPoolOptions, connection: PgConnectOptions) -> Fixture {
    let pool = options
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect_with(connection)
        .await
        .unwrap();
    let fixture = Fixture::new(pool).await;
    fixture
        .define("customer", vec![column("number", "text")])
        .await;
    fixture
        .define("sale", vec![column("customer", "link(customer)")])
        .await;
    fixture
}

#[sqlx::test(migrations = false)]
async fn staging_rows_linked_by_a_column(options: PgPoolOptions, connection: PgConnectOptions) {
    let fixture = fixture(options, connection).await;
    let pool = fixture.pool.pool();
    let id = import::begin(pool, Uuid::nil(), PROFILE).await.unwrap();
    let revision =
        sqlx::query_scalar("SELECT import_revision FROM table_definitions WHERE id = $1")
            .bind(fixture.ids("sale").await.1)
            .fetch_one(pool)
            .await
            .unwrap();
    let row = TableDataImportRow {
        link_matches: vec![ImportLinkMatch {
            link_column: "customer".into(),
            by: Some(By::TargetColumn("number".into())),
        }],
        ..import_row([("customer", text("K1"))])
    };
    import::stage(pool, id, Uuid::nil(), "sale", revision, vec![row])
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
async fn deleting_a_row_in_a_larger_write(options: PgPoolOptions, connection: PgConnectOptions) {
    let fixture = fixture(options, connection).await;
    let customer = fixture
        .insert("customer", vec![("number", text("K1"))])
        .await;
    let request = DeleteTableDataRequest {
        profile_name: PROFILE.into(),
        table_name: "customer".into(),
        record_id: customer,
        expected_revision: fixture.revision("customer", customer).await,
    };
    let mut batch = fixture.batch().await;
    batch.delete(request, Uuid::nil()).await.unwrap();
    batch.commit().await.unwrap();
}
