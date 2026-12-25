use super::*;
use crate::{
    catalog::shared::schema_qualifier::qualified_table_name,
    modules::{
        connect_tables::{SetupService, setup},
        xml::{self, service},
    },
};
use api::connect_tables_setup_server::ConnectTablesSetup;
use common::proto::kompress::tables_data::GetTableDataRequest;
use uuid::Uuid;

#[sqlx::test(migrations = false)]
#[ignore = "requires the private fiscal blueprint supplied by CONNECT_ERP"]
#[serial_test::serial]
async fn receipt_preset_from_put_to_allow(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), receive_preset(pool))
        .await
        .unwrap();
}

async fn receive_preset(pool: PgPool) {
    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    setup::tests::import_year(&db, writer.actor, YEAR).await;
    let admin: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(&db)
        .await
        .unwrap();
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let setup = SetupService { db: db.clone() };
    let preset = setup
        .list_presets(request(
            admin,
            api::ConnectionsRequest {
                profile: YEAR.into(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .connections
        .pop()
        .unwrap();
    let put = api::PutConnectionRequest {
        connection: Some(preset),
        ..Default::default()
    };
    assert_eq!(
        setup
            .put_connection(request(actor, put.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let saved = setup
        .put_connection(request(admin, put))
        .await
        .unwrap()
        .into_inner();

    // Only the VAT identifier is present in this invoice, in a child row.
    sqlx::query(
        "INSERT INTO company_directory (schema_id, name, country_code, vat_id)
                 SELECT id, 'Supplier', 'AT', 'ATU12345678' FROM schemas WHERE name = 'global'",
    )
    .execute(&db)
    .await
    .unwrap();
    let xml = include_str!("../../../einvoicing/tests/database/ipostar/fixtures/foreign.xml")
        .replace("{DIC}", "2020000001")
        .replace("{NUMBER}", "Receipt-1");
    let template = service::template(&db, "global", "Peppol invoice (received)")
        .await
        .unwrap();
    let imported = service::import(&db, &indexer, &writer, "global", &template, &xml)
        .await
        .unwrap();
    let source = imported.record.expect("imported invoice").record_id;
    let group = &saved.groups[1];
    let items = qualified_table_name(YEAR, &group.targets[0].table.as_ref().unwrap().name);
    let item: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {items} DEFAULT VALUES RETURNING id"
    )))
    .fetch_one(&db)
    .await
    .unwrap();
    let f = Fixture {
        api: ReviewService { db, indexer },
        actor,
    };
    let mut review = api::ReviewRequest {
        profile: YEAR.into(),
        connection: saved.name,
        source,
        answers: vec![],
    };
    let initial = f.preview(&review).await.unwrap();
    assert!(!initial.complete);
    let line = initial
        .rows
        .iter()
        .find(|row| row.group == group.key)
        .unwrap();
    review.answers.push(api::Answer {
        group: group.key.clone(),
        source_row: line.source_row,
        rows: [("item".into(), item)].into(),
        inputs: [("pieces".into(), Cell::Decimal(dec!(2)).to_proto())].into(),
        ..Default::default()
    });
    let shown = f.preview(&review).await.unwrap();
    assert!(shown.complete, "{shown:?}");
    let result = f.allow(&review, &shown).await.unwrap();
    assert_eq!(result.rows.len(), 4);
    let receipt = &group.targets[2];
    let row = result
        .rows
        .iter()
        .find(|row| row.table == receipt.table)
        .unwrap();
    let data = tables_data::get_table_data(
        &f.api.db,
        GetTableDataRequest {
            profile_name: YEAR.into(),
            table_name: receipt.table.as_ref().unwrap().name.clone(),
            id: row.row,
        },
    )
    .await
    .unwrap()
    .data;
    assert_eq!(
        data[&group.link_back.as_ref().unwrap().name],
        line.source_row.to_string()
    );
    assert_eq!(data[&receipt.pairs[1].column.as_ref().unwrap().name], "4");
    assert_eq!(
        data[&receipt.pairs[2].column.as_ref().unwrap().name],
        "5.00"
    );
}
