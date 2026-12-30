use super::*;
use crate::capabilities::RowOptions;
use crate::catalog::shared::table_resolution::resolve_visible_table;
use crate::db::DatabaseContext;
use crate::table_definition::post_table_definition;
use crate::table_script::post_table_script;
use crate::tables_data::{
    operations::{
        post_table_data::{IncomingRow, TransactionalInsert},
        row_batch::RowBatch,
    },
    write_transaction,
};
use common::proto::kompress::{
    common::{CellValue, CellWrite, LinkValue, cell_value::Kind, cell_write::Operation},
    table_definition::{
        ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection, LinkMode,
        PostTableDefinitionRequest,
    },
    table_script::{PostTableScriptRequest, ScriptEnforcement},
};
use uuid::Uuid;

#[test]
fn traversal_visits_a_cycle_once_and_refuses_an_oversized_graph() {
    let mut traversal = Traversal::default();
    let a = traversal.live(1, 1).unwrap();
    let b = traversal.live(2, 1).unwrap();
    traversal.connect(a, b, "customer", false);
    traversal.connect(b, a, "invoice", false);
    assert_eq!(traversal.live(1, 1).unwrap(), a);
    assert_eq!(traversal.pending.len(), 2);
    for id in 3..=MAX_MEMBERS as i64 {
        traversal.live(id, 1).unwrap();
    }
    assert_eq!(traversal.live(2, 1).unwrap(), b);
    assert_eq!(
        traversal.live(2, 2).unwrap_err().code(),
        Code::ResourceExhausted
    );
}

const PROFILE: &str = "version_data";

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

async fn define(
    db: &DatabaseContext,
    table: &str,
    columns: Vec<ColumnDefinition>,
) -> ResolvedTable {
    post_table_definition(
        db,
        PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            columns,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    resolve_visible_table(db.pool(), PROFILE, table)
        .await
        .unwrap()
}

fn link(id: i64) -> Kind {
    Kind::Link(LinkValue { id, version: None })
}

async fn write(
    db: &DatabaseContext,
    table: &str,
    edit: Option<(i64, i64)>,
    fields: &[(&str, Kind)],
) -> i64 {
    let data = fields
        .iter()
        .map(|(key, value)| {
            (
                key.to_string(),
                CellWrite {
                    operation: Some(Operation::Value(CellValue {
                        kind: Some(value.clone()),
                    })),
                },
            )
        })
        .collect();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(100);
    let mut batch = RowBatch::begin(db, &indexer, RowOptions::new(Default::default(), vec![]))
        .await
        .unwrap();
    let id = if let Some((id, expected_revision)) = edit {
        batch
            .update(
                wire::PutTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: table.into(),
                    id,
                    expected_revision,
                    data,
                },
                Uuid::nil(),
                "UTC",
                None,
                false,
                &[],
            )
            .await
            .unwrap();
        id
    } else {
        batch
            .insert(TransactionalInsert {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                row: IncomingRow::Public(data),
                actor: Uuid::nil(),
                user_timezone: "UTC".into(),
                phone_country: None,
            })
            .await
            .unwrap()
    };
    batch.commit().await.unwrap();
    id
}

async fn capture(
    db: &DatabaseContext,
    target: &ResolvedTable,
    row: i64,
) -> wire::RecordVersionGraph {
    let mut tx = write_transaction::begin(db.pool()).await.unwrap();
    let (saved, revision) = graph(&mut tx, target.schema_id, target, row, None)
        .await
        .unwrap();
    assert_eq!(saved.members[0].row_revision, revision);
    tx.rollback().await.unwrap();
    wire::RecordVersionGraph::decode(saved.encode_to_vec().as_slice()).unwrap()
}

fn value(member: &wire::VersionMember, column: &str) -> Kind {
    member
        .fields
        .iter()
        .find(|f| f.name == column)
        .unwrap()
        .value
        .as_ref()
        .unwrap()
        .kind
        .clone()
        .unwrap()
}

#[sqlx::test(migrations = false)]
async fn version_keeps_accepted_and_effective_links_after_the_product_changes(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    define(&db, "product", vec![column("price", "int")]).await;
    let invoice = define(
        &db,
        "invoice",
        vec![
            ColumnDefinition {
                link_mode: LinkMode::Copied.into(),
                ..column("accepted", "link(product)")
            },
            ColumnDefinition {
                link_mode: LinkMode::Lookup.into(),
                ..column("current", "link(product)")
            },
        ],
    )
    .await;
    let product = write(&db, "product", None, &[("price", Kind::Integer(10))]).await;
    let row = write(
        &db,
        "invoice",
        None,
        &[("accepted", link(product)), ("current", link(product))],
    )
    .await;
    write(
        &db,
        "product",
        Some((product, 1)),
        &[("price", Kind::Integer(15))],
    )
    .await;
    let saved = capture(&db, &invoice, row).await;
    write(
        &db,
        "product",
        Some((product, 2)),
        &[("price", Kind::Integer(20))],
    )
    .await;
    let price = |column: &str, baseline: bool| {
        let relation = saved.members[0]
            .relations
            .iter()
            .find(|link| !link.incoming && link.column == column && link.baseline == baseline)
            .unwrap();
        value(&saved.members[relation.member_index as usize], "price")
    };
    assert_eq!(price("accepted", true), Kind::Integer(10));
    assert_eq!(price("current", true), Kind::Integer(10));
    assert_eq!(price("accepted", false), Kind::Integer(10));
    assert_eq!(price("current", false), Kind::Integer(15));
    let now = capture(&db, &invoice, row).await;
    assert_eq!(now.members[0].row_revision, saved.members[0].row_revision);
    assert_eq!(
        value(
            now.members
                .iter()
                .find(|m| !m.baseline && m.table_name == "product")
                .unwrap(),
            "price"
        ),
        Kind::Integer(20)
    );
}

#[sqlx::test(migrations = false)]
async fn version_captures_related_steel_inputs_and_ledger_movements_only_for_the_selected_product(
    pool: sqlx::PgPool,
) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let product = define(
        &db,
        "product",
        vec![
            column("name", "text"),
            column("total", "int"),
            ColumnDefinition {
                quantity_ledger: true,
                ..column("stock", "int")
            },
        ],
    )
    .await;
    define(
        &db,
        "movement",
        vec![
            column("product", "link(product)"),
            ColumnDefinition {
                ledger_postings: vec![LedgerPostingDefinition {
                    link_column: "product".into(),
                    target_column: "stock".into(),
                    direction: LedgerPostingDirection::Add.into(),
                    ..Default::default()
                }],
                ..column("quantity", "int")
            },
        ],
    )
    .await;
    let script = r#"(steel_related_aggregate "sum" "movement" "quantity" "movement")"#;
    post_table_script(
        &db,
        PostTableScriptRequest {
            table_definition_id: product.table_definition_id,
            target_column: "total".into(),
            script: script.into(),
            enforcement: ScriptEnforcement::Strict.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let selected = write(
        &db,
        "product",
        None,
        &[("name", Kind::Text("pencil".into()))],
    )
    .await;
    let other = write(&db, "product", None, &[("name", Kind::Text("pen".into()))]).await;
    for (product, quantity) in [(selected, 2), (other, 10), (selected, 3)] {
        write(
            &db,
            "movement",
            None,
            &[
                ("product", link(product)),
                ("quantity", Kind::Integer(quantity)),
            ],
        )
        .await;
    }
    let saved = capture(&db, &product, selected).await;
    let root = &saved.members[0];
    assert_eq!(value(root, "stock"), Kind::Integer(5));
    assert_eq!(value(root, "total"), Kind::Integer(5));
    assert_eq!(root.movements.len(), 2);
    assert!(root.movements.iter().all(|entry| entry.entry_id.is_some()));
    let computation = &root.calculations[0];
    assert_eq!(computation.formula, script);
    let quantities = computation
        .contributor_indices
        .iter()
        .map(|&index| {
            let item = &saved.members[index as usize];
            assert!(!item.baseline);
            value(item, "quantity")
        })
        .collect::<Vec<_>>();
    assert_eq!(quantities, vec![Kind::Integer(2), Kind::Integer(3)]);
    assert!(
        !saved
            .members
            .iter()
            .any(|m| m.table_name == "product" && m.row_id == other)
    );
}
