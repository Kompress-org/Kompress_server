use std::collections::BTreeMap;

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
    let error = traversal.live(2, 2).unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert!(FormReview::new(String::new(), Err(error)).unwrap().token.is_empty());
    assert!(FormReview::new(String::new(), Err(super::super::stale())).is_err());
}

#[test]
fn copies_share_content_without_losing_their_acceptance_times() {
    let first = jiff::civil::date(2026, 3, 5).at(8, 30, 0, 0).in_tz("UTC").unwrap().timestamp();
    let later = jiff::civil::date(2026, 3, 6).at(8, 30, 0, 0).in_tz("UTC").unwrap().timestamp();
    let pin = |time| LinkPosition {
        table: 2,
        table_name: "products".into(),
        id: 8,
        revision: 3,
        captured_at: Some(time),
        cells: BTreeMap::new(),
        ledger_entry_ids: BTreeMap::from([("stock".into(), Some(9))]),
        links: BTreeMap::new(),
        label: Some(vec!["Blue pen".into()]),
    };
    let mut traversal = Traversal::default();
    let root = traversal.live(1, 3).unwrap();
    let one = traversal.link_copy(root, 1, "first", pin(first), true).unwrap();
    let two = traversal.link_copy(root, 2, "second", pin(later), true).unwrap();
    assert_eq!(one, two);
    let mut changed = pin(later);
    changed.ledger_entry_ids.insert("stock".into(), Some(10));
    assert_ne!(one, traversal.link_copy(root, 3, "third", changed, true).unwrap());
    let nested = |time| LinkPosition {
        id: 9, links: BTreeMap::from([("child".to_owned(), pin(time))]), ..pin(first)
    };
    let earlier_parent = traversal.link_copy(root, 4, "parent", nested(first), true).unwrap();
    let later_parent = traversal.link_copy(root, 5, "other", nested(later), true).unwrap();
    assert_ne!(earlier_parent, later_parent);
    let mut members = vec![wire::VersionMember::default(); 5];
    traversal.finish(&mut members);
    let times = members[0].relations.iter()
        .filter(|r| r.member_index == one)
        .map(|r| r.captured_at.clone())
        .collect::<Vec<_>>();
    assert_eq!(times, [Some(wire::record_timestamp(first)), Some(wire::record_timestamp(later))]);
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
    let saved = graph(&mut tx, target.schema_id, target, row, None)
        .await
        .unwrap();
    let mut graph = saved.graph;
    for (index, details) in saved.supplements {
        super::super::store::apply(&mut graph.members[index as usize], details, 0).unwrap();
    }
    let states = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT s.content FROM unnest($1::bigint[]) WITH ORDINALITY AS saved(id, ordinal)
         JOIN record_states s ON s.id = saved.id ORDER BY saved.ordinal",
    ).bind(saved.states).fetch_all(&mut *tx).await.unwrap();
    assert_eq!(states.len(), graph.members.len());
    for (member, state) in graph.members.iter_mut().zip(states) {
        let pin = link_positions::decode_state(member.table_id, member.row_id, state).unwrap();
        let visible = member.fields.drain(..).map(|field| field.key).collect::<HashSet<_>>();
        for cell in pin.cells.values().filter(|cell| visible.contains(&cell.id)) {
            append_field(member, cell);
        }
    }
    tx.rollback().await.unwrap();
    wire::RecordVersionGraph::decode(graph.encode_to_vec().as_slice()).unwrap()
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
        assert_eq!(relation.key, saved.members[0].fields.iter().find(|f| f.name == column).map(|f| f.key));
        value(&saved.members[relation.member_index as usize], "price")
    };
    assert_eq!(price("accepted", true), Kind::Integer(10));
    assert_eq!(price("current", true), Kind::Integer(15));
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
async fn accepted_and_current_options_keep_their_own_names_labels_and_codes(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let products = define(&db, "products", vec![column("unit", "text")]).await;
    let orders = define(&db, "orders", vec![
        column("product", "link(products)"),
        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("accepted", "link(products)") },
    ]).await;
    let product = write(&db, "products", None, &[("unit", Kind::Text("pc".into()))]).await;
    let key = sqlx::query_scalar::<_, i64>(
        "INSERT INTO column_option_value_aliases (column_id, canonical_value, display_alias, canonical_display_alias)
         SELECT id, 'pc', 'Piece', 'piece' FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = 'unit'
         RETURNING column_id",
    ).bind(products.table_definition_id).fetch_one(db.pool()).await.unwrap();
    let order = write(&db, "orders", None, &[("product", link(product)), ("accepted", link(product))]).await;
    sqlx::query("UPDATE column_option_value_aliases SET display_alias = 'Item', canonical_display_alias = 'item' WHERE column_id = $1")
        .bind(key).execute(db.pool()).await.unwrap();
    let saved = capture(&db, &orders, order).await;
    let mut labels = BTreeMap::new();
    for pin in saved.members.iter().filter(|m| m.table_id == products.table_definition_id) {
        let field = pin.fields.iter().find(|f| f.key == key).unwrap();
        assert_eq!(field.name, "unit");
        assert_eq!(field.value.as_ref().unwrap().kind, Some(Kind::Text("pc".into())));
        labels.insert(pin.baseline, field.label.as_deref().unwrap());
    }
    assert_eq!(labels, BTreeMap::from([(true, "Piece"), (false, "Item")]));
}

#[sqlx::test(migrations = false)]
async fn replacing_the_last_link_projection_cannot_relabel_an_older_acceptance(pool: sqlx::PgPool) {
    use crate::table_definition::{add_table_columns, put_table_definition};
    use common::proto::kompress::table_definition::{
        AddTableColumnsRequest, LinkedValueDefinition, PutTableDefinitionRequest,
    };
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    define(&db, "customer", vec![column("name", "text")]).await;
    define(&db, "orders", vec![column("customer", "link(customer)"), column("note", "text")]).await;
    let projected = |source: &str| ColumnDefinition {
        name: "detail".into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: "order".into(), source_column: source.into(), ..Default::default()
        }),
        ..Default::default()
    };
    let goods = define(&db, "goods", vec![column("order", "link(orders)"), projected("customer")]).await;
    let vat = define(&db, "vat", vec![
        column("goods", "link(goods)"),
        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("accepted", "link(goods)") },
    ]).await;
    let customer = write(&db, "customer", None, &[("name", Kind::Text("Buyer".into()))]).await;
    let order = write(&db, "orders", None, &[("customer", link(customer)), ("note", Kind::Text("New".into()))]).await;
    let item = point(&db, "goods", "order", order).await;
    let line = write(&db, "vat", None, &[("goods", link(item)), ("accepted", link(item))]).await;
    let before = capture(&db, &vat, line).await;
    let (old_id, revision) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT c.id, d.row_revision FROM table_definition_columns c JOIN table_definitions d ON d.id = c.table_definition_id
         WHERE d.id = $1 AND c.display_name = 'detail'",
    ).bind(goods.table_definition_id).fetch_one(db.pool()).await.unwrap();
    put_table_definition(&db, PutTableDefinitionRequest {
        profile_name: PROFILE.into(), table_name: "goods".into(), new_table_name: "goods".into(),
        remove_column_ids: vec![old_id], expected_row_version: revision, ..Default::default()
    }).await.unwrap();
    add_table_columns(&db, AddTableColumnsRequest {
        profile_name: PROFILE.into(), table_name: "goods".into(), columns: vec![projected("note")], ..Default::default()
    }).await.unwrap();
    let current = crate::tables_data::get_table_data(&db, wire::GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "vat".into(), id: line,
    }).await.unwrap();
    let current_link = &current.resolved_links["goods"];
    assert_eq!(current_link.saved.as_ref().unwrap().data["detail"], "New");
    assert_eq!(current_link.baseline.as_ref().unwrap().data["detail"], "");
    let after = capture(&db, &vat, line).await;
    let original = before.members.iter().find(|m| m.table_name == "goods" && m.baseline).unwrap();
    assert!(original.relations.iter().any(|r| r.key == Some(old_id)));
    let accepted = after.members.iter().find(|m| m.table_name == "goods" && m.baseline).unwrap();
    assert_eq!(accepted.fields, original.fields);
    assert_eq!(value(accepted, "detail"), link(customer));
    assert!(accepted.relations.iter().any(|r| r.key == Some(old_id) && r.column == "detail"));
    let live = after.members.iter().find(|m| m.table_name == "goods" && !m.baseline).unwrap();
    assert_eq!(value(live, "detail"), Kind::Text("New".into()));
    assert!(live.fields.iter().all(|f| f.key != old_id));
}

#[sqlx::test(migrations = false)]
async fn version_preserves_each_products_distinct_steel_inputs_and_ledger_movements(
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
    assert_eq!(root.movements.len(), 1);
    assert!(root.include_movements);
    assert!(root.movements[0].added.is_none());
    assert!(root.movements.iter().all(|entry| entry.entry_id.is_some()));
    let computation = &root.calculations[0];
    assert_eq!(computation.formula, script);
    assert_eq!(computation.key, root.fields.iter().find(|f| f.name == "total").map(|f| f.key));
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
    let peer = saved.members.iter().find(|m| m.table_name == "product" && m.row_id == other).unwrap();
    assert_eq!(value(peer, "total"), Kind::Integer(10));
    assert_eq!(peer.calculations[0].contributor_indices.len(), 1);
    let contributor = &saved.members[peer.calculations[0].contributor_indices[0] as usize];
    assert_eq!(value(contributor, "quantity"), Kind::Integer(10));

    // As a reference, this same product carries its settled values and exact
    // ledger head without pulling in its receipts or Steel contributors.
    let orders = define(&db, "orders", vec![column("product", "link(product)")]).await;
    let selected_order = point(&db, "orders", "product", selected).await;
    let peer_order = point(&db, "orders", "product", selected).await;
    let order = capture(&db, &orders, selected_order).await;
    assert_scope(&order, &[("orders", selected_order), ("orders", peer_order), ("product", selected), ("product", other)]);
    let head = root.movements.last().unwrap().entry_id;
    for member in order.members.iter().filter(|m| m.table_name == "product" && m.row_id == selected) {
        assert_eq!(value(member, "stock"), Kind::Integer(5));
        assert_eq!(value(member, "total"), Kind::Integer(5));
        assert_eq!(member.movements.len(), 1);
        assert_eq!(member.movements[0].entry_id, head);
        assert!(member.movements[0].added.is_none());
        assert!(member.movements[0].subtracted.is_none());
        assert!(member.movements[0].corrects.is_none());
        assert!(member.postings.is_empty());
        assert!(
            member
                .calculations
                .iter()
                .all(|c| c.contributor_indices.is_empty())
        );
    }

    // A later posting must not extend a saved stream. Only opening the
    // main row resolves its two movements. Reference-only reads stay small.
    write(&db, "movement", None, &[("product", link(selected)), ("quantity", Kind::Integer(7))]).await;
    let mut conn = db.pool().acquire().await.unwrap();
    let mut reopened = saved.clone();
    ledger::hydrate(&mut conn, &mut reopened).await.unwrap();
    let stream = &reopened.members[0].movements;
    assert_eq!(stream.len(), 2);
    assert_eq!(stream.last().unwrap().entry_id, head);
    assert!(stream.iter().all(|entry| entry.added.is_some()));
    let mut reference = order.clone();
    ledger::hydrate(&mut conn, &mut reference).await.unwrap();
    for member in reference.members.iter().filter(|m| m.table_name == "product" && m.row_id == selected) {
        assert_eq!(member.movements.len(), 1);
        assert!(member.movements[0].added.is_none());
        assert_eq!(member.movements[0].entry_id, head);
    }
}

#[sqlx::test(migrations = false)]
async fn a_deleted_copied_posting_target_keeps_its_accepted_balance_and_assignment(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let cards = define(&db, "cards", vec![
        column("name", "text"),
        ColumnDefinition { quantity_ledger: true, ..column("balance", "int") },
    ]).await;
    let receipts = define(&db, "receipts", vec![
        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("card", "link(cards)") },
        ColumnDefinition {
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "card".into(), target_column: "balance".into(),
                direction: LedgerPostingDirection::Add.into(), ..Default::default()
            }],
            ..column("units", "int")
        },
    ]).await;
    let card = write(&db, "cards", None, &[("name", Kind::Text("Blue pen".into()))]).await;
    write(&db, "receipts", None, &[("card", link(card)), ("units", Kind::Integer(7))]).await;
    let earlier = capture(&db, &cards, card).await.members[0].movements[0].entry_id.unwrap();
    let receipt = write(&db, "receipts", None, &[("card", link(card)), ("units", Kind::Integer(5))]).await;
    let expected_revision = capture(&db, &cards, card).await.members[0].row_revision;
    let (indexer, _rx) = tokio::sync::mpsc::channel(16);
    crate::tables_data::delete_table_data(db.pool(), wire::DeleteTableDataRequest {
        profile_name: PROFILE.into(), table_name: "cards".into(), record_id: card, expected_revision,
    }, &indexer, None).await.unwrap();
    let saved = capture(&db, &receipts, receipt).await;
    assert_eq!(saved.members.iter().filter(|m| !m.baseline && m.table_name == "receipts").count(), 2);
    assert!(!saved.members.iter().any(|m| !m.baseline && m.table_name == "cards"));
    let source = &saved.members[0];
    assert_eq!(source.postings.len(), 1);
    assert_eq!(source.postings[0].target_id, Some(card));
    assert_eq!(source.postings[0].value.as_ref().unwrap().kind, Some(Kind::Integer(5)));
    let pin = source.relations.iter().find(|edge| edge.baseline).unwrap().member_index;
    let accepted = &saved.members[pin as usize];
    assert!(accepted.baseline);
    assert_eq!(value(accepted, "name"), Kind::Text("Blue pen".into()));
    assert_eq!(value(accepted, "balance"), Kind::Integer(7));
    assert_eq!(accepted.movements[0].entry_id, Some(earlier));
    assert!(source.relations.iter().any(|r| r.baseline && r.member_index == pin));
    assert!(source.relations.iter().any(|r| !r.baseline && r.member_index == pin));
}

#[sqlx::test(migrations = false)]
async fn version_keeps_boolean_assignments_and_dated_enum_postings(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::BooleanLedgerOperator;
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    define(
        &db,
        "goods",
        vec![
            column("name", "text"),
            ColumnDefinition {
                boolean_ledger: BooleanLedgerOperator::Any.into(),
                ..column("flagged", "boolean")
            },
            column("state", "enum_ledger(expected, received, shipped)"),
        ],
    )
    .await;
    let posting =
        |column_name: &str, field_type: &str, target: &str, date: &str| ColumnDefinition {
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "goods".into(),
                target_column: target.into(),
                date_column: date.into(),
                direction: LedgerPostingDirection::Add.into(),
            }],
            ..column(column_name, field_type)
        };
    let moves = define(
        &db,
        "moves",
        vec![
            column("goods", "link(goods)"),
            posting("flag", "boolean", "flagged", ""),
            ColumnDefinition {
                required: true,
                ..column("moved_on", "date")
            },
            posting("stage", "text", "state", "moved_on"),
        ],
    )
    .await;
    let goods = write(&db, "goods", None, &[("name", Kind::Text("pencil".into()))]).await;
    let id = write(
        &db,
        "moves",
        None,
        &[
            ("goods", link(goods)),
            ("flag", Kind::Boolean(true)),
            ("moved_on", Kind::Temporal("2026-03-04".into())),
            ("stage", Kind::Text("received".into())),
        ],
    )
    .await;
    let saved = capture(&db, &moves, id).await;
    let postings = &saved.members[0].postings;
    assert_eq!(postings.len(), 2);
    let flag = postings.iter().find(|p| p.column == "flagged").unwrap();
    assert_eq!(flag.target_id, Some(goods));
    assert_eq!(flag.value.as_ref().unwrap().kind, Some(Kind::Boolean(true)));
    assert!(flag.effective_on.is_none());
    let state = postings.iter().find(|p| p.column == "state").unwrap();
    assert_eq!(
        state.value.as_ref().unwrap().kind,
        Some(Kind::Text("received".into()))
    );
    assert_eq!(
        state.effective_on,
        Some(jiff::civil::date(2026, 3, 4).into())
    );
}

#[sqlx::test(migrations = false)]
async fn version_keeps_full_scoped_journal_and_distinguishes_the_applied_conversion(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::{
        ModuleScope, SetModuleConfigurationRequest, module_scope,
    };
    use jiff_sqlx::ToSqlx;
    crate::app::install_exchange_rate_sources().unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::new(pool.clone());
    let mut schemas = Vec::new();
    for profile in [PROFILE, "another_year"] {
        let schema = sqlx::query_scalar::<_, i64>(
            "INSERT INTO schemas (name, accounting_currency) VALUES ($1,'EUR') RETURNING id",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        crate::capabilities::runtime::configuration::set_configuration(
            &db,
            SetModuleConfigurationRequest {
                scope: Some(ModuleScope {
                    target: Some(module_scope::Target::ProfileName(profile.into())),
                }),
                enabled_modules: vec!["accounting".into(), "exchange_rates".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        schemas.push(schema);
    }
    let source = define(&db, "sale", vec![column("note", "text")]).await;
    let row = write(
        &db,
        "sale",
        None,
        &[("note", Kind::Text("confirmed".into()))],
    )
    .await;
    let unrelated = write(
        &db,
        "sale",
        None,
        &[("note", Kind::Text("another sale".into()))],
    )
    .await;
    let conversion = resolve_visible_table(&pool, PROFILE, "conversions")
        .await
        .unwrap();
    let user = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO users (id, username, phone_country) VALUES ($1, 'conversion-test', 'SK')",
    )
    .bind(user)
    .execute(&pool)
    .await
    .unwrap();
    let day = jiff::civil::date(2026, 1, 1);
    let mut quotes = Vec::new();
    for reason in ["applied", "later"] {
        let metadata = sqlx::query_scalar::<_, i64>(
            "INSERT INTO rate_evidence (schema_id, module_id, basis_date, context, method, rounding, reason,
                 usage, requested_selection, provider_evidence)
             VALUES ($1, 'exchange_rates', $2, 'journal', 'official', 'half_up', $3, '{}', '{}', '{}') RETURNING id",
        )
        .bind(source.schema_id)
        .bind(day.to_sqlx())
        .bind(reason)
        .fetch_one(&pool)
        .await
        .unwrap();
        let id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO conversions (schema_id, original_amount, original_currency, converted_amount,
                 converted_currency, selected_by_user_id, rate_source, metadata_id)
             VALUES ($1, 12.00, 'USD', 10.00, 'EUR', $2, 'bank', $3) RETURNING id",
        )
        .bind(source.schema_id)
        .bind(user)
        .bind(metadata)
        .fetch_one(&pool)
        .await
        .unwrap();
        link_positions::after_module_insert(&mut pool.acquire().await.unwrap(), source.schema_id, "conversions", id)
            .await.unwrap();
        quotes.push((id, metadata));
    }
    for schema in schemas {
        let period = sqlx::query_scalar::<_, i64>(
            "INSERT INTO periods (schema_id, period_start, period_end, period_type)
             VALUES ($1, $2, $3, 'month') RETURNING id",
        )
        .bind(schema)
        .bind(day.to_sqlx())
        .bind(jiff::civil::date(2026, 1, 31).to_sqlx())
        .fetch_one(&pool)
        .await
        .unwrap();
        let book = sqlx::query_scalar::<_, i64>(
            "INSERT INTO journal_books (schema_id, journal_name, currency, accounting_period_id)
             VALUES ($1, 'sales', 'EUR', $2) RETURNING id",
        )
        .bind(schema)
        .bind(period)
        .fetch_one(&pool)
        .await
        .unwrap();
        let account = sqlx::query_scalar::<_, i64>(
            "INSERT INTO ledger_accounts (schema_id, number, denomination_currency) VALUES ($1, '311', 'EUR') RETURNING id",
        )
        .bind(schema)
        .fetch_one(&pool)
        .await
        .unwrap();
        // Intentional same source coordinates in a different profile.
        let local = schema == source.schema_id;
        sqlx::query(
            "INSERT INTO journal_lines (schema_id, journal_book_id, line_number, posting_date, account_ref,
                 side, amount, source_table_definition_id, source_record_id, source_row_revision,
                 original_amount, original_currency, conversion_evidence_id, conversion_table_definition_id)
             VALUES ($1, $2, 1, $3, $4, 'debit', 10.00, $5, $6, 1, 12.00, 'USD', $7, $8)",
        )
        .bind(schema)
        .bind(book)
        .bind(day.to_sqlx())
        .bind(account)
        .bind(source.table_definition_id)
        .bind(row)
        .bind(local.then_some(quotes[0].0))
        .bind(local.then_some(conversion.table_definition_id))
        .execute(&pool)
        .await
        .unwrap();
        if local {
            // A second sale shares the book and account but has no conversion.
            sqlx::query(
                "INSERT INTO journal_lines (schema_id, journal_book_id, line_number, posting_date, account_ref,
                     side, amount, source_table_definition_id, source_record_id, source_row_revision)
                 VALUES ($1, $2, 2, $3, $4, 'debit', 11.00, $5, $6, 1)",
            )
            .bind(schema)
            .bind(book)
            .bind(day.to_sqlx())
            .bind(account)
            .bind(source.table_definition_id)
            .bind(unrelated)
            .execute(&pool)
            .await
            .unwrap();
        }
    }
    let saved = capture(&db, &source, row).await;
    let members = |table: &str| {
        saved
            .members
            .iter()
            .filter(|member| !member.baseline && member.table_name == table)
            .map(|member| member.row_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(members("sale"), [row, unrelated]);
    assert_eq!(members("journal_lines").len(), 2);
    assert_eq!(members("journal_books").len(), 1);
    assert_eq!(members("ledger_accounts").len(), 1);
    for (conversion, metadata) in &quotes {
        assert!(members("conversions").contains(conversion));
        assert!(members("rate_evidence").contains(metadata));
    }
    let linked: Vec<_> = saved.members.iter().filter(|m| m.table_name == "journal_lines")
        .flat_map(|m| &m.relations).map(|edge| &saved.members[edge.member_index as usize])
        .filter(|m| m.table_name == "conversions").map(|m| m.row_id).collect();
    assert_eq!(linked, [quotes[0].0]);
    let evidence = saved
        .members
        .iter()
        .find(|m| m.table_name == "rate_evidence" && m.row_id == quotes[0].1)
        .unwrap();
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &pool,
        evidence.table_id,
        &[],
    )
    .await
    .unwrap();
    let reason = mappings
        .iter()
        .find(|c| c.physical_name == "reason")
        .unwrap();
    assert_eq!(
        value(evidence, &reason.display_name),
        Kind::Text("applied".into())
    );
    let journal = resolve_visible_table(&pool, PROFILE, "journal_lines")
        .await
        .unwrap();
    let reverse = capture(&db, &journal, members("journal_lines")[0]).await;
    assert!(
        reverse
            .members
            .iter()
            .any(|m| m.table_id == source.table_definition_id && m.row_id == row)
    );
}

async fn owned(db: &DatabaseContext, name: &str, owner: &str, columns: Vec<ColumnDefinition>) {
    use crate::table_definition::{
        lifecycle_policy::TableLifecyclePolicy, set_table_lifecycle_policy,
    };
    let table = define(db, name, columns).await;
    let expected = sqlx::query_scalar::<_, i64>(
        "SELECT row_revision FROM active_table_definitions WHERE id = $1",
    )
    .bind(table.table_definition_id)
    .fetch_one(db.pool())
    .await
    .unwrap();
    set_table_lifecycle_policy(
        db,
        PROFILE,
        name,
        TableLifecyclePolicy {
            owner_link_column: Some(owner.into()),
            ..Default::default()
        },
        expected,
    )
    .await
    .unwrap();
}

async fn point(db: &DatabaseContext, table: &str, column: &str, id: i64) -> i64 {
    write(db, table, None, &[(column, link(id))]).await
}

fn assert_scope(saved: &wire::RecordVersionGraph, expected: &[(&str, i64)]) {
    let mut current = std::collections::BTreeSet::new();
    for member in &saved.members {
        let key = (member.table_name.as_str(), member.row_id);
        assert!(
            expected.contains(&key),
            "unexpected record or baseline {key:?}"
        );
        if !member.baseline {
            assert!(current.insert(key), "duplicate current record {key:?}");
        }
        for relation in &member.relations {
            assert!((relation.member_index as usize) < saved.members.len());
        }
    }
    assert_eq!(current, expected.iter().copied().collect());
}

#[sqlx::test(migrations = false)]
async fn full_order_tables_include_unlinked_customers_and_stock_without_reverse_expansion(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    define(&db, "countries", vec![column("name", "text")]).await;
    define(&db, "firms", vec![column("country", "link(countries)")]).await;
    define(&db, "customers", vec![column("firm", "link(firms)")]).await;
    owned(
        &db,
        "contacts",
        "customer",
        vec![column("customer", "link(customers)")],
    )
    .await;
    define(&db, "products", vec![column("name", "text")]).await;
    define(
        &db,
        "stock_cards",
        vec![column("product", "link(products)")],
    )
    .await;
    let orders = define(&db, "orders", vec![column("customer", "link(customers)")]).await;
    owned(
        &db,
        "lines",
        "order",
        vec![
            column("order", "link(orders)"),
            column("stock", "link(stock_cards)"),
        ],
    )
    .await;
    owned(&db, "parts", "line", vec![column("line", "link(lines)")]).await;
    define(&db, "dispatch", vec![column("part", "link(parts)")]).await;

    let country = write(
        &db,
        "countries",
        None,
        &[("name", Kind::Text("Slovakia".into()))],
    )
    .await;
    let firm = point(&db, "firms", "country", country).await;
    let customer = point(&db, "customers", "firm", firm).await;
    let other_customer = point(&db, "customers", "firm", firm).await;
    point(&db, "contacts", "customer", customer).await;
    let product = write(&db, "products", None, &[("name", Kind::Text("pen".into()))]).await;
    let stock = point(&db, "stock_cards", "product", product).await;
    let other_stock = point(&db, "stock_cards", "product", product).await;

    let mut orders_and_lines = Vec::new();
    for _ in 0..2 {
        let order = point(&db, "orders", "customer", customer).await;
        let line = write(
            &db,
            "lines",
            None,
            &[("order", link(order)), ("stock", link(stock))],
        )
        .await;
        let part = point(&db, "parts", "line", line).await;
        let dispatch = point(&db, "dispatch", "part", part).await;
        orders_and_lines.push((order, line, part, dispatch));
    }

    let mut expected = vec![
        ("customers", customer), ("customers", other_customer), ("firms", firm), ("countries", country),
        ("stock_cards", stock), ("stock_cards", other_stock), ("products", product),
    ];
    for &(order, line, part, dispatch) in &orders_and_lines {
        expected.extend([("orders", order), ("lines", line), ("parts", part), ("dispatch", dispatch)]);
    }
    for (order, ..) in orders_and_lines {
        assert_scope(&capture(&db, &orders, order).await, &expected);
    }
}

#[sqlx::test(migrations = false)]
async fn direct_tables_include_siblings_and_their_parents_without_reverse_expansion(
    pool: sqlx::PgPool,
) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let orders = define(&db, "orders", vec![column("name", "text")]).await;
    define(&db, "carriers", vec![column("name", "text")]).await;
    define(&db, "routes", vec![column("carrier", "link(carriers)")]).await;
    owned(
        &db,
        "receipts",
        "route",
        vec![
            column("route", "link(routes)"),
            column("order", "link(orders)"),
        ],
    )
    .await;
    owned(
        &db,
        "details",
        "receipt",
        vec![column("receipt", "link(receipts)")],
    )
    .await;
    define(&db, "notes", vec![column("receipt", "link(receipts)")]).await;

    let carrier = write(
        &db,
        "carriers",
        None,
        &[("name", Kind::Text("North".into()))],
    )
    .await;
    let route = point(&db, "routes", "carrier", carrier).await;
    let order = write(&db, "orders", None, &[("name", Kind::Text("A".into()))]).await;
    let other = write(&db, "orders", None, &[("name", Kind::Text("B".into()))]).await;
    let receipt = write(
        &db,
        "receipts",
        None,
        &[("route", link(route)), ("order", link(order))],
    )
    .await;
    let sibling = write(
        &db,
        "receipts",
        None,
        &[("route", link(route)), ("order", link(other))],
    )
    .await;
    point(&db, "details", "receipt", receipt).await;
    point(&db, "notes", "receipt", receipt).await;

    let saved = capture(&db, &orders, order).await;
    assert_scope(
        &saved,
        &[
            ("orders", order),
            ("orders", other),
            ("receipts", receipt),
            ("receipts", sibling),
            ("routes", route),
            ("carriers", carrier),
        ],
    );
    for (id, parent) in [(receipt, order), (sibling, other)] {
        let child = saved.members.iter().find(|m| m.table_name == "receipts" && m.row_id == id).unwrap();
        let edge = child.relations.iter().find(|r| !r.baseline && r.column == "order").unwrap();
        assert_eq!(saved.members[edge.member_index as usize].row_id, parent);
    }
}

#[sqlx::test(migrations = false)]
async fn a_reference_also_owned_by_the_order_expands_once_through_a_cycle(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let orders = define(&db, "orders", vec![column("name", "text")]).await;
    owned(&db, "lines", "order", vec![column("order", "link(orders)")]).await;
    owned(
        &db,
        "parts",
        "line",
        vec![
            column("line", "link(lines)"),
            column("associated", "link(orders)"),
        ],
    )
    .await;
    define(&db, "notes", vec![column("part", "link(parts)")]).await;
    crate::table_definition::add_table_columns(
        &db,
        AddTableColumnsRequest {
            profile_name: PROFILE.into(),
            table_name: "orders".into(),
            columns: vec![column("featured", "link(parts)")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let order = write(&db, "orders", None, &[("name", Kind::Text("A".into()))]).await;
    let line = point(&db, "lines", "order", order).await;
    let part = write(
        &db,
        "parts",
        None,
        &[("line", link(line)), ("associated", link(order))],
    )
    .await;
    let note = point(&db, "notes", "part", part).await;
    // The part points directly at the order and is also two ownership hops
    // away. The weaker first path must not suppress its own direct note.
    let revision = capture(&db, &orders, order).await.members[0].row_revision;
    write(
        &db,
        "orders",
        Some((order, revision)),
        &[("featured", link(part))],
    )
    .await;
    let saved = capture(&db, &orders, order).await;
    assert_scope(
        &saved,
        &[
            ("orders", order),
            ("lines", line),
            ("parts", part),
            ("notes", note),
        ],
    );
    let mut cursor = 0;
    for column in ["featured", "line", "order"] {
        let edge = saved.members[cursor]
            .relations
            .iter()
            .find(|r| !r.incoming && !r.baseline && r.column == column)
            .unwrap();
        cursor = edge.member_index as usize;
    }
    assert_eq!(cursor, 0);
    let again = capture(&db, &orders, order).await;
    let paths = |graph: &wire::RecordVersionGraph| {
        graph
            .members
            .iter()
            .map(|m| (m.table_id, m.row_id, m.baseline, m.relations.iter().map(|edge| {
                (edge.member_index, edge.column.clone(), edge.key, edge.incoming, edge.baseline)
            }).collect::<Vec<_>>()))
            .collect::<Vec<_>>()
    };
    assert_eq!(paths(&saved), paths(&again));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn generated_tables_expand_both_directions_without_reverse_expansion_through_firms(
    pool: sqlx::PgPool,
) {
    use crate::auth::rbac;
    use crate::tables_data::operations::record_versions;
    use common::proto::kompress::table_definition as td;
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(PROFILE)
        .execute(db.pool())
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

    define(&db, "customers", vec![column("name", "text")]).await;
    define(&db, "stock_cards", vec![column("sku", "text")]).await;
    let orders = define(
        &db,
        "orders",
        vec![column("name", "text"), column("buyer", "link(customers)")],
    )
    .await;
    let invoices = define(&db, "e_invoices", vec![column("number", "text")]).await;
    let firms = define(&db, "firms", vec![column("name", "text")]).await;
    owned(
        &db,
        "items",
        "order",
        vec![
            column("order", "link(orders)"),
            column("stock", "link(stock_cards)"),
        ],
    )
    .await;
    owned(
        &db,
        "invoice_lines",
        "invoice",
        vec![column("invoice", "link(e_invoices)")],
    )
    .await;
    let related = ["Fakturacia", "Vydaj", "DPH", "Preprava"];
    for table in related {
        define(&db, table, vec![column("order", "link(orders)")]).await;
    }
    let firm = write(&db, "firms", None, &[("name", Kind::Text("Seller".into()))]).await;
    let buyer = write(
        &db,
        "customers",
        None,
        &[("name", Kind::Text("Buyer".into()))],
    )
    .await;
    let stock = write(
        &db,
        "stock_cards",
        None,
        &[("sku", Kind::Text("SC-01".into()))],
    )
    .await;
    let mut cases = Vec::new();
    let mut documents = HashMap::new();
    for number in ["A", "B"] {
        let order = write(
            &db,
            "orders",
            None,
            &[("name", Kind::Text(number.into())), ("buyer", link(buyer))],
        )
        .await;
        let item = write(
            &db,
            "items",
            None,
            &[("order", link(order)), ("stock", link(stock))],
        )
        .await;
        let invoice = write(
            &db,
            "e_invoices",
            None,
            &[("number", Kind::Text(number.into()))],
        )
        .await;
        let line = point(&db, "invoice_lines", "invoice", invoice).await;
        let mut attached = vec![("customers", buyer), ("stock_cards", stock)];
        for table in related {
            attached.push((table, point(&db, table, "order", order).await));
        }
        documents.insert(order, attached);
        cases.push((order, item, invoice, line));
    }
    let mut expected = vec![("firms", firm)];
    for &(order, item, invoice, line) in &cases {
        expected.extend(documents[&order].iter().copied());
        expected.extend([("orders", order), ("items", item), ("e_invoices", invoice), ("invoice_lines", line)]);
    }

    // Only durable production evidence connects these two document tables.
    let connection = sqlx::query_scalar::<_, i64>(
        "INSERT INTO table_connections (schema_id, name, source_id, definition)
         VALUES ($1, 'Issue invoice', $2, $3) RETURNING id",
    )
    .bind(orders.schema_id)
    .bind(orders.table_definition_id)
    .bind(serde_json::json!({
        "name":"Issue invoice", "profile": PROFILE,
        "source":{"id":orders.table_definition_id, "name":"orders"}
    }))
    .fetch_one(db.pool())
    .await
    .unwrap();
    for &(order, _, invoice, _) in &cases {
        sqlx::query(
            "INSERT INTO table_connection_version_links
                 (connection_id, schema_id, connection_name, root_table, root_id, source_table, source_id, target_table, target_id, main)
             VALUES ($1, $8, 'Issue invoice', $3, $2, $3, $2, $4, $5, true),
                    ($1, $8, 'Issue invoice', $3, $2, $3, $2, $6, $7, false)",
        )
        .bind(connection)
        .bind(order)
        .bind(orders.table_definition_id)
        .bind(invoices.table_definition_id)
        .bind(invoice)
        .bind(firms.table_definition_id)
        .bind(firm)
        .bind(orders.schema_id)
        .execute(db.pool())
        .await
        .unwrap();
    }

    for &(order, _, invoice, _) in &cases {
        for (root, id) in [(&orders, order), (&invoices, invoice)] {
            let saved = capture(&db, root, id).await;
            assert_scope(&saved, &expected);
        }
    }
    assert_scope(&capture(&db, &firms, firm).await, &[("firms", firm)]);

    let actor = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ('editor', 'accountant', 'SK') RETURNING id",
    )
    .fetch_one(db.pool())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read'), ('accountant', $1, 'update')",
    )
    .bind(rbac::profile_object(PROFILE))
    .execute(db.pool())
    .await
    .unwrap();
    if rbac::init_rbac(db.pool()).await.is_err() {
        rbac::reload(db.pool()).await.unwrap();
    }
    record_versions::configure(
        db.pool(),
        wire::VersionHook {
            profile_name: PROFILE.into(),
            table_name: "orders".into(),
            manual: true,
            ..Default::default()
        },
        true,
    )
    .await
    .unwrap();
    let (order, _, invoice, _) = cases[0];
    let info = record_versions::manual(
        db.pool(),
        actor,
        "accountant",
        wire::CreateRecordVersionRequest {
            profile_name: PROFILE.into(),
            table_name: "orders".into(),
            id: order,
            expected_revision: capture(&db, &orders, order).await.members[0].row_revision,
            version_review_token: review_token(db.pool(), PROFILE, orders.table_definition_id, order, None).await.unwrap().token,
            name: "Issued".into(),
            operation_id: Uuid::new_v4().to_string(),
        },
    )
    .await
    .unwrap();
    let read = wire::GetRecordVersionRequest {
        profile_name: PROFILE.into(),
        table_name: "orders".into(),
        id: order,
        snapshot_id: info.snapshot_id,
    };
    let table = orders.table_definition_id;
    let before = record_versions::open(db.pool(), "accountant", table, read.clone())
        .await
        .unwrap();
    for table in ["orders", "e_invoices", "items", "invoice_lines"] {
        assert_eq!(before.tables.iter().find(|t| t.table_name == table).unwrap().row_count, 2);
    }
    assert!(before.members[0].relations.iter().any(|edge| {
        let target = &before.members[edge.member_index as usize];
        !edge.incoming && target.table_name == "e_invoices" && target.row_id == invoice
    }));

    // Removing setup cannot erase the link between the documents it made.
    sqlx::query("DELETE FROM table_connections WHERE id = $1 AND schema_id = $2")
        .bind(connection)
        .bind(orders.schema_id)
        .execute(db.pool())
        .await
        .unwrap();
    let current = capture(&db, &orders, order).await;
    assert_scope(&current, &expected);
    assert_scope(&capture(&db, &invoices, invoice).await, &expected);
    let after = record_versions::open(db.pool(), "accountant", table, read)
        .await
        .unwrap();
    assert_eq!(after, before);
}
