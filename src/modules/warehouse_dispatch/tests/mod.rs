use super::*;
use crate::{
    auth::{jwt::Claims, rbac},
    catalog::shared::cell::Cell,
    table_definition as td, tables_data,
};
use api::{
    DispatchOutcome as Outcome, DispatchState as State, OrderRequest,
    warehouse_dispatch_server::WarehouseDispatch,
};
use common::proto::kompress::{common::CellWrite, table_definition as proto, tables_data as rows};
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const PROFILE: &str = "dispatch_year";
const TEMPLATE: &str = include_str!("warehouse.json");

fn text(s: &str) -> Cell {
    Cell::Text(s.into())
}
fn link(id: i64) -> Cell {
    Cell::Link { id, version: None }
}
fn qty(q: i64) -> Cell {
    Cell::Decimal(q.into())
}

struct Warehouse {
    service: Service,
    actor: Uuid,
}

impl Warehouse {
    async fn new(pool: PgPool, template: &str) -> Self {
        let (db, writer) = crate::modules::xml::tests::database::setup(&pool, &[]).await;
        let plan = td::plan_profile_blueprint_import(
            &db,
            proto::PlanProfileBlueprintImportRequest {
                target_profile_name: PROFILE.into(),
                blueprint_json: template.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        td::import_profile_blueprint(
            &db,
            proto::ImportProfileBlueprintRequest {
                target_profile_name: PROFILE.into(),
                blueprint_json: template.into(),
                expected_plan_sha256: plan.plan_sha256,
                ..Default::default()
            },
            writer.actor,
        )
        .await
        .unwrap();
        let actor = sqlx::query_scalar(
            "INSERT INTO users (username, role, phone_country)
            VALUES ('dispatcher', 'accountant', 'SK') RETURNING id",
        )
        .fetch_one(&db)
        .await
        .unwrap();
        for action in ["read", "insert", "update"] {
            sqlx::query(
                "INSERT INTO role_permissions (role, object, action)
                VALUES ('accountant', 'data:*', $1) ON CONFLICT DO NOTHING",
            )
            .bind(action)
            .execute(&db)
            .await
            .unwrap();
        }
        if rbac::init_rbac(&db).await.is_err() {
            rbac::reload(&db).await.unwrap();
        }
        let (indexer, _) = tokio::sync::mpsc::channel(128);
        Self {
            service: Service { db, indexer },
            actor,
        }
    }

    async fn insert(&self, name: &str, values: &[(&str, Cell)]) -> i64 {
        tables_data::operations::post_table_data::post_table_data_idempotent_for_timezone(
            &self.service.db,
            rows::PostTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: name.into(),
                data: common::cell_input::value_writes(
                    values
                        .iter()
                        .map(|(key, value)| ((*key).into(), value.to_proto())),
                ),
            },
            self.actor,
            Uuid::new_v4(),
            &self.service.indexer,
            "UTC",
            None,
        )
        .await
        .unwrap()
        .inserted_id
    }

    async fn get(&self, name: &str, id: i64) -> std::collections::HashMap<String, String> {
        tables_data::get_table_data(
            &self.service.db,
            rows::GetTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: name.into(),
                id,
            },
        )
        .await
        .unwrap()
        .data
    }

    async fn edit(&self, name: &str, id: i64, column: &str, value: CellWrite) -> Result<()> {
        tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
            &self.service.db,
            rows::PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: name.into(),
                id,
                expected_revision: self.get(name, id).await["row_revision"].parse().unwrap(),
                data: [(column.to_owned(), value)].into(),
            },
            self.actor,
            &self.service.indexer,
            "UTC",
            None,
        )
        .await
        .map(|_| ())
    }

    async fn request(&self, order: i64) -> Request<OrderRequest> {
        let mut req = Request::new(OrderRequest {
            profile: PROFILE.into(),
            table: "orders".into(),
            row_id: order,
            row_revision: self.get("orders", order).await["row_revision"]
                .parse()
                .unwrap(),
        });
        req.extensions_mut().insert(Claims {
            sub: self.actor,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        req
    }

    async fn status(&self, order: i64) -> State {
        self.service
            .get_status(self.request(order).await)
            .await
            .unwrap()
            .into_inner()
            .state()
    }

    async fn dispatch(&self, order: i64) -> api::DispatchResult {
        self.service
            .dispatch(self.request(order).await)
            .await
            .unwrap()
            .into_inner()
    }

    async fn order(&self) -> i64 {
        self.insert(
            "orders",
            &[
                ("Number", text("001/A")),
                ("Delivery", Cell::Temporal("2027-01-03".into())),
            ],
        )
        .await
    }

    async fn card(&self, number: &str, name: &str, stock: i64) -> i64 {
        let item = self.insert("products", &[("Name", text(name))]).await;
        let card = self
            .insert(
                "cards",
                &[
                    ("Number", text(number)),
                    ("Item", link(item)),
                    ("Batch", text("default")),
                ],
            )
            .await;
        self.receive(card, stock).await;
        card
    }

    async fn receive(&self, card: i64, quantity: i64) {
        self.insert(
            "receipts",
            &[("Card", link(card)), ("Quantity", qty(quantity))],
        )
        .await;
    }

    async fn line(&self, table: &str, order: i64, card: i64, quantity: i64) {
        self.insert(
            table,
            &[
                ("Order", link(order)),
                ("Card", link(card)),
                ("Quantity", qty(quantity)),
            ],
        )
        .await;
    }

    async fn billing(&self, order: i64) -> i64 {
        sqlx::query_scalar("SELECT target_id FROM table_connection_reviews WHERE source_id = $1")
            .bind(order)
            .fetch_one(&self.service.db)
            .await
            .unwrap()
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn five_lines_report_all_shortages_and_concurrent_retries_issue_once(pool: PgPool) {
    let w = Warehouse::new(pool, TEMPLATE).await;
    let order = w.order().await;
    let a = w.card("01", "Chair", 6).await;
    let b = w.card("02", "Table", 3).await;
    for (card, amount) in [(a, 4), (a, 4), (a, 2), (b, 1), (b, 4)] {
        w.line("goods", order, card, amount).await;
    }
    assert_eq!(w.status(order).await, State::Ready);
    let response = w.dispatch(order).await;
    assert_eq!(response.outcome(), Outcome::Shortage);
    assert!(response.issue_ids.is_empty());
    assert_eq!(
        response
            .discrepancies
            .iter()
            .map(|d| (
                d.card.as_str(),
                d.product.as_str(),
                d.required.as_str(),
                d.available.as_str(),
                d.missing.as_str()
            ))
            .collect::<Vec<_>>(),
        [
            ("01", "Chair", "10", "6", "4"),
            ("02", "Table", "5", "3", "2")
        ]
    );
    assert_eq!(w.get("orders", order).await["State"], "k");
    assert_eq!(w.get("cards", a).await["Stock"], "6");
    assert_eq!(w.get("cards", b).await["Stock"], "3");
    w.receive(a, 4).await;
    w.receive(b, 2).await;
    let first = w.request(order).await;
    let second = w.request(order).await;
    let (a1, a2) = tokio::join!(w.service.dispatch(first), w.service.dispatch(second));
    let mut replies = [a1.unwrap().into_inner(), a2.unwrap().into_inner()];
    replies.sort_by_key(|r| r.outcome);
    assert_eq!(replies[0].outcome(), Outcome::Issued);
    assert_eq!(replies[1].outcome(), Outcome::AlreadyIssued);
    assert_eq!(replies[0].issue_ids.len(), 5);
    assert_eq!(replies[0].issue_ids, replies[1].issue_ids);
    for id in &replies[0].issue_ids {
        let row = w.get("issues", *id).await;
        assert_eq!(row["Order"], order.to_string());
        assert_eq!(row["Number"], "V001/A");
        assert_eq!(row["Day"], "2027-01-03");
        assert!(row.get("Batch").is_none_or(String::is_empty));
    }
    assert_eq!(w.get("cards", a).await["Stock"], "0");
    assert_eq!(w.get("cards", b).await["Stock"], "0");
    assert_eq!(w.get("orders", order).await["State"], "os");
    assert_eq!(w.status(order).await, State::Issued);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn manual_issues_must_match_and_only_dispatch_can_post_the_issued_state(pool: PgPool) {
    let w = Warehouse::new(pool, TEMPLATE).await;
    let order = w.order().await;
    let card = w.card("01", "Chair", 5).await;
    w.line("goods", order, card, 3).await;
    let writer = w.billing(order).await;
    let post = async |value: &str| {
        w.edit(
            "billing",
            writer,
            "State",
            CellWrite::manual(text(value).to_proto()),
        )
        .await
    };
    assert!(post("os").await.is_err());
    w.line("issues", order, card, 1).await;
    let conflict = w.dispatch(order).await;
    assert_eq!(conflict.outcome(), Outcome::Mismatch);
    assert_eq!(conflict.discrepancies[0].missing, "2");
    assert_eq!(w.get("cards", card).await["Stock"], "4");
    w.line("issues", order, card, 2).await;
    assert_eq!(w.dispatch(order).await.outcome(), Outcome::AlreadyIssued);
    assert_eq!(w.get("cards", card).await["Stock"], "2");
    w.edit(
        "orders",
        order,
        "Delivery",
        Cell::Temporal("2027-01-04".into()).to_proto().into(),
    )
    .await
    .unwrap();
    assert_eq!(w.status(order).await, State::Issued);
    assert!(
        w.edit("billing", writer, "State", CellWrite::automatic())
            .await
            .is_err()
    );
    post("k").await.unwrap();
    assert_eq!(w.status(order).await, State::Ready);
    assert_eq!(w.dispatch(order).await.outcome(), Outcome::AlreadyIssued);
    assert_eq!(w.get("cards", card).await["Stock"], "2");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn no_state_or_stock_change_on_stale_order_or_late_insert_failure(pool: PgPool) {
    // The second issue must fail even though stock covers both lines.
    let mut template: serde_json::Value = serde_json::from_str(TEMPLATE).unwrap();
    let issue = template["tables"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|t| t["name"] == "issues")
        .unwrap();
    issue["columns"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|c| c["name"] == "Number")
        .unwrap()["unique"] = true.into();
    let w = Warehouse::new(pool, &template.to_string()).await;
    let order = w.insert("orders", &[("Number", text("01"))]).await;
    assert_eq!(w.status(order).await, State::Disabled);
    let stale = w.request(order).await;
    let stale_status = w.request(order).await;
    w.edit(
        "orders",
        order,
        "Delivery",
        Cell::Temporal("2027-01-04".into()).to_proto().into(),
    )
    .await
    .unwrap();
    assert_eq!(
        w.service
            .get_status(stale_status)
            .await
            .unwrap()
            .into_inner()
            .state(),
        State::Disabled
    );
    assert_eq!(
        w.service.dispatch(stale).await.unwrap_err().code(),
        Code::Aborted
    );
    let card = w.card("01", "Chair", 3).await;
    w.line("goods", order, card, 1).await;
    w.line("goods", order, card, 2).await;
    assert!(w.service.dispatch(w.request(order).await).await.is_err());
    assert_eq!(w.get("cards", card).await["Stock"], "3");
    assert_eq!(w.get("orders", order).await["State"], "k");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn final_invoices_show_dispatch_only_for_matching_issues(pool: PgPool) {
    let w = Warehouse::new(pool, TEMPLATE).await;
    let card = w.card("01", "Chair", 5).await;
    // This profile deliberately has no invoice connection reserving the final
    // values. Push each value through the same billing ledger as an invoice.
    for (state, issued, expected) in [
        ("fv", 0, State::Disabled),
        ("fs", 1, State::Disabled),
        ("fv", 2, State::Issued),
    ] {
        let order = w.order().await;
        w.line("goods", order, card, 2).await;
        if issued != 0 {
            w.line("issues", order, card, issued).await;
        }
        w.edit(
            "billing",
            w.billing(order).await,
            "State",
            CellWrite::manual(text(state).to_proto()),
        )
        .await
        .unwrap();
        assert_eq!(w.status(order).await, expected);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn dispatch_requires_the_callers_posting_update_permission(pool: PgPool) {
    let w = Warehouse::new(pool, TEMPLATE).await;
    let order = w.order().await;
    let card = w.card("01", "Chair", 2).await;
    w.line("goods", order, card, 1).await;
    sqlx::query("UPDATE users SET role = $1 WHERE id = $2")
        .bind(rbac::SUPERADMIN)
        .bind(w.actor)
        .execute(&w.service.db)
        .await
        .unwrap();
    assert_eq!(w.status(order).await, State::Disabled);
    assert_eq!(
        w.service
            .dispatch(w.request(order).await)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(w.get("cards", card).await["Stock"], "2");
    assert_eq!(w.get("orders", order).await["State"], "k");
}
