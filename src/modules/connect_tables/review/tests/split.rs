use super::*;
use super::{
    nested::save,
    outgoing::{delete, edit, money},
};
use serde_json::json;

#[test]
fn shares_round_the_running_total() {
    let column = |id| {
        Some(api::Column {
            id,
            table: Some(api::Table {
                id,
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let spec = api::Share {
        amount: column(1),
        by: column(2),
    };
    let divide = |amount: Cell, weights: &[&str]| {
        let root = data::Record {
            table: 1,
            id: 1,
            cells: [(1, amount)].into(),
        };
        let rows: Vec<_> = weights
            .iter()
            .enumerate()
            .map(|(i, weight)| data::Record {
                table: 2,
                id: i as i64 + 1,
                cells: [(
                    2,
                    if weight.is_empty() {
                        Cell::Empty
                    } else {
                        money(weight)
                    },
                )]
                .into(),
            })
            .collect();
        rows.iter()
            .map(|row| reduced::share(&spec, &root, &rows, row))
            .collect::<Result<Vec<_>>>()
    };
    for (amount, weights, expected) in [
        ("68.40", vec!["105.00", "123.00"], vec!["31.50", "36.90"]),
        ("100.01", vec!["100.00"; 3], vec!["33.34", "33.33", "33.34"]),
        (
            "100.01",
            vec!["105.00", "123.00", "50.00"],
            vec!["37.77", "44.25", "17.99"],
        ),
        ("100.01", vec!["7.00"], vec!["100.01"]),
        (
            "68.40",
            vec!["105.00", "0.00", "", "123.00"],
            vec!["31.50", "0.00", "0.00", "36.90"],
        ),
    ] {
        assert_eq!(
            divide(money(amount), &weights).unwrap(),
            expected.into_iter().map(money).collect::<Vec<_>>()
        );
    }
    assert!(divide(money("1.00"), &["0.00"]).is_err());
    assert_eq!(divide(money("0.00"), &["0.00"]).unwrap(), [money("0.00")]);
    assert_eq!(divide(Cell::Empty, &[""]).unwrap(), [Cell::Empty]);
}

#[test]
fn reduced_keeps_the_same_cents_for_matching_rows() {
    let by = api::Column {
        id: 1,
        table: Some(api::Table {
            id: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let Cell::Money(discount) = money("10.00") else {
        unreachable!()
    };
    let rows = [1, 2, 3, 4].map(|id| data::Record {
        table: 1,
        id,
        cells: [(1, money("10.00"))].into(),
    });
    let matching = || rows.iter().filter(|row| row.id != 2);
    for (row, expected) in matching().zip(["6.67", "6.66", "6.67"]) {
        let part = reduced::portion(discount, &by, matching(), row.id)
            .unwrap()
            .unwrap();
        let Cell::Money(base) = row.read(&by).unwrap() else {
            unreachable!()
        };
        assert_eq!(
            Cell::Money(crate::column_types::money::subtract(base, part).unwrap()),
            money(expected)
        );
    }
}

async fn tables(pool: PgPool) -> (Fixture, serde_json::Value) {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    fixture::table(
        db,
        YEAR,
        "review_weights",
        &[
            ("Code", "text"),
            ("Owner", "link(review_items)"),
            ("Weight", "money"),
            ("Other", "link(review_firms)"),
        ],
    )
    .await;
    fixture::table(
        db,
        YEAR,
        "review_inputs",
        &[
            ("Note", "text"),
            ("Owner", "link(review_items)"),
            ("Amount", "money"),
            ("Number", "text"),
        ],
    )
    .await;
    fixture::table(
        db,
        YEAR,
        "review_shares",
        &[
            ("Part", "money"),
            ("Input", "link(review_inputs)"),
            ("Basis", "link(review_weights)"),
            ("Code", "text"),
        ],
    )
    .await;
    let def = json!({
        "name":"divide","profile":YEAR,"follow":true,"source":{"name":"review_inputs"},
        "groups":[{"key":"parts","main":"part","each_of":{"name":"Owner"},
            "each":{"table":{"name":"review_weights"},"name":"Owner"},
            "targets":[{"key":"part","can_create":true,"table":{"name":"review_shares"},
                "pairs":[
                    {"column":{"name":"Input"},"value":{"kind":{"SourceRecord":{}}}},
                    {"column":{"name":"Basis"},"value":{"kind":{"ThisRecord":{}}}},
                    {"column":{"name":"Part"},"value":{"kind":{"Share":{
                        "amount":{"name":"Amount"},"by":{"table":{"name":"review_weights"},"name":"Weight"}
                    }}}},
                    {"column":{"name":"Code"},"value":{"kind":{"Source":{"table":{"name":"review_weights"},"name":"Code"}},
                        "only_when":[{"column":{"name":"Amount"},"filled":true}]}}
                ]
            }]
        }]
    });
    (f, def)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn rejects_invalid_groups(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), async {
        let (f, def) = tables(pool).await;
        for (path, value) in [
            ("/follow", json!(false)),
            ("/groups/0/each", json!(null)),
            ("/groups/0/each_of", json!(null)),
            ("/groups/0/each_of", json!({"name":"Note"})),
            (
                "/groups/0/each_of",
                json!({"name":"Owner","table":{"name":"review_weights"}}),
            ),
            ("/groups/0/each/name", json!("Other")),
            ("/groups/0/each/name", json!("Code")),
            (
                "/groups/0/targets/0/pairs/0/value/kind",
                json!({"ThisRecord":{}}),
            ),
            (
                "/groups/0/targets/0/pairs/2/value/kind/Share/amount",
                json!({"name":"Note"}),
            ),
            (
                "/groups/0/targets/0/pairs/2/value/kind/Share/by/name",
                json!("Code"),
            ),
            (
                "/groups/0/targets/0/pairs/2/value/kind/Share/by",
                json!({"table":{"name":"review_inputs"},"name":"Amount"}),
            ),
        ] {
            let mut wrong = def.clone();
            *wrong.pointer_mut(path).unwrap() = value;
            assert!(
                save(&f, serde_json::from_value(wrong).unwrap())
                    .await
                    .is_err(),
                "{path}"
            );
        }
        for (key, value) in [
            ("can_leave_out", json!(true)),
            ("link_back", json!({"name":"Basis"})),
            ("through", json!([def["groups"][0]["each"].clone()])),
        ] {
            let mut wrong = def.clone();
            wrong["groups"][0][key] = value;
            assert!(
                save(&f, serde_json::from_value(wrong).unwrap())
                    .await
                    .is_err(),
                "{key}"
            );
        }
        for filled in [false, true] {
            let mut wrong = def.clone();
            let values = if filled { vec!["x"] } else { vec![] };
            wrong["conditions"] =
                json!([{"column":{"name":"Number"},"filled":filled,"values":values}]);
            assert!(
                save(&f, serde_json::from_value(wrong).unwrap())
                    .await
                    .is_err()
            );
        }
        let mut wrong = def;
        wrong["groups"][0]["each"] = json!(null);
        wrong["groups"][0]["each_of"] = json!(null);
        wrong["groups"][0]["targets"][0]["pairs"] =
            json!([wrong["groups"][0]["targets"][0]["pairs"][2].clone()]);
        assert!(
            save(&f, serde_json::from_value(wrong).unwrap())
                .await
                .is_err()
        );
    })
    .await
    .unwrap();
}

async fn records(f: &Fixture, table: i64) -> Vec<data::Record> {
    let mut rows = f.records(table, 20).await;
    rows.reverse();
    rows
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn follows_only_inputs_and_rolls_back_empty_groups(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), follow(pool))
        .await
        .unwrap();
}

async fn follow(pool: PgPool) {
    let (f, def) = tables(pool).await;
    let saved = save(&f, serde_json::from_value(def).unwrap())
        .await
        .unwrap();
    let target = &saved.groups[0].targets[0];
    let table = target.table.as_ref().unwrap().id;
    let numbered = save(
        &f,
        serde_json::from_value(json!({
            "name":"numbered","profile":YEAR,"follow":true,"source":{"name":"review_inputs"},
            "conditions":[{"column":{"name":"Number"},"filled":true}],
            "groups":[{"key":"headers","main":"header","targets":[{"key":"header","can_create":true,
                "table":{"name":"review_firms"},"pairs":[{"column":{"name":"Tax"},"value":{
                    "kind":{"Source":{"table":{"name":"review_inputs"},"name":"Number"}}}}]}]}]
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let headers = numbered.groups[0].targets[0].table.as_ref().unwrap().id;
    let owner = f
        .insert(YEAR, "review_items", &[("Label", text("A"))])
        .await;
    let other = f
        .insert(YEAR, "review_items", &[("Label", text("B"))])
        .await;
    let insert = async |amount: &str| {
        f.try_insert(
            YEAR,
            "review_inputs",
            &[("Owner", link(owner)), ("Amount", money(amount))],
        )
        .await
    };
    let weight = async |parent, code: &str, amount: &str| {
        f.insert(
            YEAR,
            "review_weights",
            &[
                ("Code", text(code)),
                ("Owner", link(parent)),
                ("Weight", money(amount)),
            ],
        )
        .await
    };
    let change = async |id, column: &str, value: Cell| {
        edit(
            &f,
            "review_inputs",
            id,
            &[(column, value.to_proto().into())],
        )
        .await
    };
    let parts = async |id| {
        records(&f, table)
            .await
            .into_iter()
            .filter_map(|row| {
                let read = |index: usize| {
                    row.read(target.pairs[index].column.as_ref().unwrap())
                        .unwrap()
                };
                (read(0).link_id() == Some(id))
                    .then(|| (row.id, read(1).link_id().unwrap(), read(2), read(3)))
            })
            .collect::<Vec<_>>()
    };
    let separate = weight(other, "other", "10.00").await;
    let error = insert("0.00").await.unwrap_err();
    assert!(error.message().contains("review_weights"), "{error}");
    assert!(
        records(&f, saved.source.as_ref().unwrap().id)
            .await
            .is_empty()
    );
    assert!(records(&f, table).await.is_empty());
    let a = weight(owner, "5", "105.00").await;
    let b = weight(owner, "23", "123.00").await;
    let c = weight(owner, "0", "50.00").await;
    let first = insert("100.01").await.unwrap();
    let second = insert("27.80").await.unwrap();
    let original = parts(first).await;
    let unchanged = parts(second).await;
    assert_eq!(
        original
            .iter()
            .map(|r| (r.1, r.2.clone(), r.3.clone()))
            .collect::<Vec<_>>(),
        [
            (a, money("37.77"), text("5")),
            (b, money("44.25"), text("23")),
            (c, money("17.99"), text("0"))
        ]
    );
    assert_eq!(
        unchanged.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
        [money("10.50"), money("12.30"), money("5.00")]
    );
    let refusal = delete(&f, "review_weights", a).await.unwrap_err();
    assert!(refusal.message().contains("review_shares"), "{refusal}");
    edit(
        &f,
        "review_weights",
        a,
        &[("Weight", money("123.00").to_proto().into())],
    )
    .await
    .unwrap();
    assert_eq!(parts(first).await, original);
    assert_eq!(parts(second).await, unchanged);
    change(first, "Note", text("changed")).await.unwrap();
    assert_eq!(parts(first).await, original);
    assert!(records(&f, headers).await.is_empty());
    change(first, "Number", text("1")).await.unwrap();
    assert_eq!(records(&f, headers).await.len(), 1);
    change(first, "Number", Cell::Empty).await.unwrap();
    assert!(records(&f, headers).await.is_empty());
    assert_eq!(parts(first).await, original);
    change(first, "Amount", money("29.60")).await.unwrap();
    let updated = parts(first).await;
    assert_eq!(
        updated
            .iter()
            .map(|r| (r.0, r.2.clone()))
            .collect::<Vec<_>>(),
        [
            (original[0].0, money("12.30")),
            (original[1].0, money("12.30")),
            (original[2].0, money("5.00"))
        ]
    );
    assert_eq!(parts(second).await, unchanged);
    change(first, "Owner", link(other)).await.unwrap();
    let moved = parts(first).await;
    assert_eq!(moved.len(), 1);
    assert_eq!((moved[0].1, moved[0].2.clone()), (separate, money("29.60")));
    delete(&f, "review_inputs", first).await.unwrap();
    assert!(parts(first).await.is_empty());
    assert_eq!(parts(second).await, unchanged);
    let mut tx = f.api.db.begin().await.unwrap();
    record_event(
        &mut crate::tables_data::operations::row_batch::TransactionScope::Borrowed(&mut tx),
        table,
        unchanged[0].0,
        &mut crate::capabilities::contracts::RecordEvent::Sealed {
            pool: f.api.db.pool(),
            at: jiff::Timestamp::now(),
            by: SealedBy::Delivery,
            actor: None,
            workspace: &mut None,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let error = change(second, "Amount", money("12.00")).await.unwrap_err();
    assert_eq!(
        error.message(),
        crate::i18n::text_args("server-connect-sent", &[("table", "review_shares".into())])
    );
    assert_eq!(parts(second).await, unchanged);
}
