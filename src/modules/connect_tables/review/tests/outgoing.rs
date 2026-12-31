use super::*;
use crate::modules::{connect_tables::setup, einvoicing::{self, deliveries::{self, DeliveryStatus}}, xml};
use common::proto::kompress::{common::CellWrite, tables_data as rows};
use std::collections::{BTreeMap, HashMap};

const POSTMAN: &str = "Fixture postman";

pub(super) fn money(amount: &str) -> Cell {
    Cell::Money(common::iso_money::money_from_strings("EUR", amount).unwrap())
}

fn document_message(key: &str) -> String {
    let message = crate::i18n::text_args(key, &[("table", "einvoices".into())]);
    assert!(message.contains("einvoices"));
    message
}

async fn get(f: &Fixture, table: &str, id: i64) -> rows::GetTableDataResponse {
    tables_data::get_table_data(
        &f.api.db,
        rows::GetTableDataRequest {
            profile_name: YEAR.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap()
}

pub(super) async fn edit(
    f: &Fixture,
    table: &str,
    id: i64,
    fields: &[(&str, CellWrite)],
) -> Result<rows::PutTableDataResponse> {
    edit_in(f, YEAR, table, id, fields).await
}

async fn edit_in(
    f: &Fixture,
    profile: &str,
    table: &str,
    id: i64,
    fields: &[(&str, CellWrite)],
) -> Result<rows::PutTableDataResponse> {
    let old = get(f, table, id).await;
    tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        &f.api.db,
        rows::PutTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            id,
            expected_revision: old.data["row_revision"].parse().unwrap(),
            data: fields
                .iter()
                .map(|(key, value)| ((*key).into(), value.clone()))
                .collect(),
        },
        f.actor,
        &f.api.indexer,
        "UTC",
        None,
    )
    .await
}

// What the delete dialog names as something to delete first.
pub(super) async fn blockers(f: &Fixture, table: &str, id: i64) -> BTreeMap<String, Vec<i64>> {
    use rows::tables_data_server::TablesData;
    let service = tables_data::grpc::TablesDataService {
        db_pool: f.api.db.clone(),
        indexer_tx: f.api.indexer.clone(),
    };
    let input = rows::DeletionBlockersRequest {
        profile_name: YEAR.into(),
        table_name: table.into(),
        id,
        ..Default::default()
    };
    let found = service.list_deletion_blockers(request(f.actor, input)).await.unwrap().into_inner();
    assert!(!found.restricted);
    assert!(found.groups.iter().all(|group| group.count == group.ids.len() as i64));
    found.groups.into_iter().map(|group| (group.table_name, group.ids)).collect()
}

pub(super) async fn delete(f: &Fixture, table: &str, id: i64) -> Result<()> {
    let old = get(f, table, id).await;
    tables_data::operations::delete_table_data::delete_table_data(
        &f.api.db,
        rows::DeleteTableDataRequest {
            profile_name: YEAR.into(),
            table_name: table.into(),
            record_id: id,
            expected_revision: old.data["row_revision"].parse().unwrap(),
        },
        &f.api.indexer,
        Some(f.actor),
    )
    .await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP"]
#[serial_test::serial]
async fn outgoing_follow(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), exercise(pool))
        .await
        .unwrap();
}

async fn exercise(pool: PgPool) {
    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let fields: HashMap<&str, &str> = serde_json::from_str(include_str!("outgoing.json")).unwrap();
    // Keep the invoice header for the delivery and the amounts supplied by the year.
    let mut global = setup::tests::invoice_preset("Peppol invoice");
    let profile = &mut global["profile"];
    profile["einvoicing"]["channels"][0]["name"] = POSTMAN.into();
    profile["einvoicing"]["channels"][0]["protocol"] = "ipostar".into();
    profile["einvoicing"]["channels"][0]["participant_id"] = "0245:2020123456".into();
    profile["einvoicing"]["channels"][0]["layouts"] = serde_json::json!([]);
    profile["einvoicing"]["formats"]
        .as_array_mut()
        .unwrap()
        .truncate(1);
    profile["xml_mappings"][0]["nodes"]
        .as_array_mut()
        .unwrap()
        .retain(|n| {
            matches!(
                n["path"].as_str(),
                Some(
                    "cbc:CustomizationID"
                        | "cbc:ProfileID"
                        | "cbc:ID"
                        | "cbc:IssueDate"
                        | "cbc:DueDate"
                        | "cbc:InvoiceTypeCode"
                        | "cbc:DocumentCurrencyCode"
                        | "cac:Delivery/cbc:ActualDeliveryDate"
                )
            )
        });
    global["tables"].as_array_mut().unwrap().retain_mut(|t| {
        let keep: &[&str] = match t["name"].as_str().unwrap() {
            "einvoice_adresar" => &[fields["company"], fields["account"], "Currency code"],
            "einvoice_accounts" => &["Invoice", "IBAN", "Payment means"],
            "einvoices" => &[
                "Number",
                "Issue date",
                "Due date",
                "Delivery date",
                "Type code",
                "Seller",
                "Buyer",
                "Line total",
                "Tax exclusive total",
                "Tax total",
                "Tax inclusive total",
                "Payable amount",
            ],
            "einvoice_lines" => &[
                "Invoice",
                "Line ID",
                "Order line reference",
                "Item",
                "Quantity",
                "Unit",
                "Unit price",
                "Line amount",
                "VAT row",
                "Price base quantity",
            ],
            "einvoice_discounts" => &[
                "Invoice",
                "VAT row",
                "Charge",
                "Amount",
                "Discount",
                "Surcharge",
            ],
            "einvoice_line_discounts" => &["Invoice", "Line", "Charge", "Amount", "Net change"],
            "einvoice_vat" => return true,
            _ => return false,
        };
        for (key, name) in [("columns", "name"), ("validations", "column")] {
            if let Some(items) = t.get_mut(key).and_then(serde_json::Value::as_array_mut) {
                items.retain(|item| keep.contains(&item[name].as_str().unwrap()));
            }
        }
        if let Some(columns) = t.get_mut("row_display_columns").and_then(serde_json::Value::as_array_mut) {
            columns.retain(|column| keep.contains(&column.as_str().unwrap()));
        }
        true
    });
    setup::tests::import(&db, "global", global.to_string(), writer.actor).await;
    sqlx::query("UPDATE einvoicing_channels SET disabled = FALSE WHERE name = $1")
        .bind(POSTMAN).execute(&pool).await.unwrap();
    let mut year = setup::tests::year_file();
    let mut connections = year["profile"]["table_connections"].take();
    connections
        .as_array_mut()
        .unwrap()
        .retain(|c| c["follow"] == true);
    let name = connections[0]["name"].as_str().unwrap().to_owned();
    // The complete year is imported by the receipt tests.
    let tables: std::collections::HashSet<_> =
        ["address", "order", "item_table", "card", "line", "posting"]
            .map(|t| fields[t])
            .into();
    setup::tests::only_tables(&mut year, &tables);
    // This reduced sales profile has one VAT rate of 23% for the whole order.
    let from = |column: &str, table: &str, name: &str| serde_json::json!({
        "column": {"name": column},
        "value": {"kind": {"Source": {"table": {"name": table}, "name": name}}}
    });
    for target in connections[0]["groups"].as_array_mut().unwrap().iter_mut()
        .flat_map(|group| group["targets"].as_array_mut().unwrap())
    {
        let pairs = match target["key"].as_str().unwrap() {
            "invoice" => vec![
                from("Line total", fields["order"], "Net"),
                from("Tax exclusive total", fields["order"], "Net"),
                from("Tax total", fields["order"], "VAT"),
                from("Tax inclusive total", fields["order"], "Gross"),
                from("Payable amount", fields["order"], "Gross"),
            ],
            "vat" => vec![
                from("Taxable amount", fields["order"], "Net"),
                from("Tax amount", fields["order"], "VAT"),
            ],
            "line" => vec![
                from("Line amount", fields["line"], fields["line_amount"]),
                serde_json::json!({"column": {"name": "Price base quantity"}, "value": {"kind": {"Fixed": {"kind": {"Decimal": "1"}}}}}),
            ],
            "account" => vec![
                serde_json::json!({"column": {"name": "Payment means"}, "value": {"kind": {"Fixed": {"kind": {"Text": "30"}}}}}),
            ],
            _ => continue,
        };
        target["pairs"].as_array_mut().unwrap().extend(pairs);
    }
    // Both the reference and the letter reach the mapping through the line.
    let line = connections[0]["groups"][1]["targets"].as_array_mut().unwrap().iter_mut()
        .find(|t| t["key"] == "line").unwrap();
    line["pairs"].as_array_mut().unwrap().push(serde_json::json!({
        "column": {"name": "Order line reference"},
        "value": {
            "kind": {"Source": {"table": {"name": fields["line"]}, "name": "Reference"}},
            "only_when": [{"column": {"table": {"name": fields["line"]}, "name": fields["state"]}, "values": ["k"]}]
        }
    }));
    year["profile"]["table_connections"] = connections;
    year["tables"].as_array_mut().unwrap().sort_by_key(|t| t["name"] != fields["line"]);
    for table in year["tables"].as_array_mut().unwrap() {
        if table["name"] == fields["posting"] {
            continue;
        }
        let table = table.as_object_mut().unwrap();
        for key in [
            "carry",
            "ui_helper",
            "indexes",
            "scripts",
            "row_display_columns",
        ] {
            table.remove(key);
        }
        if table["name"] == fields["card"] {
            table.remove("lifecycle_policy");
        }
        table
            .get_mut("columns")
            .unwrap()
            .as_array_mut()
            .unwrap()
            .retain(|c| fields.values().any(|name| c["name"] == *name));
        if table["name"] == fields["order"] {
            for name in ["Net", "VAT", "Gross"] {
                table["columns"].as_array_mut().unwrap().push(serde_json::json!({
                    "name": name, "field_type": "money", "currency": "EUR", "rounding": "half_up"
                }));
            }
            let net = format!(r#"(steel_related_aggregate "sum" "{line}" "{}" "{line}")"#,
                fields["line_amount"], line = fields["line"]);
            table.insert("scripts".into(), serde_json::json!([
                {"column": "Net", "script": net, "description": "Order subtotal"},
                {"column": "VAT", "script": r#"(money-mul (steel_get_column "Net") (decimal "0.23"))"#, "description": "VAT at 23 percent"},
                {"column": "Gross", "script": r#"(money-add (steel_get_column "Net") (steel_get_column "VAT"))"#, "description": "Order total"}
            ]));
        }
        if table["name"] == fields["line"] {
            table.insert("scripts".into(), serde_json::json!([{
                "column": fields["line_amount"], "description": "Order line before VAT",
                "script": format!(r#"(money-mul (steel_get_column "{}") (steel_get_column "{}"))"#, fields["unit_price"], fields["quantity"])
            }]));
            table["columns"].as_array_mut().unwrap().push(serde_json::json!({
                "name": "Reference",
                "linked_value": {"link_column": fields["order_number"], "source_column": fields["order_number"]}
            }));
        }
    }
    setup::tests::import(&db, YEAR, year.to_string(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let mut tx = db.begin().await.unwrap();
    let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, YEAR)
        .await
        .unwrap();
    let mut saved = setup::load(&mut tx, schema, &name).await.unwrap();
    assert!(saved.groups[1].each.as_ref().unwrap().table.as_ref().unwrap().id < saved.source.as_ref().unwrap().id);
    let mut invalid = saved.clone();
    invalid.conditions[0].values.push("unknown".into());
    assert_eq!(setup::put(&mut tx, invalid, &name).await.unwrap_err().code(), Code::InvalidArgument);
    for (key, field) in [("invoice", "Due date"), ("line", "Unit")] {
        let mut invalid = saved.clone();
        let target = invalid.groups.iter_mut().flat_map(|g| &mut g.targets).find(|t| t.key == key).unwrap();
        let mut pair = target.pairs.iter().find(|p| p.column.as_ref().unwrap().name == field).unwrap().clone();
        if key == "invoice" {
            target.seal_date = pair.column;
        } else {
            pair.value.as_mut().unwrap().kind = Some(api::value::Kind::Fixed(text("KGM").to_proto()));
            target.on_seal.push(pair);
        }
        let error = setup::put(&mut tx, invalid, &name).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-connect-seal-target");
    }
    tx.rollback().await.unwrap();
    let (indexer, mut rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture {
        api: ReviewService { db, indexer },
        actor,
    };
    let party = async |name: &str| -> i64 {
        sqlx::query_scalar("INSERT INTO company_directory (schema_id, name, country_code) SELECT id, $1, 'SK' FROM schemas WHERE name = 'global' RETURNING id")
        .bind(name).fetch_one(&f.api.db).await.unwrap()
    };
    let customer = party("Buyer").await;
    let address = f
        .insert(
            "global",
            fields["address"],
            &[(fields["company"], link(customer))],
        )
        .await;
    let seller = f
        .insert(
            "global",
            "einvoice_adresar",
            &[
                (fields["company"], link(party("Seller").await)),
                (fields["account"], text("SK3112000000198742637541")),
                ("Currency code", text("EUR")),
            ],
        )
        .await;
    let date = Cell::Temporal("2026-12-01".into());
    let order = async |order: &str, number: &str| {
        f.insert(
            YEAR,
            fields["order"],
            &[
                (fields["order_number"], text(order)),
                (fields["number"], text(number)),
                (fields["buyer"], link(address)),
                (fields["date"], date.clone()),
            ],
        )
        .await
    };
    let source = order("1508", "2601").await;
    let tracked = async |source: i64| -> taken::Taken {
        sqlx::query_scalar::<_, sqlx::types::Json<taken::Taken>>(
            "SELECT taken FROM table_connection_reviews WHERE source_id = $1",
        )
        .bind(source)
        .fetch_one(&f.api.db)
        .await
        .unwrap()
        .0
    };
    let post = async |source: i64, value: &str| {
        f.insert(YEAR, fields["posting"], &[
            (fields["order"], link(source)),
            (fields["date"], date.clone()),
            (fields["state"], text(value)),
        ]).await
    };
    let no_draft = async |source: i64| {
        sqlx::query_scalar::<_, bool>("SELECT NOT EXISTS (SELECT 1 FROM table_connection_reviews WHERE source_id = $1)")
            .bind(source).fetch_one(&f.api.db).await.unwrap()
    };
    assert_eq!(get(&f, fields["order"], source).await.data[fields["state"]], "e");
    assert!(no_draft(source).await);
    let posting = post(source, "e").await;
    assert!(no_draft(source).await);
    let letter = async |value: &str| {
        edit(&f, fields["posting"], posting, &[(fields["state"], text(value).to_proto().into())]).await
    };
    letter("k").await.unwrap();
    assert_eq!(get(&f, fields["order"], source).await.data[fields["state"]], "k");
    let draft = tracked(source).await;
    assert_eq!(draft.rows[0].targets["posting"], posting);
    let invoice = draft.rows[0].targets["invoice"];
    assert_eq!(draft.rows[0].targets["seller"], seller);
    let initial = get(&f, "einvoices", invoice).await;
    assert_eq!(initial.data["Number"], "2601");
    assert_eq!(initial.data["Delivery date"], "2026-12-01");
    assert!(!initial.data["Issue date"].is_empty());
    let chosen = if initial.data["Issue date"] == "2026-12-10" { "2026-12-11" } else { "2026-12-10" };
    let date_input = Cell::Temporal(chosen.into()).to_proto();
    edit(&f, "einvoices", invoice, &[("Issue date", date_input.clone().into())]).await.unwrap();
    assert!(edit(&f, "einvoices", invoice, &[("Delivery date", date_input.into())]).await.is_err());
    assert!(
        f.preview(&api::ReviewRequest {
            profile: YEAR.into(),
            connection: saved.name.clone(),
            source,
            ..Default::default()
        })
        .await
        .is_err()
    );
    let due = Cell::Temporal("2027-01-02".into());
    edit(
        &f,
        "einvoices",
        invoice,
        &[("Due date", due.to_proto().into())],
    )
    .await
    .unwrap();
    let buyer = f
        .insert(
            "global",
            "einvoice_adresar",
            &[(fields["company"], link(party("Manual").await))],
        )
        .await;
    edit(
        &f,
        "einvoices",
        invoice,
        &[("Buyer", link(buyer).to_proto().into())],
    )
    .await
    .unwrap();
    let buyer_revision = get(&f, "einvoices", invoice).await.data["row_revision"].clone();
    edit(
        &f,
        fields["order"],
        source,
        &[(fields["driver"], text("Eva").to_proto().into())],
    )
    .await
    .unwrap();
    assert_eq!(
        get(&f, "einvoices", invoice).await.data["row_revision"],
        buyer_revision
    );
    assert_eq!(delete(&f, "einvoices", invoice).await.unwrap_err().message(),
        taken::change_source(saved.source.as_ref().unwrap()).message());
    let mut tx = f.api.db.begin().await.unwrap();
    crate::capabilities::registry().delete_profile(&mut tx, schema).await.unwrap();
    let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM table_row_locks WHERE owner_module = $1")
        .bind(crate::modules::connect_tables::ID).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(locks, 0);
    tx.rollback().await.unwrap();
    let add = async |source: i64, name: &str| {
        let item = f
            .insert(YEAR, fields["item_table"], &[(fields["item"], text(name))])
            .await;
        let card = f
            .insert(
                YEAR,
                fields["card"],
                &[
                    (fields["item_link"], link(item)),
                    (fields["card_link"], text(name)),
                    (fields["price"], money("2.00")),
                    (fields["rate"], Cell::Decimal(dec!(23))),
                ],
            )
            .await;
        let data = [
            (fields["order_number"], link(source)),
            (fields["card_link"], link(card)),
            (fields["quantity"], Cell::Decimal(dec!(1))),
        ];
        let response =
            tables_data::operations::post_table_data::post_table_data_idempotent_for_timezone(
                &f.api.db,
                rows::PostTableDataRequest {
                    profile_name: YEAR.into(),
                    table_name: fields["line"].into(),
                    data: common::cell_input::value_writes(
                        data.into_iter().map(|(key, v)| (key.into(), v.to_proto())),
                    ),
                },
                f.actor,
                uuid::Uuid::new_v4(),
                &f.api.indexer,
                "UTC",
                None,
            )
            .await
            .unwrap();
        let current = get(&f, fields["line"], response.inserted_id).await;
        assert_eq!(
            current.data["row_revision"],
            response.row_revision.to_string()
        );
        assert_eq!(current.data[fields["state"]], "k");
        response.inserted_id
    };
    let first = add(source, "Pero").await;
    let second = add(source, "Papier").await;
    let draft = tracked(source).await;
    assert_eq!(draft.rows[1].targets["vat"], draft.rows[2].targets["vat"]);
    let line = draft.rows[1].targets["line"];
    let line2 = draft.rows[2].targets["line"];
    // Reusing a generated invoice on later saves preserves its origin, as
    // well as the account created for it and the lines from the order.
    let origin = saved.source.as_ref().unwrap().id;
    for (table, id) in [
        ("einvoices", invoice), ("einvoice_accounts", draft.rows[0].targets["account"]),
        ("einvoice_lines", line), ("einvoice_lines", line2),
    ] {
        let links = version_edges(&f, YEAR, table, id, true).await;
        assert!(links.iter().any(|e| (e.table, e.row) == (origin, source) && e.main && e.incoming));
    }
    let data = get(&f, "einvoice_lines", line).await.data;
    assert_eq!(data["Unit"], "H87");
    assert_eq!(data["Order line reference"], "1508");
    assert_eq!(data["Item"], "Pero");
    assert_eq!(data["Unit price"], "2.00");
    let card: i64 = get(&f, fields["line"], first).await.data[fields["card_link"]].parse().unwrap();
    let item: i64 = get(&f, fields["card"], card).await.data[fields["item_link"]].parse().unwrap();
    let rename = async |name: &str| {
        edit(&f, fields["item_table"], item, &[(fields["item"], text(name).to_proto().into())]).await.unwrap();
        assert_eq!(get(&f, fields["card"], card).await.data[fields["item"]], name);
        assert_eq!(get(&f, fields["line"], first).await.data[fields["item"]], name);
    };
    rename("Blue pen").await;
    assert_eq!(get(&f, "einvoice_lines", line).await.data["Item"], "Blue pen");
    assert!(delete(&f, "einvoice_lines", line).await.is_err());
    let quantity = Cell::Decimal(dec!(2)).to_proto();
    assert!(
        edit(
            &f,
            "einvoice_lines",
            line,
            &[("Quantity", quantity.clone().into())]
        )
        .await
        .is_err()
    );
    edit(
        &f,
        "einvoice_lines",
        line,
        &[("Unit", text("XBX").to_proto().into())],
    )
    .await
    .unwrap();
    let change = async |id| {
        let response = edit(
            &f,
            fields["line"],
            id,
            &[(fields["quantity"], quantity.clone().into())],
        )
        .await
        .unwrap();
        assert_eq!(
            get(&f, fields["line"], id).await.data["row_revision"],
            response.row_revision.to_string()
        );
    };
    tokio::join!(change(first), change(second));
    assert_eq!(tracked(source).await.rows.len(), 3);
    assert_eq!(get(&f, "einvoice_lines", line).await.data["Unit"], "XBX");
    assert_eq!(get(&f, "einvoice_lines", line2).await.data["Line ID"], "2");
    let header = get(&f, "einvoices", invoice).await.data;
    assert_eq!(header["Issue date"], chosen);
    assert_eq!(header["Due date"], "2027-01-02");
    assert_eq!(header["Tax inclusive total"], "9.84");
    assert_eq!(header["Payable amount"], "9.84");
    assert_eq!(get(&f, "einvoice_lines", line).await.data["Line amount"], "4.00");
    let vat = get(&f, "einvoice_vat", draft.rows[1].targets["vat"]).await.data;
    assert_eq!(vat["Taxable amount"], "8.00");
    assert_eq!(vat["Tax amount"], "1.84");
    delete(&f, fields["line"], second).await.unwrap();
    assert_eq!(tracked(source).await.rows.len(), 2);
    assert_eq!(
        get(&f, "einvoices", invoice).await.data["Tax inclusive total"],
        "4.92"
    );
    assert_eq!(get(&f, "einvoices", invoice).await.data["Issue date"], chosen);

    assert_eq!(letter("fs").await.unwrap_err().message(), document_message("server-connect-after-send"));
    assert_eq!(tracked(source).await.rows[0].targets["invoice"], invoice);
    let external = order("1510", "2610").await;
    let move_posting = async || {
        edit(&f, fields["posting"], posting, &[(fields["order"], link(external).to_proto().into())]).await
    };
    let reserve = async |id, sandbox| {
        deliveries::seed(&f.api.db, "global", POSTMAN, id, sandbox).await
    };
    let finish = async |id, status| {
        deliveries::finish(&f.api.db, "global", Some(actor), id, status, "").await;
    };
    let attempt = reserve(invoice, false).await;
    let sending = document_message("server-connect-sending");
    assert!(edit(&f, fields["order"], source, &[(fields["date"], Cell::Empty.to_proto().into())]).await.is_err());
    assert!(edit(&f, fields["line"], first, &[(fields["quantity"], Cell::Decimal(dec!(4)).to_proto().into())]).await.is_err());
    let later = Cell::Temporal("2026-12-02".into());
    edit(&f, fields["posting"], posting, &[(fields["date"], later.to_proto().into())]).await.unwrap();
    edit(&f, fields["posting"], posting, &[(fields["date"], date.to_proto().into())]).await.unwrap();
    assert_eq!(letter("s").await.unwrap_err().message(), sending);
    assert_eq!(delete(&f, fields["posting"], posting).await.unwrap_err().message(), sending);
    // Moving it asks for a review first, and the review itself refuses.
    let revision = get(&f, fields["posting"], posting).await.data["row_revision"].parse().unwrap();
    let review = tables_data::operations::owner_move::run(
        &f.api.db, &f.api.indexer,
        rows::PutTableDataRequest {
            profile_name: YEAR.into(),
            table_name: fields["posting"].into(),
            id: posting,
            expected_revision: revision,
            data: HashMap::from([(fields["order"].into(), link(external).to_proto().into())]),
        },
        actor, "UTC", None, None, Default::default(), false,
    ).await;
    assert_eq!(review.unwrap_err().message(), sending);
    assert_eq!(move_posting().await.unwrap_err().message(), crate::i18n::text("server-review-required"));
    assert!(no_draft(external).await);
    assert_eq!(get(&f, fields["posting"], posting).await.data[fields["state"]], "k");
    finish(attempt.id, DeliveryStatus::Failed).await;
    assert_eq!(letter("s").await.unwrap_err().message(), sending);
    finish(attempt.id, DeliveryStatus::Rejected).await;
    assert_eq!(move_posting().await.unwrap_err().message(), crate::i18n::text("server-review-required"));
    assert_eq!(tracked(source).await.rows[0].targets["invoice"], invoice);

    let renumber = async |number: &str| {
        edit(&f, fields["order"], source, &[(fields["number"], text(number).to_proto().into())])
            .await.unwrap();
    };
    renumber("2602").await;
    assert_eq!(get(&f, "einvoices", invoice).await.data["Number"], "2602");
    finish(reserve(invoice, true).await.id, DeliveryStatus::Tested).await;

    let unit = saved.groups.iter_mut().flat_map(|g| &mut g.targets)
        .find(|t| t.key == "line").unwrap().pairs.iter_mut()
        .find(|p| p.column.as_ref().is_some_and(|c| c.name == "Unit")).unwrap();
    unit.value.as_mut().unwrap().kind = Some(api::value::Kind::Fixed(text("KGM").to_proto()));
    let mut tx = f.api.db.begin().await.unwrap();
    let saved = setup::put(&mut tx, saved, &name).await.unwrap();
    tx.commit().await.unwrap();
    assert!(delete(&f, "einvoices", invoice).await.is_err());
    renumber("2603").await;
    let updated = tracked(source).await;
    assert_eq!(updated.rows[0].targets["invoice"], invoice);
    assert_eq!(updated.rows[1].targets["line"], line);
    assert_eq!(get(&f, "einvoices", invoice).await.data["Number"], "2603");
    assert_eq!(get(&f, "einvoice_lines", line).await.data["Unit"], "XBX");

    let discount = f.insert("global", "einvoice_discounts", &[
        ("Invoice", link(invoice)),
        ("VAT row", link(updated.rows[1].targets["vat"])),
        ("Charge", Cell::Boolean(false)),
        ("Amount", money("1.00")),
    ]).await;
    assert_eq!(get(&f, "einvoices", invoice).await.data["Payable amount"], "4.92");
    letter("e").await.unwrap();
    let discounts = crate::catalog::shared::table_resolution::resolve_visible_table(
        &f.api.db, "global", "einvoice_discounts",
    ).await.unwrap();
    assert!(write::revision(&mut f.api.db.acquire().await.unwrap(), discounts.table_definition_id, discount)
        .await.unwrap().is_none());
    assert_eq!(
        get(&f, fields["line"], first).await.data[fields["state"]],
        "e"
    );
    let table = saved.groups[0]
        .targets
        .iter()
        .find(|t| t.key == "invoice")
        .unwrap()
        .table
        .as_ref()
        .unwrap()
        .id;
    let gone = async |id| {
        write::revision(&mut f.api.db.acquire().await.unwrap(), table, id)
            .await
            .unwrap()
            .is_none()
    };
    assert!(gone(invoice).await);
    assert!(no_draft(source).await);
    let revision = get(&f, fields["posting"], posting).await.data["row_revision"].parse().unwrap();
    let options = crate::capabilities::RowOptions::new(Default::default(), vec![]);
    while rx.try_recv().is_ok() {}
    let mut batch = tables_data::operations::row_batch::RowBatch::begin(&f.api.db, &f.api.indexer, options).await.unwrap();
    batch.update(rows::PutTableDataRequest {
        profile_name: YEAR.into(),
        table_name: fields["posting"].into(),
        id: posting,
        expected_revision: revision,
        data: HashMap::from([(fields["state"].into(), text("k").to_proto().into())]),
    }, actor, "UTC", None).await.unwrap();
    let next: i64 = sqlx::query_scalar("SELECT target_id FROM table_connection_reviews WHERE source_id = $1")
        .bind(source).fetch_one(batch.connection()).await.unwrap();
    assert!(rx.is_empty());
    batch.commit().await.unwrap();
    assert!(!rx.is_empty());
    assert_ne!(invoice, next);
    letter("s").await.unwrap();
    assert!(gone(next).await);
    assert!(no_draft(source).await);
    assert!(version_edges(&f, YEAR, "einvoices", next, true).await.is_empty());
    assert_eq!(get(&f, fields["line"], first).await.data[fields["state"]], "s");
    assert_eq!(get(&f, fields["posting"], posting).await.data[fields["date"]], "2026-12-01");

    let other = Fixture {
        api: ReviewService { db: f.api.db.clone(), indexer: f.api.indexer.clone() },
        actor: writer.actor,
    };
    let update = [(fields["quantity"], Cell::Decimal(dec!(3)).to_proto().into())];
    let (edited, posted) = tokio::join!(edit(&other, fields["line"], first, &update), letter("k"));
    edited.unwrap();
    posted.unwrap();
    let recreated = tracked(source).await.rows[0].targets["invoice"];
    assert_ne!(next, recreated);
    assert_eq!(tracked(source).await.rows.len(), 2);
    assert_eq!(get(&f, "einvoices", recreated).await.data["Tax inclusive total"], "7.38");
    let new_line = tracked(source).await.rows[1].targets["line"];
    assert_eq!(get(&f, "einvoice_lines", new_line).await.data["Unit"], "KGM");
    assert_eq!(
        get(&f, fields["line"], first).await.data[fields["state"]],
        "k"
    );

    let retire = async |profile: &str, table: &str, id| {
        let revision = get(&f, table, id).await.data["row_revision"].parse().unwrap();
        tables_data::operations::retire_row(
            &f.api.db, profile, table, id, revision, Some(actor), "", &f.api.indexer,
        ).await.unwrap().row_revision
    };
    let unretire = async |profile: &str, table: &str, id, revision| {
        tables_data::operations::unretire_row(
            &f.api.db, profile, table, id, revision, Some(actor), "", &f.api.indexer,
        ).await.unwrap();
    };
    let retired = retire(YEAR, fields["order"], source).await;
    assert_eq!(tracked(source).await.rows[1].targets["line"], new_line);
    unretire(YEAR, fields["order"], source, retired).await;

    edit(&f, "einvoices", recreated, &[("Seller", link(seller).to_proto().into())]).await.unwrap();
    let retired = retire("global", "einvoices", recreated).await;
    let unfinished = f
        .insert(
            YEAR,
            fields["order"],
            &[(fields["order_number"], text("1509"))],
        )
        .await;
    let temporary = post(unfinished, "k").await;
    let empty = tracked(unfinished).await.rows[0].targets["invoice"];
    assert_eq!(tracked(unfinished).await.rows[0].targets["seller"], seller);
    unretire("global", "einvoices", recreated, retired).await;
    delete(&f, fields["posting"], temporary).await.unwrap();
    assert!(gone(empty).await);
    assert_eq!(get(&f, fields["order"], unfinished).await.data[fields["state"]], "e");
    delete(&f, fields["order"], unfinished).await.unwrap();

    // Only the seal sets the final letter, also without a draft.
    let issued = post(external, "os").await;
    let refused = edit(&f, fields["posting"], issued, &[(fields["state"], text("fs").to_proto().into())]).await;
    assert_eq!(refused.unwrap_err().message(), document_message("server-connect-after-send"));
    assert_eq!(get(&f, fields["order"], external).await.data[fields["state"]], "os");
    assert!(no_draft(external).await);

    let revision = get(&f, "einvoices", recreated).await.data["row_revision"]
        .parse()
        .unwrap();
    tables_data::operations::freeze_row(
        &f.api.db,
        "global",
        "einvoices",
        recreated,
        revision,
        Some(f.actor),
        "",
    )
    .await
    .unwrap();
    finish(reserve(recreated, true).await.id, DeliveryStatus::Tested).await;
    assert_eq!(letter("s").await.unwrap_err().message(), document_message("server-connect-locked"));
    let delivery = reserve(recreated, false).await;
    // A replacement can leave an obsolete id in the saved selection. Seal by the current match.
    sqlx::query("UPDATE table_connection_reviews SET taken = jsonb_set(taken, '{rows,0,targets,posting}', to_jsonb($2::bigint))
                 WHERE target_id = $1")
        .bind(recreated).bind(issued).execute(&f.api.db).await.unwrap();
    let revision = get(&f, fields["posting"], posting).await.data["row_revision"].parse().unwrap();
    let frozen = tables_data::operations::freeze_row(
        &f.api.db, YEAR, fields["posting"], posting, revision, Some(actor), "",
    ).await.unwrap();
    finish(delivery.id, DeliveryStatus::Accepted).await;
    let pending = async || {
        sqlx::query_scalar::<_, bool>("SELECT seal_pending FROM einvoicing_deliveries WHERE id = $1")
            .bind(delivery.id).fetch_one(&f.api.db).await.unwrap()
    };
    assert!(pending().await);
    assert!(!tracked(source).await.sealed);
    tables_data::operations::unfreeze_row(
        &f.api.db, YEAR, fields["posting"], posting, frozen.row_revision, Some(actor), "",
    ).await.unwrap();
    sqlx::query("UPDATE table_connection_reviews SET taken = jsonb_set(taken, '{actor}', to_jsonb($2::uuid))
                 WHERE target_id = $1")
        .bind(recreated).bind(uuid::Uuid::new_v4()).execute(&f.api.db).await.unwrap();
    deliveries::settle(&f.api.db, "global", None, delivery.id).await;
    assert!(!pending().await);
    let sealed = tracked(source).await;
    assert!(sealed.sealed);
    let error = edit(&f, fields["order"], source, &[(fields["order_number"], text("1511").to_proto().into())])
        .await.unwrap_err();
    assert_eq!(error.message(), document_message("server-connect-sent"));
    assert_eq!(get(&f, fields["order"], source).await.data[fields["order_number"]], "1508");
    rename("Green pen").await;
    assert_eq!(get(&f, "einvoice_lines", new_line).await.data["Item"], "Blue pen");
    assert_eq!(sealed.rows[0].targets["posting"], posting);
    let at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "SELECT locked_at FROM table_row_locks WHERE table_definition_id = $1 AND row_id = $2 AND lock_level = 'sealed'",
    ).bind(table).bind(recreated).fetch_one(&f.api.db).await.unwrap();
    assert!(sealed.actor.is_nil());
    let sent = get(&f, fields["posting"], posting).await.data;
    assert_eq!(sent[fields["date"]], at.to_jiff().in_tz("UTC").unwrap().date().to_string());
    assert_eq!(sent[fields["state"]], "fs");
    assert_eq!(get(&f, fields["order"], source).await.data[fields["state"]], "fs");
    let final_letter = document_message("server-connect-final-letter");
    assert!(final_letter.contains(&document_message("server-connect-sent")));
    assert_eq!(letter("k").await.unwrap_err().message(), final_letter);
    assert_eq!(edit(&f, fields["posting"], posting, &[(fields["date"], date.to_proto().into())])
        .await.unwrap_err().message(), final_letter);
    assert_eq!(delete(&f, fields["posting"], posting).await.unwrap_err().message(), final_letter);
    assert_eq!(
        get(&f, fields["line"], first).await.data[fields["state"]],
        "fs"
    );
    assert!(delete(&f, fields["line"], first).await.is_err());
    assert!(
        edit(
            &f,
            fields["order"],
            source,
            &[(fields["number"], text("2605").to_proto().into())]
        )
        .await
        .is_err()
    );
    let mut tx = f.api.db.begin().await.unwrap();
    let mut renamed = saved;
    renamed.name.push_str(" edited");
    let mut renamed = setup::put(&mut tx, renamed, &name).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(delete(&f, fields["line"], first).await.unwrap_err().message(), document_message("server-connect-sent"));
    edit(
        &f,
        fields["order"],
        source,
        &[(fields["driver"], text("Adam").to_proto().into())],
    )
    .await
    .unwrap();

    renamed.groups[0].key.push_str("_changed");
    let mut tx = f.api.db.begin().await.unwrap();
    setup::put(&mut tx, renamed, "").await.unwrap();
    tx.commit().await.unwrap();
    assert!(!gone(recreated).await);
    let detached: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM table_connection_reviews)
            AND NOT EXISTS (SELECT 1 FROM table_row_locks WHERE owner_module = $1)",
    )
    .bind(crate::modules::connect_tables::ID)
    .fetch_one(&f.api.db)
    .await
    .unwrap();
    assert!(detached);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP2 pointing to sklad_a_predaj2.kompress-profile.json"]
#[serial_test::serial]
async fn warehouse_order_keeps_the_chosen_contacts_and_replaces_the_seller_account(pool: PgPool) {
    let f = fixture::warehouse(&pool).await;
    let company = async |name: &str| {
        sqlx::query_scalar::<_, i64>(
            "INSERT INTO company_directory (schema_id, name, country_code)
             SELECT id, $1, 'SK' FROM schemas WHERE name = 'global' RETURNING id",
        ).bind(name).fetch_one(&pool).await.unwrap()
    };
    let contact = async |firm, name: &str, iban: &str| {
        f.insert("global", "adresar", &[("Firma", link(firm)), ("Kontakt", text(name)), ("Ucet", text(iban))]).await
    };
    let customer = company("Buyer").await;
    let first = contact(customer, "First", "").await;
    let buyer = contact(customer, "Second", "").await;
    let iban = "SK3112000000198742637541";
    let seller = contact(company("A").await, "Office", iban).await;
    let other = contact(company("B").await, "Branch", "").await;
    let day = Cell::Temporal("2027-01-03".into());
    let order = f.insert(YEAR, "Zakazka", &[
        ("C.Zakazky", text("17")), ("C.Faktury", text("20270017")), ("Obj", text("PO-1")),
        ("Odberatel", link(buyer)), ("Dodavatel", link(seller)), ("Datum_dodania", day.clone()),
        ("Datum_vystavenia", day), ("Datum_splatnosti", Cell::Temporal("2027-01-20".into())),
    ]).await;
    let draft = async || {
        sqlx::query_scalar::<_, sqlx::types::Json<taken::Taken>>(
            "SELECT r.taken FROM table_connection_reviews r JOIN table_connections c ON c.id = r.connection_id
             WHERE c.name = 'Faktúra zo Zákazky' AND r.source_id = $1",
        ).bind(order).fetch_optional(&pool).await.unwrap().map(|row| row.0)
    };
    let original = draft().await.unwrap();
    let targets = &original.rows[0].targets;
    assert!(!targets.contains_key("buyer") && !targets.contains_key("seller"));
    let (invoice, account, posting) = (targets["invoice"], targets["account"], targets["posting"]);
    let expect = async |issuer: i64, buyer: i64, name: &str, bank: &str| {
        let header = get(&f, "einvoices", invoice).await.data;
        assert_eq!(header["Seller"], issuer.to_string());
        assert_eq!(header["Buyer"], buyer.to_string());
        assert_eq!(header["Seller name"], name);
        assert_eq!(header["Order reference"], "PO-1");
        assert_eq!(header["Currency code"], "EUR");
        assert_eq!(header["Due date"], "2027-01-20");
        assert_eq!(get(&f, "Fakturacia", posting).await.data["Dodavatel"], issuer.to_string());
        assert_eq!(get(&f, "einvoice_accounts", account).await.data["IBAN"], bank);
    };
    expect(seller, buyer, "A", iban).await;
    assert_eq!(get(&f, "einvoices", invoice).await.data["Issue date"], "2027-01-03");
    let chosen = Cell::Temporal("2027-01-05".into()).to_proto();
    edit(&f, "einvoices", invoice, &[("Issue date", chosen.clone().into())]).await.unwrap();
    assert!(edit(&f, "einvoices", invoice, &[("Due date", chosen.into())]).await.is_err());
    assert_eq!(get(&f, "Zakazka", order).await.data["Datum_vystavenia"], "2027-01-03");
    edit(&f, "Zakazka", order, &[("Datum_vystavenia", Cell::Temporal("2027-01-06".into()).to_proto().into())])
        .await.unwrap();
    let choose = async |column: &str, contact: i64| {
        let request = rows::PutTableDataRequest {
            profile_name: YEAR.into(), table_name: "Zakazka".into(), id: order,
            expected_revision: get(&f, "Zakazka", order).await.data["row_revision"].parse().unwrap(),
            data: HashMap::from([(column.into(), link(contact).to_proto().into())]),
        };
        let mut review = rows::OwnerMoveReview::default();
        for apply in [false, true] {
            let (_, preview) = tables_data::operations::owner_move::run(
                &f.api.db, &f.api.indexer, request.clone(), f.actor, "UTC", None, None, review, apply,
            ).await.unwrap();
            review = rows::OwnerMoveReview { preview_token: preview.preview_token, ..Default::default() };
        }
    };
    choose("Dodavatel", other).await;
    expect(other, buyer, "B", "").await;
    choose("Odberatel", first).await;
    choose("Dodavatel", seller).await;
    expect(seller, first, "A", iban).await;
    let orders = crate::catalog::shared::table_resolution::resolve_visible_table(&f.api.db, YEAR, "Zakazka")
        .await.unwrap().table_definition_id;
    for (table, id) in [("einvoices", invoice), ("einvoice_accounts", account)] {
        let links = version_edges(&f, YEAR, table, id, true).await;
        assert!(links.iter().any(|e| (e.table, e.row) == (orders, order) && e.main && e.incoming));
    }
    assert_eq!(get(&f, "einvoices", invoice).await.data["Issue date"], "2027-01-05");
    assert_eq!(get(&f, "Fakturacia", posting).await.data["Datum_vystavenia"], "2027-01-06");
    edit(&f, "Zakazka", order, &[("Datum_splatnosti", Cell::Empty.to_proto().into())]).await.unwrap();
    assert!(draft().await.is_none());
    assert!(version_edges(&f, YEAR, "einvoices", invoice, true).await.is_empty());
    for id in [seller, other, first, buyer] {
        assert!(!get(&f, "adresar", id).await.data["Kontakt"].is_empty());
    }
    let table = crate::catalog::shared::table_resolution::resolve_visible_table(&f.api.db, "global", "adresar").await.unwrap();
    assert_eq!(f.records(table.table_definition_id, 10).await.len(), 4);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP2 pointing to sklad_a_predaj2.kompress-profile.json"]
#[serial_test::serial]
async fn warehouse_versions_match_from_the_order_and_its_generated_global_invoice(pool: PgPool) {
    use crate::catalog::shared::table_resolution::resolve_visible_table;
    use crate::tables_data::operations::record_versions;
    use rows::tables_data_server::TablesData;
    use std::collections::BTreeSet;

    let f = fixture::warehouse(&pool).await;
    let contact = async |name: &str, iban: &str| {
        let company = sqlx::query_scalar(
            "INSERT INTO company_directory (schema_id, name, country_code)
             SELECT id, $1, 'SK' FROM schemas WHERE name = 'global' RETURNING id",
        ).bind(name).fetch_one(&pool).await.unwrap();
        let address = f.insert("global", "adresar", &[
            ("Firma", link(company)), ("Kontakt", text(name)), ("Ucet", text(iban)),
        ]).await;
        (company, address)
    };
    let (customer, buyer) = contact("Buyer", "").await;
    let (supplier, seller) = contact("Seller", "SK3112000000198742637541").await;
    let item = f.insert("global", "Sk_Osnova", &[("C.Tovaru", Cell::Integer(1)), ("Tovar", text("Pen"))]).await;
    let day = Cell::Temporal("2027-01-03".into());
    let card = f.insert(YEAR, "Skladova_karta", &[
        ("C.Tovaru", link(item)), ("C.Karty", text("A")), ("Dodavatel", link(seller)),
        ("DPH %", Cell::Decimal(dec!(23))), ("PC", money("10.00")), ("Sarza", text("B1")),
        ("Expiracia", Cell::Temporal("2028-01-01".into())), ("Balenie", text("10")),
    ]).await;
    f.insert(YEAR, "Prijem", &[
        ("Karta", link(card)), ("Datum", day.clone()), ("Pocet_MJ", Cell::Decimal(dec!(50))),
        ("Cena", money("4.00")),
    ]).await;
    let dispatch = async |number: &str, invoice: &str| {
        let order = f.insert(YEAR, "Zakazka", &[
            ("C.Zakazky", text(number)), ("C.Faktury", text(invoice)),
            ("Odberatel", link(buyer)), ("Dodavatel", link(seller)), ("Datum_dodania", day.clone()),
            ("Datum_vystavenia", day.clone()), ("Datum_splatnosti", Cell::Temporal("2027-01-20".into())),
        ]).await;
        f.insert(YEAR, "Tovar", &[
            ("C.Zakazky", link(order)), ("C.Karty", link(card)), ("PocetMJ", Cell::Decimal(dec!(2))),
        ]).await;
        f.insert(YEAR, "Preprava", &[("Zakazka", link(order)), ("Dopravca", link(seller))]).await;
        let result = f.api.press_button(request(f.actor, api::ButtonRequest {
            profile: YEAR.into(), connection: "Výdaj tovaru".into(), source: order,
            revision: get(&f, "Zakazka", order).await.data["row_revision"].parse().unwrap(),
        })).await.unwrap().into_inner();
        assert_eq!(result.outcome(), api::ButtonOutcome::Completed);
        order
    };
    let order = dispatch("17", "20270017").await;
    // Enumerate the actual outputs before adding another complete order
    // with the same parties, item and stock card. The receipt is out of scope.
    let mut expected = BTreeSet::from([
        ("Zakazka", order), ("Skladova_karta", card), ("Sk_Osnova", item),
        ("adresar", buyer), ("adresar", seller), ("company_directory", customer), ("company_directory", supplier),
    ]);
    for name in [
        "Tovar", "Fakturacia", "Vydaj", "DPH_zakazky", "DPH_polozka", "Preprava",
        "Evidencia_vydanych_faktur",
        "einvoices", "einvoice_accounts", "einvoice_lines", "einvoice_vat", "einvoice_line_properties",
    ] {
        let table = resolve_visible_table(&pool, YEAR, name).await.unwrap();
        let records = f.records(table.table_definition_id, 10).await;
        assert!(!records.is_empty(), "missing fixture output {name}");
        expected.extend(records.into_iter().map(|record| (name, record.id)));
    }
    let invoice = expected.iter().find(|(name, _)| *name == "einvoices").unwrap().1;
    let issued = expected.iter().find(|(name, _)| *name == "Evidencia_vydanych_faktur").unwrap().1;
    let draft = get(&f, "Zakazka", order).await.data;
    assert_eq!(draft["Vydana_faktura"], issued.to_string());
    assert_eq!(draft["Uhradena suma"], "0.00");
    assert_eq!(draft["Zostava"], "24.60");
    let balance = get(&f, "Evidencia_vydanych_faktur", issued).await.data;
    assert_eq!(balance["Faktura"], invoice.to_string());
    assert_eq!(balance["Cislo_faktury"], "20270017");
    assert_eq!(balance["Odberatel"], buyer.to_string());
    assert_eq!(balance["Nazov_odberatela"], "Buyer");
    assert_eq!(balance["Spolu"], "24.60");
    assert_eq!(balance["Zostava"], "24.60");
    assert_eq!(balance["Stav"], "draft");
    let payments = resolve_visible_table(&pool, YEAR, "Uhrady").await.unwrap();
    assert!(f.records(payments.table_definition_id, 10).await.is_empty());
    assert_ne!(order, dispatch("18", "20270018").await);
    assert_eq!(delete(&f, "Skladova_karta", card).await.unwrap_err().code(), Code::FailedPrecondition);

    let service = tables_data::grpc::TablesDataService {
        db_pool: f.api.db.clone(), indexer_tx: f.api.indexer.clone(),
    };
    for (table, id) in [("Zakazka", order), ("einvoices", invoice)] {
        record_versions::configure(&pool, rows::VersionHook {
            profile_name: YEAR.into(), table_name: table.into(), manual: true, ..Default::default()
        }, true).await.unwrap();
        let reviewed = get(&f, table, id).await;
        let saved = service.create_record_version(request(f.actor, rows::CreateRecordVersionRequest {
            profile_name: YEAR.into(), table_name: table.into(), id,
            expected_revision: reviewed.data["row_revision"].parse().unwrap(),
            version_review_token: reviewed.version_review_token,
            name: "Dispatched".into(), operation_id: uuid::Uuid::new_v4().to_string(),
        })).await.unwrap().into_inner();
        let graph = service.get_record_version(request(f.actor, rows::GetRecordVersionRequest {
            profile_name: YEAR.into(), table_name: table.into(), id, snapshot_id: saved.snapshot_id,
        })).await.unwrap().into_inner();
        let members = graph.members.iter().map(|m| (m.table_name.as_str(), m.row_id)).collect::<BTreeSet<_>>();
        assert_eq!(members, expected, "root {table}");
        let stock = graph.members.iter().find(|m| m.table_name == "Skladova_karta" && !m.baseline).unwrap();
        assert!(stock.postings.is_empty());
        assert!(stock.movements.iter().any(|m| m.column == "Pocet_MJ" && m.entry_id.is_some()));
        assert!(stock.movements.iter().all(|m| m.added.is_none() && m.subtracted.is_none()));
        assert!(graph.members.iter().any(|m| m.table_name == "Vydaj" && !m.postings.is_empty()));
    }
    let other = service.list_record_versions(request(f.actor, rows::GetTableDataRequest {
        profile_name: "global".into(), table_name: "einvoices".into(), id: invoice,
    })).await.unwrap().into_inner();
    assert!(other.versions.is_empty() && !other.manual);

    let header = resolve_visible_table(&pool, YEAR, "einvoices").await.unwrap();
    let mut tx = f.api.db.begin().await.unwrap();
    record_event(
        &mut tables_data::operations::row_batch::TransactionScope::Borrowed(&mut tx),
        header.table_definition_id, invoice,
        &mut crate::capabilities::contracts::RecordEvent::Sealed {
            pool: &pool, at: "2027-01-03T11:00:00Z".parse().unwrap(), by: SealedBy::Document,
        },
    ).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(get(&f, "Zakazka", order).await.data["Stav"], "fv");
    setup::tests::import(&f.api.db, OTHER, fixture::warehouse_year(), f.actor).await;
    f.insert(OTHER, "Uhrady", &[
        ("Vydana_faktura", link(issued)), ("Datum", Cell::Temporal("2028-01-04".into())), ("Suma", money("4.60")),
    ]).await;
    let balance = get(&f, "Evidencia_vydanych_faktur", issued).await.data;
    assert_eq!(balance["Uhradene"], "4.60");
    assert_eq!(balance["Zostava"], "20.00");
    assert_eq!(f.records(payments.table_definition_id, 10).await.len(), 1);
    let sealed = get(&f, "Zakazka", order).await.data;
    assert_eq!(sealed["Uhradena suma"], "4.60");
    assert_eq!(sealed["Zostava"], "20.00");
    assert_eq!(sealed["Spolu s DPH"], "24.60");
    assert!(edit(&f, "Zakazka", order, &[("Obsah", text("closed").to_proto().into())]).await.is_err());
    let last = f.insert(OTHER, "Uhrady", &[
        ("Vydana_faktura", link(issued)), ("Datum", Cell::Temporal("2028-01-05".into())), ("Suma", money("20.00")),
    ]).await;
    let paid = get(&f, "Zakazka", order).await.data;
    assert_eq!(paid["Uhradena suma"], "24.60");
    assert_eq!(paid["Zostava"], "0.00");
    assert_eq!(paid["row_revision"], sealed["row_revision"]);
    delete(&f, "Uhrady", last).await.unwrap();
    assert_eq!(get(&f, "Zakazka", order).await.data["Zostava"], "20.00");

    // The stocked card also owns its receipt, which alone prevents deletion.
    // Isolate the ordinary Tovar.C.Karty LOOKUP on a card without receipts.
    let empty = f.insert(YEAR, "Skladova_karta", &[
        ("C.Tovaru", link(item)), ("C.Karty", text("B")),
        ("DPH %", Cell::Decimal(dec!(23))), ("PC", money("10.00")),
    ]).await;
    let pending = f.insert(YEAR, "Zakazka", &[("C.Zakazky", text("19"))]).await;
    f.insert(YEAR, "Tovar", &[
        ("C.Zakazky", link(pending)), ("C.Karty", link(empty)), ("PocetMJ", Cell::Decimal(dec!(1))),
    ]).await;
    let blocked = delete(&f, "Skladova_karta", empty).await.unwrap_err();
    assert_eq!(blocked.code(), Code::FailedPrecondition);
    assert_eq!(blocked.metadata().get("kompress-message-key").unwrap(), "server-row-held-by-record");
    assert!(blocked.message().contains("Tovar"), "{blocked}");
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP2 pointing to sklad_a_predaj2.kompress-profile.json"]
#[serial_test::serial]
async fn warehouse_payments_follow_the_filled_invoice_links(pool: PgPool) {
    use crate::catalog::shared::table_resolution::resolve_visible_table;
    use rows::tables_data_server::TablesData;

    const ISSUED: &str = "Evidencia_vydanych_faktur";
    const RECEIVED: &str = "Evidencia_prijatych_faktur";
    const PAYMENTS: &str = "Uhrady";
    let f = fixture::warehouse(&pool).await;
    let contact = async |name: &str| {
        let company = sqlx::query_scalar(
            "INSERT INTO company_directory (schema_id, name, country_code)
             SELECT id, $1, 'SK' FROM schemas WHERE name = 'global' RETURNING id",
        ).bind(name).fetch_one(&pool).await.unwrap();
        f.insert("global", "adresar", &[("Firma", link(company)), ("Kontakt", text(name))]).await
    };
    let seller = contact("Seller").await;
    let buyer = contact("Buyer").await;
    let day = Cell::Temporal("2027-01-03".into());
    let due = Cell::Temporal("2027-01-20".into());
    let order = f.insert(YEAR, "Zakazka", &[
        ("C.Zakazky", text("17")), ("C.Faktury", text("20270017")),
        ("Odberatel", link(buyer)), ("Dodavatel", link(seller)), ("Datum_dodania", day.clone()),
        ("Datum_vystavenia", day.clone()), ("Datum_splatnosti", due.clone()),
    ]).await;
    let original = f.insert("global", "received_invoices", &[
        ("Specification ID", text("urn:specification")), ("Business process", text("urn:process")),
        ("Number", text("20270017")), ("Seller name", text("Supplier")), ("Type code", text("380")),
        ("Currency code", text("EUR")), ("Issue date", day.clone()), ("Due date", due.clone()),
        ("Tax inclusive total", money("123.00")), ("Prepaid amount", money("20.00")),
        ("Payable amount", money("103.00")),
    ]).await;
    let bill = f.insert(YEAR, "Prijata_faktura", &[
        ("C.Faktury", text("20270017")), ("eFaktura", link(original)), ("Dodavatel", link(buyer)),
    ]).await;
    let register = async |name: &str| {
        let table = resolve_visible_table(&pool, YEAR, name).await.unwrap();
        assert!(table.is_global);
        let rows = f.records(table.table_definition_id, 10).await;
        assert_eq!(rows.len(), 1);
        rows[0].id
    };
    // The order has no goods, so its invoice has no total and nothing remains to show.
    let payments = resolve_visible_table(&pool, YEAR, PAYMENTS).await.unwrap();
    assert!(payments.is_global);
    assert!(f.records(payments.table_definition_id, 10).await.is_empty());
    let issued = register(ISSUED).await;
    let received = register(RECEIVED).await;
    let details = get(&f, RECEIVED, received).await.data;
    assert_eq!(details["Faktura"], original.to_string());
    assert_eq!(details["Nazov_dodavatela"], "Supplier");
    assert_eq!(details["Dodavatel"], buyer.to_string());
    assert_eq!(details["Datum_splatnosti"], "2027-01-20");
    assert_eq!(details["Spolu"], "103.00");
    let balance = async |table: &str, id, paid: &str, remaining: &str| {
        let data = get(&f, table, id).await.data;
        assert_eq!(data["Uhradene"], paid);
        assert_eq!(data["Zostava"], remaining);
    };
    balance(RECEIVED, received, "0.00", "103.00").await;
    let outgoing = ("Vydana_faktura", link(issued));
    let incoming = ("Prijata_faktura", link(received));
    let payment = ("Suma", money("13.00"));
    let date = ("Datum", day);
    assert!(f.try_insert(YEAR, PAYMENTS, &[date.clone(), incoming.clone()]).await.is_err());
    let paid = f.insert(YEAR, PAYMENTS, &[date.clone(), incoming.clone(), payment]).await;
    assert_eq!(f.records(payments.table_definition_id, 10).await.len(), 1);
    balance(RECEIVED, received, "13.00", "90.00").await;
    balance(ISSUED, issued, "0.00", "").await;
    edit(&f, PAYMENTS, paid, &[(outgoing.0, outgoing.1.to_proto().into())]).await.unwrap();
    balance(ISSUED, issued, "13.00", "").await;
    balance(RECEIVED, received, "13.00", "90.00").await;
    edit(&f, PAYMENTS, paid, &[(outgoing.0, Cell::Empty.to_proto().into())]).await.unwrap();
    balance(ISSUED, issued, "0.00", "").await;
    balance(RECEIVED, received, "13.00", "90.00").await;
    assert!(delete(&f, "Prijata_faktura", bill).await.is_err());
    let refund = f.insert("global", PAYMENTS, &[date.clone(), incoming, ("Suma", money("-3.00"))]).await;
    balance(RECEIVED, received, "10.00", "93.00").await;
    delete(&f, PAYMENTS, refund).await.unwrap();
    balance(RECEIVED, received, "13.00", "90.00").await;
    let receipt = f.insert(YEAR, PAYMENTS, &[date, outgoing, ("Suma", money("5.00"))]).await;
    balance(ISSUED, issued, "5.00", "").await;
    balance(RECEIVED, received, "13.00", "90.00").await;
    assert!(edit(&f, "Zakazka", order, &[("Datum_splatnosti", Cell::Empty.to_proto().into())]).await.is_err());
    let unchanged = get(&f, "Zakazka", order).await.data;
    assert_eq!(unchanged["Vydana_faktura"], issued.to_string());
    assert_eq!(unchanged["Uhradena suma"], "5.00");
    delete(&f, PAYMENTS, receipt).await.unwrap();
    edit(&f, "Zakazka", order, &[("Datum_splatnosti", Cell::Empty.to_proto().into())]).await.unwrap();
    let issued_table = resolve_visible_table(&pool, YEAR, ISSUED).await.unwrap();
    assert!(f.records(issued_table.table_definition_id, 10).await.is_empty());
    let cancelled = get(&f, "Zakazka", order).await.data;
    for column in ["Vydana_faktura", "Uhradena suma", "Zostava"] {
        assert_eq!(cancelled[column], "");
    }
    edit(&f, "Zakazka", order, &[("Datum_splatnosti", due.to_proto().into())]).await.unwrap();
    let replacement = register(ISSUED).await;
    assert_ne!(replacement, issued);
    assert_eq!(get(&f, "Zakazka", order).await.data["Vydana_faktura"], replacement.to_string());
    assert_eq!(f.records(payments.table_definition_id, 10).await.len(), 1);
    balance(RECEIVED, received, "13.00", "90.00").await;

    // A row added by hand has no total. Move the payment to it from the year.
    let credit = f.insert("global", "received_invoices", &[
        ("Specification ID", text("urn:specification")), ("Business process", text("urn:process")),
        ("Number", text("381")), ("Seller name", text("Supplier")), ("Type code", text("381")),
        ("Currency code", text("EUR")), ("Issue date", Cell::Temporal("2027-01-03".into())),
        ("Tax inclusive total", money("12.30")), ("Payable amount", money("12.30")),
    ]).await;
    let other = f.insert(YEAR, RECEIVED, &[("Faktura", link(credit))]).await;
    assert_eq!(get(&f, RECEIVED, other).await.data["Spolu"], "");
    balance(RECEIVED, other, "0.00", "").await;
    let service = tables_data::grpc::TablesDataService {
        db_pool: f.api.db.clone(), indexer_tx: f.api.indexer.clone(),
    };
    let sources = service.list_ledger_sources(request(f.actor, rows::LedgerSourcesRequest {
        profile_name: YEAR.into(), table_name: RECEIVED.into(), id: received, offset: 0,
    })).await.unwrap().into_inner().rows;
    let mut correction = rows::LedgerCorrectionRequest {
        profile_name: YEAR.into(), table_name: RECEIVED.into(), id: received, destination_id: other,
        selections: sources.into_iter().filter_map(|row| row.source).collect(), ..Default::default()
    };
    correction.preview_token = service.preview_ledger_correction(request(f.actor, correction.clone()))
        .await.unwrap().into_inner().preview_token;
    service.apply_ledger_correction(request(f.actor, correction)).await.unwrap();
    balance(RECEIVED, received, "0.00", "103.00").await;
    balance(RECEIVED, other, "13.00", "").await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP2 pointing to sklad_a_predaj2.kompress-profile.json"]
#[serial_test::serial]
async fn warehouse_credit_notes_and_self_billing_do_not_create_supplier_debt(pool: PgPool) {
    use crate::catalog::shared::table_resolution::resolve_visible_table;

    let f = fixture::warehouse(&pool).await;
    for code in ["381", "389"] {
        let invoice = f.insert("global", "received_invoices", &[
            ("Specification ID", text("urn:specification")), ("Business process", text("urn:process")),
            ("Number", text(code)), ("Seller name", text("Supplier")), ("Type code", text(code)),
            ("Currency code", text("EUR")), ("Issue date", Cell::Temporal("2027-01-03".into())),
            ("Tax inclusive total", money("12.30")), ("Payable amount", money("12.30")),
        ]).await;
        f.insert(YEAR, "Prijata_faktura", &[("C.Faktury", text(code)), ("eFaktura", link(invoice))]).await;
    }
    for table in ["Evidencia_prijatych_faktur", "Uhrady"] {
        let target = resolve_visible_table(&pool, YEAR, table).await.unwrap();
        assert!(f.records(target.table_definition_id, 10).await.is_empty());
    }
}

fn issue_profile() -> (serde_json::Value, common::proto::kompress::document_data::IssueClosure) {
    use common::proto::kompress::document_data::IssueClosure;
    use serde_json::json;

    let rule = IssueClosure {
        state_column: "State".into(), when_state: "f".into(), posting_table: "decisions".into(),
        link_column: "Order".into(), posting_column: "Value".into(), final_state: "fs".into(),
    };
    let mut profile: serde_json::Value = serde_json::from_str(include_str!("issue.json")).unwrap();
    let mut settings = json!({"templates": [], "enabled_templates": [], "invoice_bindings": []});
    for name in ["Domestic", "Export", "Delivery"] {
        let source = format!("{name} {{{{number}}}}");
        let digest = crate::digest::sha256_hex(source.as_bytes());
        settings["templates"].as_array_mut().unwrap().push(json!({
            "name": name, "format": "plain_text", "input_table_name": "orders", "source_code": source,
            "source_sha256": digest, "renderer_version": common::text_template::VERSION
        }));
        settings["enabled_templates"].as_array_mut().unwrap().push(json!({
            "template_name": name, "template_source_sha256": digest, "input_table_name": "orders",
            "root_table": "orders", "issue_closure": rule
        }));
        if name == "Delivery" {
            settings["enabled_templates"].as_array_mut().unwrap().last_mut().unwrap()
                .as_object_mut().unwrap().remove("issue_closure");
        }
        settings["invoice_bindings"].as_array_mut().unwrap().push(json!({
            "template_name": name, "template_source_sha256": digest, "field_path": "number",
            "ordinal": 0, "table": "orders", "column": "Number", "source_global": false
        }));
    }
    profile["profile"]["documents"] = settings;
    (profile, rule)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn attached_text_keeps_its_closing_rule_and_reserves_the_final_state(pool: PgPool) {
    use crate::documents::{self, DocumentFormat, DocumentTemplateVersionInput, FinalizeDocumentInput};
    use common::proto::kompress::{document_data as docs, table_definition as td};
    use docs::document_data_service_server::DocumentDataService;

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let (mut profile, rule) = issue_profile();
    profile["modules"] = serde_json::json!(["documents"]);
    profile["profile"].as_object_mut().unwrap().remove("table_connections");
    profile["profile"]["documents"] = serde_json::json!({
        "templates": [], "enabled_templates": [], "invoice_bindings": []
    });
    setup::tests::import(&db, YEAR, profile.to_string(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let db = f.api.db.pool();
    let attach = async |source: &str| {
        let version = documents::register_document_template_version(db, DocumentTemplateVersionInput {
            template_name: "Paper".into(), input_table_name: "orders".into(),
            format: DocumentFormat::PlainText, source_code: source.into(),
            renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: Some(actor),
        }).await.unwrap();
        crate::table_definition::apply_invoice_template_table(&f.api.db, td::ApplyInvoiceTemplateTableRequest {
            profile_name: YEAR.into(), template_name: "Paper".into(), template_version_id: version.id,
            existing_tables: Some(docs::TextTemplateAttachment { root_table: "orders".into(), lists: vec![] }),
            ..Default::default()
        }).await.unwrap();
        version.id
    };
    let first = attach("Invoice {{ orders.Number }}").await;
    crate::table_definition::apply_invoice_template_table(&f.api.db, td::ApplyInvoiceTemplateTableRequest {
        profile_name: YEAR.into(), template_name: "Paper".into(), template_version_id: first,
        issue_closure: Some(rule.clone()), ..Default::default()
    }).await.unwrap();
    let updated = attach("Updated {{ orders.Number }}").await;
    let details = crate::table_definition::operations::get_profile_details(db,
        request(actor, td::GetProfileDetailsRequest { profile_name: YEAR.into() }),
    ).await.unwrap().into_inner();
    let decisions = details.tables.iter().find(|table| table.name == "decisions").unwrap();
    assert!(decisions.column_behaviors["Value"].posting_options.iter()
        .any(|choice| choice.state == "fs" && choice.reserved));
    let service = documents::grpc::DocumentDataServiceImpl { db_pool: f.api.db.clone() };
    crate::tables_data::operations::record_versions::configure(db, rows::VersionHook {
        profile_name: YEAR.into(), table_name: "orders".into(),
        script: r#"(when (changed-to? "State" "fs") (create-version "Complete"))"#.into(),
        ..Default::default()
    }, true).await.unwrap();
    let versions = async |id: i64| {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM record_versions WHERE name = 'Complete' AND row_id = $1",
        ).bind(id).fetch_one(db).await.unwrap()
    };
    for (number, state, after) in [("A", "f", "fs"), ("B", "k", "k")] {
        let id = f.insert(YEAR, "orders", &[("Number", text(number))]).await;
        let posting = f.insert(YEAR, "decisions", &[
            ("Order", link(id)), ("Value", text(state)), ("Day", Cell::Temporal("2027-01-03".into())),
        ]).await;
        assert!(edit(&f, "decisions", posting, &[("Value", text("fs").to_proto().into())]).await.is_err());
        assert!(documents::list_documents(db, YEAR, Some("Paper"), Some(YEAR), Some("orders"), Some(id), 2)
            .await.unwrap().is_empty());
        let draft = service.get_record_document(request(actor, docs::PrepareDocumentRequest {
            profile_name: YEAR.into(), template_name: "Paper".into(), expected_template_version_id: updated, record_id: id,
        })).await.unwrap().into_inner().document.unwrap();
        assert_eq!(draft.issue_closure, (state == "f").then(|| rule.clone()));
        assert_eq!(versions(id).await, 0);
        documents::finalize_document(db, FinalizeDocumentInput {
            profile_name: YEAR.into(), document_run_id: draft.document_id, expected_version_number: draft.version_number,
        }, actor, draft.issue_closure).await.unwrap();
        assert_eq!(get(&f, "orders", id).await.data["State"], after);
        if state == "k" {
            assert_eq!(versions(id).await, 0);
            // The copy is issued already. At "f" the same text comes back as a draft that closes the record.
            edit(&f, "decisions", posting, &[("Value", text("f").to_proto().into())]).await.unwrap();
            let closing = service.refresh_document_draft(request(actor, docs::RefreshDocumentDraftRequest {
                revision: Some(docs::DocumentRevisionRequest {
                    profile_name: YEAR.into(), document_id: draft.document_id, expected_version_number: draft.version_number,
                }),
                apply_template_version_id: None,
            })).await.unwrap().into_inner().document.unwrap();
            assert_eq!(closing.issue_closure.as_ref(), Some(&rule));
            documents::finalize_document(db, FinalizeDocumentInput {
                profile_name: YEAR.into(), document_run_id: closing.document_id, expected_version_number: closing.version_number,
            }, actor, closing.issue_closure).await.unwrap();
            assert_eq!(get(&f, "orders", id).await.data["State"], "fs");
        }
        assert_eq!(versions(id).await, 1);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn partial_export_includes_the_posting_table_for_issuing_a_document(pool: PgPool) {
    use common::proto::kompress::table_definition::ExportProfileBlueprintRequest;

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let (mut profile, _) = issue_profile();
    profile["modules"] = serde_json::json!(["documents"]);
    profile["profile"].as_object_mut().unwrap().remove("table_connections");
    setup::tests::import(&db, YEAR, profile.to_string(), writer.actor).await;

    let export = crate::table_definition::export_profile_blueprint(&db, ExportProfileBlueprintRequest {
        profile_name: YEAR.into(),
        table_names: vec!["orders".into()],
        ..Default::default()
    }).await.unwrap();
    let file: serde_json::Value = serde_json::from_str(&export.blueprint_json).unwrap();
    let tables = file["tables"].as_array().unwrap();
    assert!(tables.iter().any(|table| table["name"] == "decisions" && table["create"] != false));
    assert!(!tables.iter().any(|table| table["name"] == "payments"));
    setup::tests::import(&db, OTHER, export.blueprint_json, writer.actor).await;
    let rules = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM doc_issue_rules r JOIN active_templates a ON a.id = r.enabled_id
         JOIN schemas s ON s.id = a.schema_id WHERE s.name = $1",
    ).bind(OTHER).fetch_one(&db).await.unwrap();
    assert_eq!(rules, 2);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn document_rule_alone_reserves_the_final_state_and_skips_an_omitted_writer(pool: PgPool) {
    use common::proto::kompress::{document_data as docs, table_definition as td};
    use docs::document_data_service_server::DocumentDataService;

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let (mut profile, rule) = issue_profile();
    profile["modules"] = serde_json::json!(["documents"]);
    profile["profile"].as_object_mut().unwrap().remove("table_connections");
    setup::tests::import(&db, YEAR, profile.to_string(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let db = f.api.db.pool();
    let details = crate::table_definition::operations::get_profile_details(db,
        request(actor, td::GetProfileDetailsRequest { profile_name: YEAR.into() }),
    ).await.unwrap().into_inner();
    let decisions = details.tables.iter().find(|table| table.name == "decisions").unwrap();
    assert!(decisions.column_behaviors["Value"].posting_options.iter()
        .any(|choice| choice.state == "fs" && choice.reserved));
    let order = f.insert(YEAR, "orders", &[("Number", text("A"))]).await;
    let day = Cell::Temporal("2027-01-03".into());
    let refused = f.try_insert(YEAR, "decisions", &[
        ("Order", link(order)), ("Value", text("fs")), ("Day", day.clone()),
    ]).await.unwrap_err();
    assert!(refused.message().contains("decisions"), "{refused}");
    let posting = f.insert(YEAR, "decisions", &[
        ("Order", link(order)), ("Value", text("f")), ("Day", day),
    ]).await;
    assert!(edit(&f, "decisions", posting, &[("Value", text("fs").to_proto().into())]).await.is_err());
    let draft = crate::documents::list_documents(db, YEAR, Some("Domestic"), Some(YEAR), Some("orders"), Some(order), 2)
        .await.unwrap().pop().unwrap();
    let input = crate::documents::FinalizeDocumentInput {
        profile_name: YEAR.into(), document_run_id: draft.document_run_id, expected_version_number: draft.version_number,
    };
    crate::documents::finalize_document(db, input, actor, Some(rule)).await.unwrap();
    assert_eq!(get(&f, "orders", order).await.data["State"], "fs");

    let other = f.insert(YEAR, "orders", &[("Number", text("B"))]).await;
    let draft = crate::documents::list_documents(db, YEAR, Some("Domestic"), Some(YEAR), Some("orders"), Some(other), 2)
        .await.unwrap().pop().unwrap();
    delete(&f, "orders", other).await.unwrap();
    let service = crate::documents::grpc::DocumentDataServiceImpl { db_pool: f.api.db.clone() };
    let viewed = service.get_document_version(request(actor, docs::GetDocumentVersionRequest {
        profile_name: YEAR.into(), document_id: draft.document_run_id, version_number: draft.version_number,
    })).await.unwrap().into_inner().document.unwrap();
    assert!(viewed.issue_closure.is_none());

    crate::table_definition::operations::copy_profile(&f.api.db, td::CopyProfileRequest {
        source_profile_name: YEAR.into(), target_profile_name: OTHER.into(), table_names: vec!["orders".into()],
    }).await.unwrap();
    let versions = crate::documents::list_enabled_document_templates(db, OTHER).await.unwrap();
    assert_eq!(versions.len(), 3);
    let count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM doc_issue_rules r JOIN active_templates a ON a.id = r.enabled_id
         JOIN schemas s ON s.id = a.schema_id WHERE s.name = $1",
    ).bind(OTHER).fetch_one(db).await.unwrap();
    assert_eq!(count, 0);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_issued_copy_with_unchanged_fields_can_be_issued_to_close_the_record(pool: PgPool) {
    use crate::documents::{self, FinalizeDocumentInput, finalize_document, get_document_output};
    use common::proto::kompress::document_data::{self as docs, document_data_service_server::DocumentDataService};

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let (profile, rule) = issue_profile();
    setup::tests::import(&db, YEAR, profile.to_string(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let db = f.api.db.pool();
    let service = documents::grpc::DocumentDataServiceImpl { db_pool: f.api.db.clone() };
    let order = f.insert(YEAR, "orders", &[("Number", text("1508"))]).await;
    let posting = f.insert(YEAR, "decisions", &[
        ("Order", link(order)), ("Value", text("k")), ("Day", Cell::Temporal("2027-01-03".into())),
    ]).await;
    let draft = documents::list_documents(db, YEAR, Some("Domestic"), Some(YEAR), Some("orders"), Some(order), 2)
        .await.unwrap().pop().unwrap();
    let run = draft.document_run_id;
    let input = |expected_version_number| FinalizeDocumentInput {
        profile_name: YEAR.into(), document_run_id: run, expected_version_number,
    };
    let refresh = async || {
        let current = documents::get_latest_snapshot_for_run(db, YEAR, run).await.unwrap().unwrap();
        service.refresh_document_draft(request(actor, docs::RefreshDocumentDraftRequest {
            revision: Some(docs::DocumentRevisionRequest {
                profile_name: YEAR.into(), document_id: run,
                expected_version_number: current.history.last().unwrap().last_revision,
            }),
            apply_template_version_id: None,
        })).await.unwrap().into_inner().document.unwrap()
    };
    let state = async |value: &str| {
        edit(&f, "decisions", posting, &[("Value", text(value).to_proto().into())]).await.unwrap();
    };
    finalize_document(db, input(draft.version_number), actor, None).await.unwrap();
    let copy = get_document_output(db, YEAR, run, draft.version_number).await.unwrap();
    assert_eq!(refresh().await.version_number, draft.version_number);

    state("f").await;
    let closing = refresh().await;
    assert_eq!(closing.issue_closure.as_ref(), Some(&rule));
    assert_eq!(closing.document_version, 2);
    assert_eq!(refresh().await.version_number, closing.version_number);
    assert!(finalize_document(db, input(draft.version_number), actor, Some(rule.clone())).await.is_err());
    state("k").await;
    assert_eq!(refresh().await.version_number, draft.version_number);
    state("f").await;
    let fresh = refresh().await;
    assert!(fresh.version_number > closing.version_number);
    assert_eq!(fresh.issue_closure.as_ref(), Some(&rule));
    finalize_document(db, input(fresh.version_number), actor, fresh.issue_closure).await.unwrap();
    assert_eq!(get(&f, "orders", order).await.data["State"], "fs");
    assert_eq!(get_document_output(db, YEAR, run, draft.version_number).await.unwrap(), copy);
    assert_eq!(get_document_output(db, YEAR, run, fresh.version_number).await.unwrap().content, copy.content);
    assert_eq!(refresh().await.version_number, fresh.version_number);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn issuing_closes_only_the_reviewed_record_and_rolls_back_on_refusal(pool: PgPool) {
    use crate::documents::{DocumentState, FinalizeDocumentInput, finalize_document, list_documents};
    use crate::tables_data::{operations::row_batch::TransactionScope, row_locks};
    use common::proto::kompress::document_data::IssueClosure;

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let (profile, rule) = issue_profile();
    setup::tests::import(&db, YEAR, profile.to_string(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let db = f.api.db.pool();
    let order = async |number: &str, state: &str| {
        let id = f.insert(YEAR, "orders", &[("Number", text(number))]).await;
        let item = f.insert(YEAR, "goods", &[("Order", link(id)), ("Item", text("Old"))]).await;
        let posting = f.insert(YEAR, "decisions", &[
            ("Order", link(id)), ("Value", text(state)), ("Day", Cell::Temporal("2027-01-03".into())),
        ]).await;
        (id, item, posting)
    };
    let draft = async |id, name: &str| {
        let doc = list_documents(db, YEAR, Some(name), Some(YEAR), Some("orders"), Some(id), 2)
            .await.unwrap().pop().unwrap();
        assert_eq!(doc.state, DocumentState::Draft);
        FinalizeDocumentInput {
            profile_name: YEAR.into(), document_run_id: doc.document_run_id, expected_version_number: doc.version_number,
        }
    };
    let locked = async |id, item| {
        assert_eq!(get(&f, "orders", id).await.data["State"], "fs");
        // The refusal is the sentence stored with the lock, also for a row of the closed record.
        let closed = crate::i18n::text("server-record-closed");
        let refusal = edit(&f, "orders", id, &[("Note", text("New").to_proto().into())]).await.unwrap_err();
        assert_eq!(refusal.message(), closed);
        let refusal = edit(&f, "goods", item, &[("Item", text("New").to_proto().into())]).await.unwrap_err();
        assert_eq!(refusal.message(), crate::i18n::text_args(
            "server-owner-sealed", &[("table", "orders".into()), ("detail", closed)],
        ));
        assert!(delete(&f, "goods", item).await.is_err());
        f.insert(YEAR, "payments", &[("Order", link(id)), ("Amount", money("7.00"))]).await;
    };

    let versions = crate::documents::list_enabled_document_templates(db, YEAR).await.unwrap();
    let domestic = versions.iter().find(|t| t.template_name == "Domestic").unwrap();
    let configure = |value: Option<IssueClosure>| crate::table_definition::apply_invoice_template_table(
        &f.api.db,
        common::proto::kompress::table_definition::ApplyInvoiceTemplateTableRequest {
            profile_name: YEAR.into(), template_name: domestic.template_name.clone(),
            template_version_id: domestic.id, clear_issue_closure: value.is_none(), issue_closure: value,
            ..Default::default()
        },
    );
    let mut invalid = rule.clone();
    invalid.final_state = "k".into();
    assert!(configure(Some(invalid)).await.is_err());
    configure(None).await.unwrap();
    configure(Some(rule.clone())).await.unwrap();

    let (a, goods, posting) = order("A", "f").await;
    let (b, other_goods, other_posting) = order("B", "k").await;
    let paper = draft(a, "Domestic").await;
    let sibling = draft(a, "Export").await;
    let issue = |input| finalize_document(db, input, actor, Some(rule.clone()));
    assert!(edit(&f, "decisions", posting, &[("Value", text("fs").to_proto().into())]).await.is_err());
    assert!(finalize_document(db, paper.clone(), actor, None).await.is_err());

    // A concurrent save already holds the source and could be waiting for this document run.
    let mut saving = db.begin().await.unwrap();
    let root = crate::catalog::shared::table_resolution::resolve_visible_table(&mut *saving, YEAR, "orders")
        .await.unwrap().table_definition_id;
    let source = crate::catalog::shared::table_source::load(&mut *saving, root).await.unwrap();
    row_locks::lock_physical_row(&mut saving, &source, a).await.unwrap().unwrap();
    let refused = tokio::time::timeout(std::time::Duration::from_secs(5), issue(paper.clone()))
        .await.unwrap().unwrap_err();
    assert_eq!(crate::documents::status(refused).message(), crate::i18n::text("server-eaf7a715ee6a"));
    saving.rollback().await.unwrap();

    // Refuse the posting after output storage. The same reviewed draft must still be usable.
    let mut tx = db.begin().await.unwrap();
    let table = crate::catalog::shared::table_resolution::resolve_visible_table(&mut *tx, YEAR, "decisions")
        .await.unwrap().table_definition_id;
    let source = crate::catalog::shared::table_source::load(&mut *tx, table).await.unwrap();
    row_locks::acquire_row_lock(&mut tx, &source, source.schema_id, table, posting, row_locks::RowLockSpec {
        owner_module: "manual".into(), owner_ref: "freeze".into(), lock_level: row_locks::RowLockLevel::Frozen,
        locked_columns: vec![], locked_by: Some(actor), reason: "Review".into(),
    }).await.unwrap();
    tx.commit().await.unwrap();
    assert!(issue(paper.clone()).await.is_err());
    assert_eq!(get(&f, "orders", a).await.data["State"], "f");
    assert_eq!(get(&f, "decisions", posting).await.data["Value"], "f");
    assert!(crate::documents::get_document_output(db, YEAR, paper.document_run_id, paper.expected_version_number).await.is_err());
    assert_eq!(draft(a, "Domestic").await.expected_version_number, paper.expected_version_number);
    let mut tx = db.begin().await.unwrap();
    row_locks::release_row_lock(&mut tx, &source, source.schema_id, table, posting, "manual", "freeze", Some(actor)).await.unwrap();
    tx.commit().await.unwrap();

    let (left, right) = tokio::join!(issue(paper.clone()), issue(sibling.clone()));
    assert_ne!(left.is_ok(), right.is_ok(), "{left:?} {right:?}");
    locked(a, goods).await;
    let changed = Cell::Temporal("2030-01-01".into());
    let refusal = edit(&f, "decisions", posting, &[("Day", changed.to_proto().into())]).await.unwrap_err();
    assert_eq!(refusal.message(), crate::i18n::text("server-record-closed"));
    assert!(f.try_insert(YEAR, "goods", &[("Order", link(a)), ("Item", text("Late"))]).await.is_err());
    finalize_document(db, draft(a, "Delivery").await, actor, None).await.unwrap();
    for input in [paper, sibling] {
        let refusal = crate::documents::status(issue(input).await.unwrap_err());
        assert_eq!(refusal.message(), crate::i18n::text("server-document-closed"));
    }
    let copy = draft(b, "Domestic").await;
    finalize_document(db, copy, actor, None).await.unwrap();
    assert_eq!(get(&f, "orders", b).await.data["State"], "k");
    edit(&f, "orders", b, &[("Note", text("Still open").to_proto().into())]).await.unwrap();
    let (table, record) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT target_table, target_id FROM table_connection_reviews WHERE source_id = $1",
    ).bind(b).fetch_one(db).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    record_event(&mut TransactionScope::Borrowed(&mut tx), table, record,
        &mut crate::capabilities::contracts::RecordEvent::Sealed {
            pool: db, at: jiff::Timestamp::now(), by: SealedBy::Delivery, workspace: &mut None,
        },
    ).await.unwrap();
    tx.commit().await.unwrap();
    locked(b, other_goods).await;
    assert!(edit(&f, "decisions", other_posting, &[("Day", changed.to_proto().into())]).await.is_err());
    let before = get(&f, "orders", b).await.data;
    let decision = get(&f, "decisions", other_posting).await.data;
    for name in ["Export", "Delivery"] {
        finalize_document(db, draft(b, name).await, actor, None).await.unwrap();
    }
    assert_eq!(get(&f, "orders", b).await.data, before);
    assert_eq!(get(&f, "decisions", other_posting).await.data, decision);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn outgoing_dispatch(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), dispatch(pool))
        .await
        .unwrap();
}

async fn dispatch(pool: PgPool) {
    use tables_data::operations::post_table_data;

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let mut profile: serde_json::Value = serde_json::from_str(include_str!("dispatch.json")).unwrap();
    let connections = profile["profile"].as_object_mut().unwrap().remove("table_connections").unwrap();
    setup::tests::import(&db, YEAR, profile.to_string(), writer.actor).await;
    let mut orders: api::Connection = serde_json::from_value(connections[0].clone()).unwrap();
    orders.profile = YEAR.into();
    // Both connections can create dispatch lines. The unrelated one is visited first.
    let mut quotes = orders.clone();
    quotes.name = "Quotes".into();
    quotes.source.as_mut().unwrap().name = "quotes".into();
    quotes.conditions.clear();
    quotes.groups[0].targets[0].pairs.clear();
    quotes.groups[1].each.as_mut().unwrap().name = "Quote".into();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, quotes, "").await.unwrap();
    let orders = setup::put(&mut tx, orders, "").await.unwrap();
    tx.commit().await.unwrap();

    let clerk = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('clerk', 'guest', 'SK') RETURNING id")
        .fetch_one(&db).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('guest', $1, 'update')")
        .bind(crate::auth::rbac::table_object(YEAR, "order_lines")).execute(&db).await.unwrap();
    let actor = fixture::reviewer(&db).await;
    let (indexer, mut rx) = tokio::sync::mpsc::channel(64);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let card = f.insert(YEAR, "stock_cards", &[("Name", text("Paper"))]).await;
    let balance = async || get(&f, "stock_cards", card).await.data["Available"].clone();
    f.insert(YEAR, "receipts", &[("Card", link(card)), ("Quantity", Cell::Decimal(dec!(10)))]).await;
    let order = f.insert(YEAR, "orders", &[("Note", text("First")), ("Total", money("15.00"))]).await;
    let initial = get(&f, "orders", order).await.data;
    assert_eq!(initial["State"], "e");
    assert_eq!(initial["Stage"], initial["State"]);
    let add = async || f.insert(YEAR, "order_lines", &[
        ("Order", link(order)), ("Card", link(card)), ("Quantity", Cell::Decimal(dec!(3))),
    ]).await;
    let letter = f.insert(YEAR, "letters", &[
        ("Order", link(order)), ("Date", Cell::Temporal("2026-12-01".into())), ("State", text("k")),
    ]).await;
    let tracked = async || {
        sqlx::query_scalar::<_, sqlx::types::Json<taken::Taken>>(
            "SELECT taken FROM table_connection_reviews WHERE source_id = $1",
        ).bind(order).fetch_one(&f.api.db).await.unwrap().0
    };
    let header = tracked().await.rows[0].targets["dispatch"];
    let advance = async |value: Cell, expected: &str| {
        edit(&f, "orders", order, &[("Advance", value.to_proto().into())]).await.unwrap();
        assert_eq!(get(&f, "dispatches", header).await.data["Advance"], expected);
    };
    assert_eq!(get(&f, "dispatches", header).await.data["Advance"], "0.00");
    advance(money("2.00"), "2.00").await;
    advance(money("5.00"), "5.00").await;
    advance(Cell::Empty, "0.00").await;
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM table_row_value_overrides")
        .fetch_one(&f.api.db).await.unwrap(), 0);
    let number = async || get(&f, "dispatches", header).await.data["Number"].clone();
    assert_eq!(number().await, "1");
    edit(&f, "dispatches", header, &[("Number", text("17").to_proto().into())]).await.unwrap();
    edit(&f, "orders", order, &[("Note", text("Second").to_proto().into())]).await.unwrap();
    assert_eq!(number().await, "17");
    let source = orders.source.as_ref().unwrap();
    let refusal = taken::change_source(source);
    assert_eq!(delete(&f, "dispatches", header).await.unwrap_err().message(), refusal.message());

    edit(&f, "orders", order, &[("Number", text("23").to_proto().into())]).await.unwrap();
    assert_eq!(number().await, "23");
    let locked = edit(&f, "dispatches", header, &[("Number", text("24").to_proto().into())]).await.unwrap_err();
    assert_eq!(locked.message(), refusal.message());
    let revision = get(&f, "dispatches", header).await.data["row_revision"].parse().unwrap();
    let frozen = tables_data::operations::freeze_row(
        &f.api.db, YEAR, "dispatches", header, revision, Some(actor), "",
    ).await.unwrap();
    let error = edit(&f, "letters", letter, &[("State", text("s").to_proto().into())]).await.unwrap_err();
    assert!(error.message().contains("dispatches"), "{error}");
    tables_data::operations::unfreeze_row(
        &f.api.db, YEAR, "dispatches", header, frozen.row_revision, Some(actor), "",
    ).await.unwrap();
    let manual = async |header| {
        let fields = [("Dispatch", link(header)), ("Card", link(card)), ("Quantity", Cell::Decimal(dec!(1)))];
        post_table_data::post_table_data(&f.api.db, rows::PostTableDataRequest {
            profile_name: YEAR.into(),
            table_name: "dispatch_lines".into(),
            data: common::cell_input::value_writes(fields.into_iter().map(|(k, v)| (k.into(), v.to_proto()))),
        }, &f.api.indexer).await.unwrap_err()
    };
    assert_eq!(manual(header).await.message(), refusal.message());
    assert_eq!(balance().await, "10");

    let extra = add().await;
    assert_eq!(tracked().await.rows.len(), 2);
    assert_eq!(balance().await, "7");
    delete(&f, "order_lines", extra).await.unwrap();
    assert_eq!(tracked().await.rows.len(), 1);
    assert_eq!(balance().await, "10");

    let line = add().await;
    assert_eq!(balance().await, "7");
    let other = f.insert(YEAR, "stock_cards", &[("Name", text("Ink"))]).await;
    let receipt = f.insert(YEAR, "receipts", &[("Card", link(other)), ("Quantity", Cell::Decimal(dec!(8)))]).await;
    let direct = edit(&f, "receipts", receipt, &[("Card", link(card).to_proto().into())]).await.unwrap_err();
    assert_eq!(direct.message(), crate::i18n::text("server-review-required"));
    let movement = tracked().await.rows[1].targets["item"];
    // Neither a clerk without card access nor a missing actor can review a second time.
    for (actor, selected, name, paper, ink) in [(clerk, other, "Ink", "10", "5"), (uuid::Uuid::nil(), card, "Paper", "7", "8")] {
        let editor = Fixture { api: ReviewService { db: f.api.db.clone(), indexer: f.api.indexer.clone() }, actor };
        edit(&editor, "order_lines", line, &[("Card", link(selected).to_proto().into())]).await.unwrap();
        let changed = get(&f, "dispatch_lines", movement).await.data;
        assert_eq!(changed["Card"], selected.to_string());
        assert_eq!(changed["Item"], name);
        assert_eq!(balance().await, paper);
        assert_eq!(get(&f, "stock_cards", other).await.data["Available"], ink);
    }
    let vat = f.insert(YEAR, "vat", &[("Dispatch", link(header)), ("Rate", Cell::Decimal(dec!(23)))]).await;
    // The dispatch line follows the order line, so only the rows entered by hand can be deleted first.
    assert!(tracked().await.created.contains(&("item".into(), movement)));
    let discount = f.insert(YEAR, "discounts", &[("Dispatch", link(header)), ("VAT row", link(vat))]).await;
    assert_eq!(blockers(&f, "dispatches", header).await,
        BTreeMap::from([("discounts".to_owned(), vec![discount]), ("vat".to_owned(), vec![vat])]));
    edit(&f, "letters", letter, &[("State", text("s").to_proto().into())]).await.unwrap();
    for (name, row) in [("vat", vat), ("discounts", discount)] {
        let table = crate::catalog::shared::table_resolution::resolve_visible_table(&f.api.db, YEAR, name).await.unwrap();
        assert!(write::revision(&mut f.api.db.acquire().await.unwrap(), table.table_definition_id, row).await.unwrap().is_none());
    }
    assert_eq!(balance().await, "10");
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM table_connection_reviews")
        .fetch_one(&f.api.db).await.unwrap(), 0);
    edit(&f, "letters", letter, &[("State", text("k").to_proto().into())]).await.unwrap();
    assert_eq!(balance().await, "7");
    let header = tracked().await.rows[0].targets["dispatch"];
    let weigh = async |weight| {
        edit(&f, "order_lines", line, &[("Weight", Cell::Decimal(weight).to_proto().into())]).await
    };
    weigh(dec!(2)).await.unwrap();
    assert_eq!(get(&f, "dispatches", header).await.data["Weight"], "2");
    let revision = get(&f, "dispatches", header).await.data["row_revision"].parse().unwrap();
    let frozen = tables_data::operations::freeze_row(
        &f.api.db, YEAR, "dispatches", header, revision, Some(actor), "",
    ).await.unwrap();
    let error = weigh(dec!(4)).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-connect-locked");
    assert_eq!(get(&f, "orders", order).await.data["Weight"], "2");
    tables_data::operations::unfreeze_row(
        &f.api.db, YEAR, "dispatches", header, frozen.row_revision, Some(actor), "",
    ).await.unwrap();
    delete(&f, "letters", letter).await.unwrap();
    assert_eq!(balance().await, "10");

    // Quotes supply no header columns, so their dispatch has no column lock.
    let quote = f.insert(YEAR, "quotes", &[("Number", text("Q"))]).await;
    let header = sqlx::query_scalar("SELECT target_id FROM table_connection_reviews WHERE source_id = $1")
        .bind(quote).fetch_one(&f.api.db).await.unwrap();
    assert_eq!(manual(header).await.metadata().get("kompress-message-key").unwrap(), "server-row-lock-source");
    assert_eq!(balance().await, "10");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn outgoing_parcels(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), parcels(pool)).await.unwrap();
}

async fn parcels(pool: PgPool) {
    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let profile = include_str!("parcels.json");
    setup::tests::import(&db, YEAR, profile.into(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let card = f.insert(YEAR, "cards", &[("Name", text("Ink"))]).await;
    let order = f.insert(YEAR, "orders", &[("Customer", text("A"))]).await;
    let loose = f.insert(YEAR, "parcels", &[("Card", link(card))]).await;
    let data = get(&f, "parcels", loose).await.data;
    assert!(data.get("Letter").is_none_or(String::is_empty));
    assert!(data.get("Shown").is_none_or(String::is_empty));
    let parcel = async |quantity| f.insert(YEAR, "parcels", &[
        ("Order", link(order)), ("Card", link(card)), ("Quantity", Cell::Decimal(quantity)),
    ]).await;
    let parcels = [parcel(dec!(4)).await, parcel(dec!(2)).await];
    assert_eq!(get(&f, "parcels", parcels[0]).await.data["Shown"], "e");
    let manual = f.insert(YEAR, "packing", &[("Parcel", link(parcels[0])), ("Customer", text("Manual"))]).await;
    let letter = f.insert(YEAR, "letters", &[
        ("Order", link(order)), ("Date", Cell::Temporal("2026-12-01".into())), ("State", text("k")),
    ]).await;
    let target = async |connection: &str, source: i64| {
        sqlx::query_scalar::<_, i64>(
            "SELECT r.target_id FROM table_connection_reviews r JOIN table_connections c ON c.id = r.connection_id
             WHERE c.name = $1 AND r.source_id = $2",
        ).bind(connection).bind(source).fetch_optional(&f.api.db).await.unwrap()
    };
    let issued = async |customer: &str| {
        assert_eq!(get(&f, "cards", card).await.data["Issued"], "6");
        for parcel in parcels {
            let issue = target("Issues", parcel).await.unwrap();
            let label = target("Labels", issue).await.unwrap();
            let data = get(&f, "issues", issue).await.data;
            assert_eq!(data["Customer"], customer);
            let packing = data["Packing"].parse().unwrap();
            assert_eq!(packing == manual, parcel == parcels[0]);
            assert_eq!(get(&f, "packing", packing).await.data["Customer"], if packing == manual { "Manual" } else { customer });
            assert_eq!(get(&f, "labels", label).await.data["Customer"], customer);
        }
    };
    issued("A").await;
    edit(&f, "orders", order, &[("Customer", text("B").to_proto().into())]).await.unwrap();
    issued("B").await;
    let state = async |value: &str| {
        edit(&f, "letters", letter, &[("State", text(value).to_proto().into())]).await
    };
    state("s").await.unwrap();
    assert_eq!(get(&f, "cards", card).await.data["Issued"], "0");
    assert_eq!(get(&f, "packing", manual).await.data["Customer"], "Manual");
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM table_connection_reviews")
        .fetch_one(&f.api.db).await.unwrap(), 0);
    state("k").await.unwrap();
    issued("B").await;

    // Close the chain with a connection that would keep creating new rows.
    state("s").await.unwrap();
    let mut profile: serde_json::Value = serde_json::from_str(profile).unwrap();
    let mut reverse: api::Connection = serde_json::from_value(profile["profile"]["table_connections"][1].take()).unwrap();
    reverse.name = "Back".into();
    reverse.profile = YEAR.into();
    reverse.source.as_mut().unwrap().name = "labels".into();
    let target = &mut reverse.groups[0].targets[0];
    target.table.as_mut().unwrap().name = "issues".into();
    let Some(api::value::Kind::Source(column)) = &mut target.pairs[0].value.as_mut().unwrap().kind else { panic!() };
    column.table.as_mut().unwrap().name = "labels".into();
    let mut tx = f.api.db.begin().await.unwrap();
    setup::put(&mut tx, reverse, "").await.unwrap();
    tx.commit().await.unwrap();
    let error = state("k").await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-connect-cycle");
    assert_eq!(get(&f, "cards", card).await.data["Issued"], "0");
    assert_eq!(get(&f, "orders", order).await.data["State"], "s");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn child_seller_follows_the_same_draft_until_issue(pool: PgPool) {
    use tables_data::operations::{owner_move, row_batch::TransactionScope};

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    setup::tests::import(&db, YEAR, include_str!("seller.json").into(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let party = async |name: &str, city: &str| {
        let company = f.insert("global", "companies", &[("Name", text(name)), ("City", text(city))]).await;
        let address = f.insert("global", "adresar", &[("Firma", link(company))]).await;
        (company, address)
    };
    let (_, buyer) = party("Customer", "Bratislava").await;
    let (first, a) = party("A", "Nitra").await;
    let (second, b) = party("B", "Trnava").await;
    let (third, c) = party("C", "Prešov").await;
    let iban_a = "SK3112000000198742637541";
    let iban_b = "DE89370400440532013000";
    let seller_b = f.insert("global", "einvoice_adresar", &[("Firma", link(second)), ("Ucet", text(iban_b))]).await;
    let tracked = async |order: i64, name: &str| {
        let (table, sqlx::types::Json(taken)) = sqlx::query_as::<_, (i64, sqlx::types::Json<taken::Taken>)>(
            "SELECT r.target_table, r.taken FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id WHERE c.name = $1 AND r.source_id = $2",
        ).bind(name).bind(order).fetch_one(&f.api.db).await.unwrap();
        (table, taken)
    };
    let choose = async |posting: i64, address: i64| -> Result<()> {
        let request = rows::PutTableDataRequest {
            profile_name: YEAR.into(), table_name: "Fakturacia".into(), id: posting,
            expected_revision: get(&f, "Fakturacia", posting).await.data["row_revision"].parse().unwrap(),
            data: HashMap::from([("Dodavatel".into(), link(address).to_proto().into())]),
        };
        let mut review = rows::OwnerMoveReview::default();
        for apply in [false, true] {
            let (_, preview) = owner_move::run(
                &f.api.db, &f.api.indexer, request.clone(), actor, "UTC", None, None, review, apply,
            ).await?;
            review = rows::OwnerMoveReview { preview_token: preview.preview_token, ..Default::default() };
        }
        Ok(())
    };
    let complete = async |number: &str| {
        let order = f.insert(YEAR, "Zakazka", &[("Number", text(number)), ("Odberatel", link(buyer))]).await;
        let posting = tracked(order, "Dates").await.1.rows[0].targets["entry"];
        choose(posting, a).await.unwrap();
        let due = Cell::Temporal("2027-01-03".into());
        edit(&f, "Zakazka", order, &[("Datum_splatnosti", due.to_proto().into())]).await.unwrap();
        assert_eq!(get(&f, "Zakazka", order).await.data["Stav"], "k");
        (order, posting)
    };
    let (order, posting) = complete("01").await;
    let (table, draft) = tracked(order, "Drafts").await;
    let targets = &draft.rows[0].targets;
    let invoice = targets["invoice"];
    let account = targets["account"];
    let seller_a = targets["seller"];
    assert!(draft.created.contains(&("seller".into(), seller_a)));
    edit_in(&f, "global", "einvoice_adresar", seller_a, &[("Ucet", text(iban_a).to_proto().into())]).await.unwrap();
    let (other, other_posting) = complete("02").await;
    let shared = tracked(other, "Drafts").await.1;
    assert_eq!(shared.rows[0].targets["seller"], seller_a);
    let other_invoice = shared.rows[0].targets["invoice"];
    edit(&f, "einvoices", invoice, &[("Note", text("Keep").to_proto().into())]).await.unwrap();

    let expect = async |seller: i64, name: &str, city: &str, iban: &str| {
        let current = tracked(order, "Drafts").await.1;
        let line = &current.rows[0].targets;
        assert_eq!((line["invoice"], line["account"], line["seller"]), (invoice, account, seller));
        let header = get(&f, "einvoices", invoice).await.data;
        assert_eq!(header["Seller"], seller.to_string());
        assert_eq!(header["Seller name"], name);
        assert_eq!(header["Seller city"], city);
        assert_eq!(header["Buyer"], targets["buyer"].to_string());
        assert_eq!(header["Note"], "Keep");
        let payment = get(&f, "einvoice_accounts", account).await.data;
        assert_eq!(payment.get("IBAN").map(String::as_str).unwrap_or_default(), iban);
        assert_eq!(get(&f, "einvoice_adresar", seller_a).await.data["Firma"], first.to_string());
        assert_eq!(get(&f, "einvoice_adresar", seller_b).await.data["Firma"], second.to_string());
        assert_eq!(get(&f, "einvoices", other_invoice).await.data["Seller"], seller_a.to_string());
    };
    choose(posting, b).await.unwrap();
    expect(seller_b, "B", "Trnava", iban_b).await;
    edit(&f, "einvoice_accounts", account, &[("IBAN", text("manual").to_proto().into())]).await.unwrap();
    edit(&f, "Zakazka", order, &[("Number", text("01a").to_proto().into())]).await.unwrap();
    expect(seller_b, "B", "Trnava", "manual").await;
    choose(posting, a).await.unwrap();
    expect(seller_a, "A", "Nitra", iban_a).await;
    choose(posting, c).await.unwrap();
    let seller_c = tracked(order, "Drafts").await.1.rows[0].targets["seller"];
    assert_eq!(get(&f, "einvoice_adresar", seller_c).await.data["Firma"], third.to_string());
    expect(seller_c, "C", "Prešov", "").await;
    choose(posting, b).await.unwrap();
    expect(seller_b, "B", "Trnava", iban_b).await;

    for (source, entry, id, by, state) in [
        (order, posting, invoice, SealedBy::Document, "fv"),
        (other, other_posting, other_invoice, SealedBy::Delivery, "fs"),
    ] {
        let mut tx = f.api.db.begin().await.unwrap();
        record_event(&mut TransactionScope::Borrowed(&mut tx), table, id,
            &mut crate::capabilities::contracts::RecordEvent::Sealed {
                pool: f.api.db.pool(), at: jiff::Timestamp::now(), by, workspace: &mut None,
            }).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(get(&f, "Zakazka", source).await.data["Stav"], state);
        assert_eq!(get(&f, "Fakturacia", entry).await.data["Stav"], state);
        assert!(tracked(source, "Drafts").await.1.sealed);
        assert_eq!(choose(entry, c).await.unwrap_err().code(), Code::FailedPrecondition);
    }
    assert_eq!(get(&f, "Fakturacia", posting).await.data["Dodavatel"], b.to_string());
    expect(seller_b, "B", "Trnava", iban_b).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn followed_dates_and_named_exceptions(pool: PgPool) {
    use common::proto::kompress::table_definition as td;

    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    crate::capabilities::runtime::configuration::set_configuration(
        &db,
        td::SetModuleConfigurationRequest {
            scope: Some(td::ModuleScope {
                target: Some(td::module_scope::Target::ProfileName("global".into())),
            }),
            enabled_modules: vec![common::company_registry::DIRECTORY_MODULE.into()],
            ..Default::default()
        },
    ).await.unwrap();
    setup::tests::import(&db, YEAR, include_str!("dates.json").into(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(256);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let flag = "Prijima eFakturu";
    let customer = async |name: &str, country: &str, number: &str| {
        let company = f.insert("global", "company_directory", &[
            ("name", text(name)), ("country_code", text(country)), ("registration_number", text(number)),
        ]).await;
        let address = f.insert("global", "adresar", &[("Firma", link(company))]).await;
        (company, address)
    };
    let (company, buyer) = customer("Slovenská firma", "SK", "00123456").await;
    let (foreign, czech) = customer("Česká firma", "CZ", "12345678").await;
    let (_, person) = customer("Súkromná osoba", "SK", "").await;
    assert_eq!(get(&f, "adresar", buyer).await.data[flag], "true");
    assert_eq!(get(&f, "adresar", czech).await.data[flag], "false");
    assert_eq!(get(&f, "adresar", person).await.data[flag], "false");
    let order = f.insert(YEAR, "Zakazka", &[("C.Zakazky", text("10")), ("Odberatel", link(buyer))]).await;
    let tracked = async |name: &str| {
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT r.target_table, r.target_id FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id WHERE c.name = $1 AND r.source_id = $2",
        ).bind(name).bind(order).fetch_optional(&f.api.db).await.unwrap()
    };
    let (_, posting) = tracked("Stav podľa dátumov").await.unwrap();
    let without_buyer = f.insert(YEAR, "Zakazka", &[
        ("C.Zakazky", text("11")), ("C.Faktury", text("23")),
        ("Datum_dodania", Cell::Temporal("2027-01-03".into())),
        ("Datum_vystavenia", Cell::Temporal("2027-01-03".into())),
        ("Datum_splatnosti", Cell::Temporal("2027-01-10".into())),
    ]).await;
    assert_eq!(get(&f, "Zakazka", without_buyer).await.data["Stav"], "k");
    let empty_posting = sqlx::query_scalar::<_, i64>(
        "SELECT r.target_id FROM table_connection_reviews r JOIN table_connections c ON c.id = r.connection_id
         WHERE c.name = $1 AND r.source_id = $2",
    ).bind("Stav podľa dátumov").bind(without_buyer).fetch_one(&f.api.db).await.unwrap();
    assert!(edit(&f, "Fakturacia", empty_posting, &[(flag, Cell::Boolean(false).to_proto().into())]).await.is_err());
    let state = async |expected: &str| {
        assert_eq!(get(&f, "Zakazka", order).await.data["Stav"], expected);
        assert_eq!(tracked("Drafts").await.is_some(), matches!(expected, "k" | "fs"));
    };
    let day = Cell::Temporal("2031-06-02".into());
    let set = async |key: &str, value: Cell| {
        edit(&f, "Zakazka", order, &[(key, value.to_proto().into())]).await
    };
    let choose = async |value: &str| {
        edit(&f, "Fakturacia", posting, &[("Stav", CellWrite::manual(text(value).to_proto()))]).await
    };
    state("e").await;
    let dates = ["Datum_potvrdenia", "Datum_dodania", "Datum_vystavenia", "Datum_splatnosti"];
    for field in dates.into_iter().chain(["C.Faktury"]) {
        let value = if field == "C.Faktury" { text("22") } else { day.clone() };
        assert!(edit(&f, "Fakturacia", posting, &[(field, value.to_proto().into())]).await.is_err());
    }
    assert!(choose("s").await.is_err());
    assert!(choose("Odoslané").await.is_err());
    assert!(choose("Fakturovať bez eFaktúry").await.unwrap_err().message().contains(dates[1]));
    for (field, expected) in dates.into_iter().zip(["p", "v", "v"]) {
        set(field, day.clone()).await.unwrap();
        state(expected).await;
    }
    assert!(set(dates[3], day.clone()).await.unwrap_err().message().contains("C.Faktury"));
    state("v").await;
    set("C.Faktury", text("   ")).await.unwrap();
    assert!(set(dates[3], day.clone()).await.unwrap_err().message().contains("C.Faktury"));
    state("v").await;
    set("C.Faktury", text("22")).await.unwrap();
    set(dates[3], day.clone()).await.unwrap();
    state("k").await;
    // The address keeps the company as it was picked. A later change in the directory moves nothing.
    let (changed, kept) = customer("Zmenená firma", "SK", "87654321").await;
    for (field, value) in [("registration_number", "   "), ("country_code", "CZ")] {
        edit_in(&f, "global", "company_directory", changed, &[(field, text(value).to_proto().into())]).await.unwrap();
        assert_eq!(get(&f, "adresar", kept).await.data[flag], "true");
    }
    // Another customer brings other copied values, so the person sees and confirms them first.
    assert_eq!(set("Odberatel", link(czech)).await.unwrap_err().message(), crate::i18n::text("server-review-required"));
    let pick = async |address: i64| {
        let request = rows::PutTableDataRequest {
            profile_name: YEAR.into(),
            table_name: "Zakazka".into(),
            id: order,
            expected_revision: get(&f, "Zakazka", order).await.data["row_revision"].parse().unwrap(),
            data: HashMap::from([("Odberatel".into(), link(address).to_proto().into())]),
        };
        let review = async |token: String| {
            let apply = !token.is_empty();
            tables_data::operations::owner_move::run(
                &f.api.db, &f.api.indexer, request.clone(), actor, "UTC", None, None,
                rows::OwnerMoveReview { preview_token: token, ..Default::default() }, apply,
            ).await.unwrap().1.preview_token
        };
        let seen = review(String::new()).await;
        review(seen).await;
    };
    for (address, expected) in [(czech, "f"), (buyer, "k"), (person, "f")] {
        pick(address).await;
        state(expected).await;
    }
    // A foreign company with a Slovak establishment can be corrected explicitly.
    edit(&f, "adresar", czech, &[(flag, CellWrite::manual(Cell::Boolean(true).to_proto()))]).await.unwrap();
    pick(czech).await;
    state("k").await;
    edit(&f, "adresar", czech, &[(flag, CellWrite::automatic())]).await.unwrap();
    assert_eq!(get(&f, "adresar", czech).await.data[flag], "false");
    state("k").await;
    // The fixture permits a temporarily empty link to exercise both missing inputs.
    for (value, expected) in [(link(company), "true"), (Cell::Empty, "false"), (link(foreign), "false")] {
        edit(&f, "adresar", czech, &[("Firma", value.to_proto().into())]).await.unwrap();
        assert_eq!(get(&f, "adresar", czech).await.data[flag], expected);
    }
    pick(person).await;
    state("f").await;
    edit(&f, "adresar", buyer, &[(flag, CellWrite::manual(Cell::Empty.to_proto()))]).await.unwrap();
    pick(buyer).await;
    state("k").await;
    assert!(edit(&f, "Fakturacia", posting, &[(flag, Cell::Boolean(false).to_proto().into())]).await.is_err());
    edit(&f, "Zakazka", order, &[(flag, CellWrite::manual(Cell::Boolean(false).to_proto()))]).await.unwrap();
    state("f").await;
    assert!(set("C.Faktury", Cell::Empty).await.is_err());
    assert!(set("C.Faktury", text("   ")).await.is_err());
    choose("Zrušiť").await.unwrap();
    assert_eq!(get(&f, "Fakturacia", posting).await.data["Stav"], "Zrušiť");
    set(dates[3], Cell::Empty).await.unwrap();
    state("s").await;
    edit(&f, "Fakturacia", posting, &[("Stav", CellWrite::automatic())]).await.unwrap();
    state("v").await;
    for (field, expected) in dates[..3].iter().rev().zip(["v", "p", "e"]) {
        set(field, Cell::Empty).await.unwrap();
        state(expected).await;
        assert!(edit(&f, "Fakturacia", posting, &[(*field, day.to_proto().into())]).await.is_err());
    }
    let mut all = dates.map(|key| (key, CellWrite::from(day.to_proto()))).to_vec();
    all.push((flag, CellWrite::manual(Cell::Boolean(true).to_proto())));
    edit(&f, "Zakazka", order, &all).await.unwrap();
    state("k").await;
    // The pending delivery owns a frozen destination until the provider answers.
    let (table, draft) = tracked("Drafts").await.unwrap();
    let mut tx = f.api.db.begin().await.unwrap();
    let source = crate::catalog::shared::table_source::load(&mut *tx, table).await.unwrap();
    use crate::tables_data::row_locks;
    row_locks::acquire_row_lock(&mut tx, &source, source.schema_id, table, draft, row_locks::RowLockSpec {
        owner_module: einvoicing::ID.into(), owner_ref: "pending".into(),
        lock_level: row_locks::RowLockLevel::Frozen, locked_columns: vec![], locked_by: Some(actor),
        reason: "Sending".into(),
    }).await.unwrap();
    tx.commit().await.unwrap();
    for field in &dates[1..] {
        assert!(set(field, Cell::Empty).await.is_err());
    }
    assert!(choose("Zrušiť").await.is_err());
    state("k").await;
    let mut tx = f.api.db.begin().await.unwrap();
    row_locks::release_row_lock(&mut tx, &source, source.schema_id, table, draft, einvoicing::ID, "pending", Some(actor)).await.unwrap();
    tx.commit().await.unwrap();
    let (_, debt) = tracked("Debts").await.unwrap();
    let payment = f.insert(YEAR, "payments", &[("Debt", link(debt))]).await;
    let refused = set(dates[3], Cell::Empty).await.unwrap_err();
    assert!(refused.message().contains("payments") && refused.message().contains(&payment.to_string()), "{refused}");
    state("k").await;
    let (table, draft) = tracked("Drafts").await.unwrap();
    let mut tx = f.api.db.begin().await.unwrap();
    record_event(&mut tables_data::operations::row_batch::TransactionScope::Borrowed(&mut tx),
        table, draft, &mut crate::capabilities::contracts::RecordEvent::Sealed {
        pool: f.api.db.pool(), at: jiff::Timestamp::now(), by: SealedBy::Delivery, workspace: &mut None,
    }).await.unwrap();
    tx.commit().await.unwrap();
    state("fs").await;
    assert_eq!(get(&f, "Fakturacia", posting).await.data["Stav"], "Odoslané");
    assert!(edit(&f, "Fakturacia", posting, &[("Datum", day.to_proto().into())]).await.is_err());

    use crate::auth::rbac;
    let db = &f.api.db;
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND object = 'data:*'")
        .execute(db).await.unwrap();
    for table in ["Zakazka", "debts"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read') ON CONFLICT DO NOTHING")
            .bind(rbac::table_object(YEAR, table)).execute(db).await.unwrap();
    }
    rbac::reload(db).await.unwrap();
    let details = crate::table_definition::operations::get_profile_details(db,
        request(actor, common::proto::kompress::table_definition::GetProfileDetailsRequest { profile_name: YEAR.into() }),
    ).await.unwrap().into_inner();
    assert!(!details.tables.iter().any(|table| table.name == "Fakturacia"));
    let orders = details.tables.iter().find(|table| table.name == "Zakazka").unwrap();
    assert_eq!(orders.column_behaviors["Stav"].enum_labels["s"], "Zrušiť");
    assert_eq!(orders.column_behaviors["Stav"].enum_labels["fs"], "Odoslané");
    // A looked up state has the same names, as long as the person can see where it comes from.
    let looked_up = |details: &td::GetProfileDetailsResponse| {
        let table = details.tables.iter().find(|table| table.name == "debts").unwrap();
        table.column_behaviors["Stav"].enum_labels.clone()
    };
    assert_eq!(looked_up(&details), orders.column_behaviors["Stav"].enum_labels);

    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND object = $1")
        .bind(rbac::table_object(YEAR, "Zakazka")).execute(db).await.unwrap();
    for action in ["read", "update"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2) ON CONFLICT DO NOTHING")
            .bind(rbac::table_object(YEAR, "Fakturacia")).bind(action).execute(db).await.unwrap();
    }
    rbac::reload(db).await.unwrap();
    let details = crate::table_definition::operations::get_profile_details(db,
        request(actor, td::GetProfileDetailsRequest { profile_name: YEAR.into() }),
    ).await.unwrap().into_inner();
    assert!(!details.tables.iter().any(|table| table.name == "Zakazka"));
    assert!(looked_up(&details).is_empty());
    let writer = details.tables.iter().find(|table| table.name == "Fakturacia").unwrap();
    let options = &writer.column_behaviors["Stav"].posting_options;
    assert_eq!(options.len(), 1);
    assert!(options[0].reserved && options[0].value == "Odoslané");
    assert!(writer.columns.iter().find(|column| column.name == "Stav").unwrap().ledger_postings.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn following_source_links_only_accept_their_own_generated_row(pool: PgPool) {
    use serde_json::json;

    let f = Fixture::new(pool).await;
    let rule: api::Connection = serde_json::from_value(json!({
        "name": "Labels", "profile": YEAR, "source": {"name": "review_cards"}, "follow": true,
        "groups": [{"key": "header", "main": "item", "targets": [{
            "key": "item", "table": {"name": "review_items"}, "can_create": true,
            "source_link": {"column": {"name": "Item"}},
            "pairs": [{"column": {"name": "Label"}, "value": {"kind": {"Source": {
                "table": {"name": "review_cards"}, "name": "Number"
            }}}}]
        }]}]
    })).unwrap();
    let mut wrong = rule.clone();
    wrong.groups[0].targets[0].source_link.as_mut().unwrap().column.as_mut().unwrap().name = "Firm".into();
    assert_eq!(nested::save(&f, wrong).await.unwrap_err().code(), Code::InvalidArgument);
    let mut reviewed = rule.clone();
    reviewed.follow = false;
    assert_eq!(nested::save(&f, reviewed).await.unwrap_err().code(), Code::InvalidArgument);
    let saved = nested::save(&f, rule.clone()).await.unwrap();
    let mut second = rule;
    second.name = "Other labels".into();
    assert_eq!(nested::save(&f, second).await.unwrap_err().code(), Code::InvalidArgument);

    let items = saved.groups[0].targets[0].table.as_ref().unwrap().id;
    let card = f.insert(YEAR, "review_cards", &[("Number", text("A"))]).await;
    let item = f.records(items, 10).await[0].id;
    assert_eq!(get(&f, "review_cards", card).await.data["Item"], item.to_string());
    edit(&f, "review_cards", card, &[("Number", text("B").to_proto().into())]).await.unwrap();
    assert_eq!(f.records(items, 10).await.len(), 1);
    assert_eq!(get(&f, "review_items", item).await.data["Label"], "B");
    let other = f.insert(YEAR, "review_items", &[("Label", text("unrelated"))]).await;
    for value in [Cell::Empty, link(other)] {
        let error = edit(&f, "review_cards", card, &[("Item", value.to_proto().into())]).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
    }
    assert_eq!(get(&f, "review_cards", card).await.data["Item"], item.to_string());
    delete(&f, "review_cards", card).await.unwrap();
    assert_eq!(f.records(items, 10).await.iter().map(|r| r.id).collect::<Vec<_>>(), [other]);
}
