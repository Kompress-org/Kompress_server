use super::*;
use crate::{auth::rbac, table_definition as td};
const CLERK: &str = "accountant";
use common::proto::kompress::table_definition as proto;

async fn import(s: &grpc::Service, w: &Writer, p: &str, json: &str) {
    let plan = td::plan_profile_blueprint_import(
        &s.db,
        proto::PlanProfileBlueprintImportRequest {
            target_profile_name: p.into(),
            blueprint_json: json.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    td::import_profile_blueprint(
        &s.db,
        proto::ImportProfileBlueprintRequest {
            target_profile_name: p.into(),
            blueprint_json: json.into(),
            expected_plan_sha256: plan.plan_sha256,
            ..Default::default()
        },
        w.actor,
    )
    .await
    .unwrap();
}
async fn insert(
    s: &grpc::Service,
    w: &Writer,
    c: &Catalog,
    t: &Table,
    fields: &[(&str, Cell)],
) -> i64 {
    let mut b = s.batch().await.unwrap();
    let mut plan = Plan::default();
    plan.rows.push(c.planned(t, fields).unwrap());
    let id = plan.apply(c, &mut b, w, &[]).await.unwrap()[0];
    b.commit().await.unwrap();
    id
}
#[sqlx::test(migrations = false)]
async fn workflow_from_erp(pool: sqlx::PgPool) {
    let (db, actor) = crate::modules::xml::tests::database::setup(&pool, &[]).await;
    sqlx::query(
        "INSERT INTO role_permissions(role,object,action)
        SELECT role,'data:*',action FROM unnest(ARRAY['guest','accountant']) role
        CROSS JOIN unnest(ARRAY['read','insert','update','delete']) action",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO role_permissions(role,object,action) VALUES ('guest','data:global/einvoices','deny_insert')")
        .execute(&pool).await.unwrap();
    if rbac::init_rbac(&pool).await.is_err() {
        rbac::reload(&pool).await.unwrap();
    }
    let (indexer, _receiver) = tokio::sync::mpsc::channel(256);
    let service = grpc::Service { db, indexer };
    let s = &service;
    let w = &Writer {
        actor: actor.actor,
        timezone: "UTC".into(),
        country: Some("SK".into()),
    };
    import(
        s,
        w,
        "global",
        include_str!("../einvoicing/presets/sk_efaktura_peppol_bis3.json"),
    )
    .await;
    let file = std::env::var("WORKFLOW_ERP").unwrap_or_else(|_| {
        "../profile_export1/rok_2017_prod/rok_2017_prod11.kompress-profile.json".into()
    });
    let mut blueprint: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    blueprint["modules"].as_array_mut().unwrap().push(ID.into());
    let p = "fiscal_one";
    import(s, w, p, &blueprint.to_string()).await;
    let mut conn = pool.acquire().await.unwrap();
    let c = Catalog::load(&mut conn, p).await.unwrap();
    let seller = insert(
        s,
        w,
        &c,
        &role(PARTIES),
        &[
            ("Nazov", text("Supplier")),
            ("Currency code", text("EUR")),
            ("Ucet", text("SK3112000000198742637541")),
        ],
    )
    .await;
    seed(s, w, &c, seller).await;
    first_order(s, w, p).await;
    years(s, w, p).await;
    confirm_year(s, w).await;
    purchase(s, w, p, seller).await;
    deposit(s, w, p).await;
    settle(s, w, p).await;
    outside(s, w, p).await;
    credit(s, w, p).await;
}
async fn load(s: &grpc::Service, p: &str) -> (Catalog, api::Settings) {
    let mut conn = s.db.acquire().await.unwrap();
    let schema = grpc::enabled(&mut conn, p).await.unwrap();
    let setup = blueprint::capture(&mut conn, schema, Mode::Resolve)
        .await
        .unwrap()
        .unwrap();
    (Catalog::load(&mut conn, p).await.unwrap(), setup)
}
async fn seed(s: &grpc::Service, w: &Writer, c: &Catalog, seller: i64) {
    let p = &c.profile;
    let mut conn = s.db.acquire().await.unwrap();
    let schema = grpc::enabled(&mut conn, p).await.unwrap();
    use jiff_sqlx::ToSqlx;
    sqlx::query(
        "INSERT INTO periods (schema_id, period_start, period_end, period_type)
         VALUES ($1, $2, $3, 'month')",
    )
    .bind(schema)
    .bind(jiff::civil::date(2027, 1, 1).to_sqlx())
    .bind(jiff::civil::date(2027, 1, 31).to_sqlx())
    .execute(&mut *conn)
    .await
    .unwrap();
    let (name, physical) = crate::modules::accounting::account_source_for_profile(&mut *conn, p)
        .await
        .unwrap()
        .unwrap();
    let chart = c.get(&table(&name, false)).unwrap();
    let field = c.columns[&chart.id]
        .iter()
        .find(|f| f.physical_name == physical)
        .unwrap();
    let mut setup = blueprint::capture(&mut conn, schema, Mode::Resolve)
        .await
        .unwrap()
        .unwrap_or_else(|| setup::preset(c).unwrap());
    for a in &setup.accounts {
        insert(s, w, c, chart, &[(&field.display_name, text(&a.number))]).await;
    }
    let chart = accounts::chart(c, &mut conn, CLERK).await.unwrap();
    setup.accounts = accounts::defaults(&chart).unwrap();
    assert!(setup.accounts.iter().all(|a| !a.number.is_empty()));
    let settings = setup::install(s, p, setup, w, seller, 0, "").await.unwrap();
    assert_eq!(settings.templates.len(), 12);
}
async fn first_order(s: &grpc::Service, w: &Writer, p: &str) {
    let (c, setup) = load(s, p).await;
    let mut conn = s.db.acquire().await.unwrap();
    let reg: i64 = sqlx::query_scalar(
        "INSERT INTO company_directory (schema_id, name, country_code)
         SELECT id, 'Buyer', 'SK' FROM schemas WHERE name = 'global' RETURNING id",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    let buyer = insert(
        s,
        w,
        &c,
        setup.firms.as_ref().unwrap(),
        &[(&setup.register.as_ref().unwrap().name, link(reg))],
    )
    .await;
    let a = setup.starter.as_ref().unwrap();
    let warehouse = setup.warehouse.as_ref().unwrap();
    let order = insert(
        s,
        w,
        &c,
        setup.orders.as_ref().unwrap(),
        &[
            (&a.sales_reference.as_ref().unwrap().name, text("ABC")),
            (
                &a.date.as_ref().unwrap().name,
                Cell::Temporal("2027-01-15".into()),
            ),
            (&a.buyer.as_ref().unwrap().name, link(buyer)),
        ],
    )
    .await;
    let card = warehouse
        .card_item
        .as_ref()
        .unwrap()
        .table
        .as_ref()
        .unwrap();
    let goods = a.parent.as_ref().unwrap().table.as_ref().unwrap();
    let card_link = c.columns[&goods.id]
        .iter()
        .find(|f| c.links.get(&f.id) == Some(&card.id))
        .unwrap();
    for (i, rate) in [23, 23, 19].into_iter().enumerate() {
        let item = insert(
            s,
            w,
            &c,
            setup.items.as_ref().unwrap(),
            &[
                (
                    &warehouse.item_name.as_ref().unwrap().name,
                    text(format!("Product {i}")),
                ),
                (
                    &warehouse.item_number.as_ref().unwrap().name,
                    Cell::Integer(100 + i as i64),
                ),
            ],
        )
        .await;
        let price = Cell::Money(common::iso_money::money_from_strings("EUR", "10").unwrap());
        let card_id = insert(
            s,
            w,
            &c,
            card,
            &[(&warehouse.card_item.as_ref().unwrap().name, link(item))],
        )
        .await;
        insert(
            s,
            w,
            &c,
            goods,
            &[
                (&card_link.display_name, link(card_id)),
                (&a.parent.as_ref().unwrap().name, link(order)),
                (&a.price.as_ref().unwrap().name, price),
                (&a.quantity.as_ref().unwrap().name, Cell::Decimal(1.into())),
                (&a.rate.as_ref().unwrap().name, Cell::Decimal(rate.into())),
            ],
        )
        .await;
    }
    let mut request = api::Request {
        profile: p.into(),
        order,
        action: Action::Create.into(),
        ..Default::default()
    };
    let rates = c.get(&role(RULES)).unwrap().id;
    let data = c
        .snapshot(&mut conn, CLERK, &[rates].into(), &[])
        .await
        .unwrap();
    let rate = data
        .rows(rates)
        .unwrap()
        .iter()
        .find(|row| c.read(row, "Rate").unwrap().to_string() == "19")
        .unwrap();
    let mut batch = s.batch().await.unwrap();
    c.delete(&mut batch, w.actor, rate).await.unwrap();
    batch.commit().await.unwrap();
    let (indexer, mut receiver) = tokio::sync::mpsc::channel(16);
    let preview_service = grpc::Service {
        db: s.db.clone(),
        indexer,
    };
    let result = attempt(&preview_service, &request, CLERK, w).await.unwrap();
    let draft = result.draft.unwrap();
    assert!(draft.new_party);
    assert_eq!(draft.number, "1");
    assert_eq!(draft.due, "2027-01-29");
    assert_eq!(draft.lines.len(), 3);
    assert_eq!(draft.taxes.len(), 2);
    assert_eq!(draft.payable.unwrap().amount, "36.50");
    assert!(receiver.try_recv().is_err());
    let check = |t: &Table| c.get(t).unwrap().id;
    let tables = [
        check(&role(PARTIES)),
        check(&role(PAIRS)),
        check(&role(RULES)),
        check(need(&setup.orders).unwrap()),
    ];
    let d = c
        .snapshot(&mut conn, CLERK, &tables.into(), &[])
        .await
        .unwrap();
    assert_eq!(d.rows(tables[0]).unwrap().len(), 1);
    assert_eq!(d.rows(tables[1]).unwrap().len(), 1);
    assert_eq!(d.rows(tables[2]).unwrap().len(), 8);
    assert!(
        d.row(tables[3], order)
            .unwrap()
            .read(need(&a.number).unwrap())
            .unwrap()
            .is_empty()
    );
    request.apply = true;
    assert_eq!(
        attempt(s, &request, rbac::GUEST, w)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let sent = c.get(&role(SENT)).unwrap().id;
    assert!(
        c.snapshot(&mut conn, CLERK, &[sent].into(), &[])
            .await
            .unwrap()
            .rows(sent)
            .unwrap()
            .is_empty()
    );
    let ids = attempt(s, &request, CLERK, w).await.unwrap().ids;
    assert_eq!(ids.len(), 8);
    assert!(attempt(s, &request, CLERK, w).await.is_err());
    let id = |name| c.get(&role(name)).unwrap().id;
    let data = c
        .snapshot(
            &mut conn,
            CLERK,
            &[id(SENT), id(VAT), id(LINES), id(ACCOUNTS)].into(),
            &[],
        )
        .await
        .unwrap();
    for (t, n) in [(SENT, 1), (VAT, 2), (LINES, 3), (ACCOUNTS, 1)] {
        assert_eq!(data.rows(id(t)).unwrap().len(), n)
    }
    assert_eq!(
        c.read(data.row(id(SENT), ids[0]).unwrap(), "Counted amount")
            .unwrap()
            .to_string(),
        "36.50"
    );
    assert!(
        c.read(data.row(id(SENT), ids[0]).unwrap(), "VAT currency code")
            .unwrap()
            .is_empty()
    );
    for (i, line) in data.rows(id(LINES)).unwrap().iter().enumerate() {
        assert_eq!(c.read(line, "Seller item ID").unwrap(), text(100 + i));
    }
    let d = c
        .snapshot(&mut conn, CLERK, &tables.into(), &[])
        .await
        .unwrap();
    assert_eq!(d.rows(tables[0]).unwrap().len(), 2);
    assert_eq!(d.rows(tables[1]).unwrap().len(), 2);
    assert_eq!(d.rows(tables[2]).unwrap().len(), 9);
    assert_eq!(
        d.row(tables[3], order)
            .unwrap()
            .read(need(&a.number).unwrap())
            .unwrap(),
        text("1")
    );
    compare(s, w, p, order, ids[0]).await;
}
async fn compare(s: &grpc::Service, w: &Writer, p: &str, order: i64, sent: i64) {
    let (c, setup) = load(s, p).await;
    let mut conn = s.db.acquire().await.unwrap();
    let id = |name| c.get(&role(name)).unwrap().id;
    let doc = c.snapshot(&mut conn, CLERK, &[id(DOCS)].into(), &[]).await.unwrap();
    let doc = doc.rows(id(DOCS)).unwrap().iter()
        .find(|row| c.read(row, "Sent").unwrap().link_id() == Some(sent)).unwrap();
    let payment = api::Request {
        document: doc.id,
        amount: amount("1"),
        date: "2027-01-19".into(),
        ..command(p, Action::Pay)
    };
    assert_eq!(attempt(s, &payment, CLERK, w).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition);
    let account = insert(s, w, &c, &role(ACCOUNTS), &[
        ("Invoice", link(sent)), ("Account name", text("Manual")),
    ]).await;
    let attachment = insert(s, w, &c, &role("einvoice_attachments"), &[
        ("Invoice", link(sent)), ("Document ID", text("Details")),
    ]).await;
    let line = edit_draft(s, w, &c, &setup, sent).await;
    let mut request = api::Request {
        order,
        sent,
        ..command(p, Action::Differences)
    };
    request.apply = false;
    assert!(
        attempt(s, &request, CLERK, w)
            .await
            .unwrap()
            .preview
            .unwrap()
            .questions
            .is_empty()
    );
    request.action = Action::Refill.into();
    request.apply = true;
    attempt(s, &request, CLERK, w).await.unwrap();
    let files = id("einvoice_attachments");
    let rows = c.snapshot(&mut conn, CLERK, &[id(ACCOUNTS), files].into(), &[]).await.unwrap();
    assert!(rows.row(id(ACCOUNTS), account).is_ok());
    assert!(rows.row(files, attachment).is_ok());
    let rows = c.snapshot(&mut conn, CLERK, &[id(SENT), id(LINES), id(ACCOUNTS)].into(), &[]).await.unwrap();
    let draft = rows.row(id(SENT), sent).unwrap();
    assert_eq!(c.read(draft, "Issue date").unwrap(), Cell::Temporal("2027-01-11".into()));
    assert!(rows.rows(id(ACCOUNTS)).unwrap().iter()
        .any(|row| c.read(row, "IBAN").unwrap() == text(OTHER_IBAN)));
    let kept = rows.rows(id(LINES)).unwrap();
    assert_eq!(kept.len(), 2);
    let noted = kept.iter().find(|row| row.id == line).unwrap();
    assert_eq!(c.read(noted, "Item").unwrap(), text("Product 1"));
    assert_eq!(c.read(noted, "Line note").unwrap(), text("Mine"));
    request.action = Action::Discard.into();
    attempt(s, &request, CLERK, w).await.unwrap();
    let rows = c.snapshot(&mut conn, CLERK, &[id(ACCOUNTS), files].into(), &[]).await.unwrap();
    assert!(rows.row(id(ACCOUNTS), account).is_err());
    assert!(rows.row(files, attachment).is_err());
}
const OTHER_IBAN: &str = "SK0809000000000123123123";
// Types into the draft and removes the first goods row of its order.
async fn edit_draft(s: &grpc::Service, w: &Writer, c: &Catalog, setup: &api::Settings, sent: i64) -> i64 {
    let mut conn = s.db.acquire().await.unwrap();
    let id = |name| c.get(&role(name)).unwrap().id;
    let goods = need(&need(&need(&setup.starter).unwrap().parent).unwrap().table).unwrap();
    let goods = c.get(goods).unwrap().id;
    let rows = c.snapshot(&mut conn, CLERK,
        &[id(SENT), id(LINES), id(ACCOUNTS), goods].into(), &[]).await.unwrap();
    let find = |table, key, value| rows.rows(id(table)).unwrap().iter()
        .find(|row| c.read(row, key).unwrap() == value).unwrap();
    let line = find(LINES, "Item", text("Product 1"));
    let account = rows.rows(id(ACCOUNTS)).unwrap().iter()
        .find(|row| !c.read(row, "IBAN").unwrap().is_empty()).unwrap();
    let mut batch = s.batch().await.unwrap();
    for (table, row, key, value) in [
        (SENT, rows.row(id(SENT), sent).unwrap(), "Issue date", Cell::Temporal("2027-01-11".into())),
        (ACCOUNTS, account, "IBAN", text(OTHER_IBAN)),
        (LINES, line, "Line note", text("Mine")),
    ] {
        let expected_revision = crate::record_mapping::revision(&mut batch, row).await.unwrap();
        batch.update(
            common::proto::kompress::tables_data::PutTableDataRequest {
                profile_name: "global".into(),
                table_name: table.into(),
                id: row.id,
                expected_revision,
                data: [(key.into(), value.to_proto().into())].into(),
            },
            w.actor, &w.timezone, w.country.as_deref(), false, &[],
        ).await.unwrap();
    }
    let first = rows.rows(goods).unwrap().iter().min_by_key(|row| row.id).unwrap();
    c.delete(&mut batch, w.actor, first).await.unwrap();
    batch.commit().await.unwrap();
    line.id
}
async fn years(s: &grpc::Service, w: &Writer, p: &str) {
    let (_, setup) = load(s, p).await;
    let mut conn = s.db.acquire().await.unwrap();
    let exported = td::export_profile_blueprint(
        &s.db,
        proto::ExportProfileBlueprintRequest {
            profile_name: p.into(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    let blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    for name in [PAIRS, RULES] {
        assert!(blueprint["tables"].as_array().unwrap().iter().any(|t| t["name"] == name));
    }
    import(s, w, "fiscal_two", &exported.blueprint_json).await;
    td::copy_profile(
        &s.db,
        proto::CopyProfileRequest {
            source_profile_name: p.into(),
            target_profile_name: "fiscal_three".into(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    for name in ["fiscal_two", "fiscal_three"] {
        let target = grpc::enabled(&mut conn, name).await.unwrap();
        let copy = blueprint::capture(&mut conn, target, Mode::Resolve)
            .await
            .unwrap()
            .unwrap();
        assert!(!copy.confirmed);
        assert_ne!(copy.orders, setup.orders);
        assert_eq!(invoice::mapping(&copy).unwrap().source, copy.orders);
    }
}
async fn confirm_year(s: &grpc::Service, w: &Writer) {
    let p = "fiscal_two";
    let (c, settings) = load(s, p).await;
    assert!(!settings.confirmed);
    let error = attempt(s, &command(p, Action::Create), CLERK, w).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    seed(s, w, &c, 1).await;
}

async fn issue(s: &grpc::Service, c: &Catalog, advance: i64) {
    let mut conn = s.db.acquire().await.unwrap();
    let sent = c.get(&role(SENT)).unwrap().id;
    let delivery = common::proto::kompress::tables_data::RecordDelivery::Delivered as i32;
    sqlx::query(
        "INSERT INTO einvoicing_deliveries (
            channel_id, schema_id, source_table_id, source_table_ids, record_id,
            idempotency_key, request_sha256, route, status, record_delivery, document_sha256
         )
         SELECT id, schema_id, $1, ARRAY[$1::bigint], $2, $3, 'test', '{}', 'accepted', $4, 'test'
         FROM einvoicing_channels LIMIT 1",
    )
    .bind(sent)
    .bind(advance)
    .bind(uuid::Uuid::new_v4())
    .bind(delivery)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query("UPDATE global.einvoices SET freeze_state='sealed' WHERE id=$1")
        .bind(advance)
        .execute(&mut *conn)
        .await
        .unwrap();
}
fn eur(n: &str) -> Cell {
    Cell::Money(common::iso_money::money_from_strings("EUR", n).unwrap())
}
fn amount(n: &str) -> Option<common::proto::kompress::common::Money> {
    documents::amount(eur(n))
}
fn command(p: &str, a: Action) -> api::Request {
    api::Request {
        profile: p.into(),
        action: a.into(),
        apply: true,
        ..Default::default()
    }
}
async fn do_it(s: &grpc::Service, w: &Writer, r: &api::Request) -> api::Result {
    let result = attempt(s, r, CLERK, w).await.unwrap();
    assert!(result.missing.is_empty());
    assert!(
        result
            .preview
            .as_ref()
            .is_none_or(|p| p.questions.is_empty())
    );
    result
}
async fn purchase(s: &grpc::Service, w: &Writer, p: &str, own: i64) {
    let (c, setup) = load(s, p).await;
    let supplier = insert(s, w, &c, &role(PARTIES), &[("Nazov", text("Paper mill"))]).await;
    let item = insert(
        s,
        w,
        &c,
        need(&setup.items).unwrap(),
        &[(
            &need(&need(&setup.warehouse).unwrap().item_name)
                .unwrap()
                .name,
            text("Paper"),
        )],
    )
    .await;
    let mut docs = vec![];
    for (number, code, total) in [
        ("P1", "380", "100"),
        ("P2", "381", "20"),
        ("P3", "384", "10"),
    ] {
        let bill = insert(
            s,
            w,
            &c,
            &role(RECEIVED),
            &[
                ("Number", text(number)),
                ("Issue date", Cell::Temporal("2027-01-03".into())),
                ("Type code", text(code)),
                ("Seller", link(supplier)),
                ("Seller country", text("SK")),
                ("Buyer", link(own)),
                ("Currency code", text("EUR")),
                ("Tax exclusive total", eur(if code == "380" { "123" } else { total })),
                ("Tax inclusive total", eur(if code == "380" { "123" } else { total })),
                ("Prepaid amount", eur(if code == "380" { "23.01" } else { "0" })),
                ("Rounding amount", eur(if code == "380" { "0.01" } else { "0" })),
                ("Payable amount", eur(if code == "381" { "-20" } else { total })),
            ],
        )
        .await;
        if code == "380" {
            for (i, name) in ["Paper", "Transport"].into_iter().enumerate() {
                insert(
                    s,
                    w,
                    &c,
                    &role(INLINES),
                    &[
                        ("Invoice", link(bill)),
                        ("Item", text(name)),
                        ("Quantity", Cell::Decimal(2.into())),
                        ("Unit price", eur("25")),
                        ("VAT rate", Cell::Decimal(23.into())),
                        ("Currency code", text("EUR")),
                        ("Line ID", text(i + 1)),
                    ],
                )
                .await;
            }
        }
        let mut r = api::Request {
            received: bill,
            ..command(p, Action::Take)
        };
        let doc = do_it(s, w, &r).await.ids[0];
        docs.push(doc);
        r.profile = "fiscal_two".into();
        assert!(attempt(s, &r, CLERK, w).await.is_err());
        if code != "380" {
            let receipt = api::Request { document: doc, ..command(p, Action::Receive) };
            assert!(attempt(s, &receipt, CLERK, w).await.is_err());
        }
        let book = api::Request {
            document: doc,
            ..command(p, Action::Book)
        };
        if code == "384" {
            assert!(attempt(s, &book, CLERK, w).await.is_err());
            continue;
        }
        let booked = do_it(s, w, &book).await;
        let entries = &booked.posting.as_ref().unwrap().rows;
        if code == "380" {
            assert_eq!(entries.len(), 3);
            for n in ["123.01", "23.01", "100"] {
                assert!(entries.iter().any(|r| r.amount == amount(n)));
            }
        } else {
            assert_eq!(entries.len(), 2);
        }
        assert!(attempt(s, &book, CLERK, w).await.is_err());
        if code == "381" {
            do_it(
                s,
                w,
                &api::Request {
                    booking: booked.ids[0],
                    ..command(p, Action::Undo)
                },
            )
            .await;
            do_it(s, w, &book).await;
        }
    }
    let mut receipt = api::Request {
        document: docs[0],
        apply: false,
        ..command(p, Action::Receive)
    };
    receipt.goods = do_it(s, w, &receipt).await.goods;
    assert_eq!(receipt.goods[0].item, item);
    receipt.goods[1].service = true;
    receipt.apply = true;
    let received = do_it(s, w, &receipt).await;
    assert_eq!(received.ids.len(), 6);
    assert!(attempt(s, &receipt, CLERK, w).await.is_err());
    let states = do_it(s, w, &command(p, Action::Dashboard)).await.states;
    let state = |doc| states.iter().find(|r| r.document == doc).unwrap();
    assert!(!state(docs[0]).goods);
    assert_eq!(state(docs[1]).next(), api::Next::SetOff);
    assert_eq!(state(docs[2]).next(), api::Next::Unspecified);
    assert_eq!(state(docs[2]).phase(), api::Phase::Paid);
    assert_eq!(state(docs[0]).offsets[0].counted, amount("20"));
    let date = "2027-01-09".to_owned();
    do_it(
        s,
        w,
        &api::Request {
            document: docs[0],
            other_document: docs[1],
            date: date.clone(),
            amount: amount("20"),
            ..command(p, Action::Offset)
        },
    )
    .await;
    for (year, n) in [(p, "60"), ("fiscal_two", "20")] {
        let result = do_it(
            s,
            w,
            &api::Request {
                document: docs[0],
                date: date.clone(),
                book: year == p,
                amount: amount(n),
                ..command(year, Action::Pay)
            },
        )
        .await;
        assert_eq!(result.posting.is_some(), year == p);
    }
    for year in [p, "fiscal_two"] {
        let view = do_it(s, w, &command(year, Action::Dashboard)).await;
        assert!(
            view.states
                .iter()
                .filter(|v| docs.contains(&v.document))
                .all(|v| v.unpaid == amount("0"))
        );
    }
    overpaid(s, w, p, supplier, own).await;
}
// More was paid in advance than the faktúra is for, so the supplier owes us.
async fn overpaid(s: &grpc::Service, w: &Writer, p: &str, supplier: i64, own: i64) {
    let (c, _) = load(s, p).await;
    let bill = insert(s, w, &c, &role(RECEIVED), &[
        ("Number", text("P4")),
        ("Issue date", Cell::Temporal("2027-01-04".into())),
        ("Type code", text("380")),
        ("Seller", link(supplier)),
        ("Seller country", text("SK")),
        ("Buyer", link(own)),
        ("Currency code", text("EUR")),
        ("Tax exclusive total", eur("100")),
        ("Tax inclusive total", eur("100")),
        ("Prepaid amount", eur("150")),
        ("Payable amount", eur("-50")),
    ]).await;
    let take = api::Request { received: bill, ..command(p, Action::Take) };
    let document = do_it(s, w, &take).await.ids[0];
    let booked = do_it(s, w, &api::Request { document, ..command(p, Action::Book) }).await;
    let mut entries = booked.posting.unwrap().rows.into_iter()
        .map(|r| (r.amount.unwrap().amount, r.side)).collect::<Vec<_>>();
    entries.sort();
    assert_eq!(entries, [("100.00".into(), 1), ("150.00".into(), 2), ("50.00".into(), 1)]);
    let view = do_it(s, w, &command(p, Action::Dashboard)).await;
    let state = view.states.iter().find(|v| v.document == document).unwrap();
    assert_eq!(state.unpaid, amount("-50"));
}
async fn deposit(s: &grpc::Service, w: &Writer, p: &str) {
    let (c, setup) = load(s, p).await;
    let mut conn = s.db.acquire().await.unwrap();
    let orders = need(&setup.orders).unwrap();
    let snapshot = c
        .snapshot(&mut conn, CLERK, &[orders.id].into(), &[])
        .await
        .unwrap();
    let order = snapshot.rows(orders.id).unwrap()[0].id;
    let advance = do_it(
        s,
        w,
        &api::Request {
            order,
            number: "A37".into(),
            parts: vec![api::AdvancePart {
                gross: amount("123"),
                rate: "23".into(),
                ..Default::default()
            }],
            ..command(p, Action::Advance)
        },
    )
    .await
    .ids[0];
    issue(s, &c, advance).await;
    let same = do_it(
        s,
        w,
        &api::Request {
            order,
            apply: false,
            ..command(p, Action::Create)
        },
    )
    .await;
    assert!(same.documents[0].selected);
    assert_eq!(same.draft.unwrap().payable, amount("-86.50"));
    let buyer = snapshot
        .row(orders.id, order)
        .unwrap()
        .read(need(&need(&setup.starter).unwrap().buyer).unwrap())
        .unwrap()
        .link_id()
        .unwrap();
    let p = "fiscal_two";
    let schema = grpc::enabled(&mut conn, p).await.unwrap();
    let imported = blueprint::capture(&mut conn, schema, Mode::Resolve)
        .await
        .unwrap()
        .unwrap();
    let orders = need(&imported.orders).unwrap();
    let order_lines = need(
        &need(&need(&imported.starter).unwrap().parent)
            .unwrap()
            .table,
    )
    .unwrap();
    for (t, name) in [(orders, "Contracts"), (order_lines, "Merchandise")] {
        td::put_table_definition(
            &s.db,
            proto::PutTableDefinitionRequest {
                profile_name: p.into(),
                table_name: t.name.clone(),
                new_table_name: name.into(),
                expected_row_version: crate::catalog::repo::tables::row_revision_by_id(
                    &mut *conn, t.id,
                )
                .await
                .unwrap()
                .unwrap(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    let renamed = blueprint::capture(&mut conn, schema, Mode::Resolve)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        need(&renamed.orders).unwrap().name,
        need(&setup.orders).unwrap().name
    );
    let settings = &renamed;
    let catalog = Catalog::load(&mut conn, p).await.unwrap();
    let a = need(&settings.starter).unwrap();
    let order = insert(
        s,
        w,
        &catalog,
        &table(&need(&settings.orders).unwrap().name, false),
        &[
            (&need(&a.number).unwrap().name, text("F37")),
            (
                &need(&a.date).unwrap().name,
                Cell::Temporal("2027-01-16".into()),
            ),
            (&need(&a.sales_reference).unwrap().name, text("ABC")),
            (&need(&a.buyer).unwrap().name, link(buyer)),
        ],
    )
    .await;
    let warehouse = need(&settings.warehouse).unwrap();
    let card = table(
        &need(&need(&warehouse.card_item).unwrap().table)
            .unwrap()
            .name,
        false,
    );
    let card_id = insert(s, w, &catalog, &card, &[]).await;
    let goods = catalog
        .get(&table(
            &need(&need(&a.parent).unwrap().table).unwrap().name,
            false,
        ))
        .unwrap();
    let card_link = catalog.columns[&goods.id]
        .iter()
        .find(|f| catalog.links.get(&f.id) == Some(&catalog.get(&card).unwrap().id))
        .unwrap();
    insert(
        s,
        w,
        &catalog,
        goods,
        &[
            (&card_link.display_name, link(card_id)),
            (&need(&a.parent).unwrap().name, link(order)),
            (&need(&a.quantity).unwrap().name, Cell::Decimal(1.into())),
            (
                &need(&a.price).unwrap().name,
                Cell::Money(common::iso_money::money_from_strings("EUR", "1000").unwrap()),
            ),
            (&need(&a.rate).unwrap().name, Cell::Decimal(23.into())),
        ],
    )
    .await;
    let mut r = api::Request {
        order,
        apply: false,
        ..command(p, Action::Create)
    };
    let other = do_it(s, w, &r).await;
    assert!(!other.documents[0].selected);
    assert_eq!(other.documents[0].year, "fiscal_one");
    r.selected = true;
    r.deduct.push(advance);
    r.apply = true;
    let result = do_it(s, w, &r).await;
    assert_eq!(result.draft.unwrap().payable, amount("1107"));
    issue(s, &catalog, result.ids[0]).await;
}
async fn settle(s: &grpc::Service, w: &Writer, p: &str) {
    let (_, setup) = load(s, p).await;
    let mut balances = std::collections::BTreeMap::new();
    for (year, number, n) in [(p, "A37", "123"), ("fiscal_two", "F37", "1107")] {
        let view = do_it(s, w, &command(year, Action::Dashboard)).await;
        let doc = view.states.iter().find(|v| v.label == number).unwrap();
        assert_eq!(doc.total, amount(n));
        for action in [Action::Book, Action::Pay] {
            let request = api::Request {
                document: doc.document,
                date: "2027-01-17".into(),
                book: true,
                amount: amount(n),
                ..command(year, action)
            };
            let result = do_it(s, w, &request).await;
            for row in result.posting.unwrap().rows {
                let m = common::iso_money::money_from_proto_in(row.amount.as_ref().unwrap(), "EUR")
                    .unwrap();
                let balance = balances
                    .entry(row.account)
                    .or_insert(crate::column_types::money::zero("EUR").unwrap());
                *balance = if row.side == 1 {
                    balance.add(m)
                } else {
                    balance.sub(m)
                }
                .unwrap();
            }
        }
    }
    use api::Ledger::*;
    for (ledger, n) in [
        (Receivables, "0"),
        (Deposits, "0"),
        (Sales, "-1000"),
        (Vat, "-230"),
        (Bank, "1230"),
    ] {
        let account = &setup
            .accounts
            .iter()
            .find(|a| a.ledger() == ledger)
            .unwrap()
            .number;
        assert_eq!(Cell::Money(balances[account]), eur(n));
    }
}
async fn outside(s: &grpc::Service, w: &Writer, p: &str) {
    let (c, setup) = load(s, p).await;
    let mut conn = s.db.acquire().await.unwrap();
    let orders = need(&setup.orders).unwrap();
    let a = need(&setup.starter).unwrap();
    let snapshot = c
        .snapshot(&mut conn, CLERK, &[orders.id].into(), &[])
        .await
        .unwrap();
    let buyer = snapshot.rows(orders.id).unwrap()[0]
        .read(need(&a.buyer).unwrap())
        .unwrap();
    let order = insert(
        s,
        w,
        &c,
        orders,
        &[
            (&need(&a.sales_reference).unwrap().name, text("OUT")),
            (&need(&a.buyer).unwrap().name, buyer),
            (
                &need(&a.date).unwrap().name,
                Cell::Temporal("2027-01-21".into()),
            ),
        ],
    )
    .await;
    let goods = need(&need(&a.parent).unwrap().table).unwrap();
    let card = need(
        &need(&need(&setup.warehouse).unwrap().card_item)
            .unwrap()
            .table,
    )
    .unwrap();
    let card_id = insert(s, w, &c, card, &[]).await;
    let card_link = c.columns[&goods.id]
        .iter()
        .find(|f| c.links.get(&f.id) == Some(&card.id))
        .unwrap();
    insert(
        s,
        w,
        &c,
        goods,
        &[
            (&card_link.display_name, link(card_id)),
            (&need(&a.parent).unwrap().name, link(order)),
            (&need(&a.quantity).unwrap().name, Cell::Decimal(1.into())),
            (&need(&a.price).unwrap().name, eur("10")),
        ],
    )
    .await;
    let mut r = api::Request {
        order,
        number: "X1".into(),
        apply: false,
        ..command(p, Action::Create)
    };
    let preview = do_it(s, w, &r).await;
    let outside = preview
        .vat_rules
        .iter()
        .find(|r| r.category == "O")
        .unwrap();
    assert_ne!(preview.draft.unwrap().zero_rule, outside.id);
    r.zero_rule = outside.id;
    let advance = api::Request {
        order,
        number: "X0".into(),
        zero_rule: outside.id,
        parts: vec![api::AdvancePart {
            gross: amount("20"),
            rate: "0".into(),
            ..Default::default()
        }],
        ..command(p, Action::Advance)
    };
    let sent = do_it(s, w, &advance).await.ids[0];
    issue(s, &c, sent).await;
    let combined = do_it(s, w, &r).await.draft.unwrap();
    assert_eq!(combined.taxes.len(), 1);
    assert_eq!(combined.payable, amount("-10"));
    assert!(combined.taxes[0].rate.is_empty());
    r.selected = true;
    r.apply = true;
    let draft = do_it(s, w, &r).await.draft.unwrap();
    assert!(draft.taxes[0].rate.is_empty());
    assert_eq!(draft.taxes[0].tax, amount("0"));
    assert_eq!(draft.payable, amount("10"));
}
async fn credit(s: &grpc::Service, w: &Writer, p: &str) {
    let (c, _) = load(s, p).await;
    let mut conn = s.db.acquire().await.unwrap();
    let id = |name| c.get(&role(name)).unwrap().id;
    let data = c
        .snapshot(&mut conn, CLERK, &[id(SENT), id(ORDERS)].into(), &[])
        .await
        .unwrap();
    let read = |row, name| c.read(row, name).unwrap();
    let original = data
        .rows(id(SENT))
        .unwrap()
        .iter()
        .find(|row| read(row, "Number") == text("X1"))
        .unwrap();
    let order = data
        .rows(id(ORDERS))
        .unwrap()
        .iter()
        .find(|row| read(row, "Sent").link_id() == Some(original.id))
        .and_then(|row| read(row, "Order").link_id())
        .unwrap();
    issue(s, &c, original.id).await;
    let note = insert(
        s,
        w,
        &c,
        &role(SENT),
        &[
            ("Number", text("D1")),
            ("Type code", text("381")),
            ("Issue date", Cell::Temporal("2027-01-22".into())),
            ("Currency code", text("EUR")),
            ("Seller", read(original, "Seller")),
            ("Buyer", read(original, "Buyer")),
        ],
    )
    .await;
    let vat = insert(
        s,
        w,
        &c,
        &role(VAT),
        &[
            ("Invoice", link(note)),
            ("VAT category", text("O")),
            ("Tax amount", eur("0")),
        ],
    )
    .await;
    insert(
        s,
        w,
        &c,
        &role(LINES),
        &[
            ("Invoice", link(note)),
            ("Line ID", text(1)),
            ("Item", text("Returned")),
            ("Quantity", Cell::Decimal(1.into())),
            ("Unit price", eur("10")),
            ("VAT row", link(vat)),
        ],
    )
    .await;
    insert(
        s,
        w,
        &c,
        &role(REFS),
        &[
            ("Invoice", link(note)),
            ("Original invoice", link(original.id)),
            ("Purpose", text("change")),
        ],
    )
    .await;
    issue(s, &c, note).await;
    let view = do_it(s, w, &command(p, Action::Dashboard)).await;
    let waiting = view.states.iter().find(|v| v.label == "D1").unwrap();
    assert_eq!(waiting.next(), api::Next::Claim);
    assert_eq!(waiting.order, order);
    do_it(
        s,
        w,
        &api::Request {
            sent: note,
            order,
            ..command(p, Action::Take)
        },
    )
    .await;
    let view = do_it(s, w, &command(p, Action::Dashboard)).await;
    let doc = |number: &str| {
        view.states
            .iter()
            .find(|v| v.label == number)
            .unwrap()
            .document
    };
    let advance = view.states.iter().find(|v| v.label == "X0").unwrap();
    assert_eq!(advance.next(), api::Next::Payment);
    assert!(advance.offsets.is_empty());
    let skip = api::Request {
        document: advance.document,
        ..command(p, Action::Book)
    };
    assert_eq!(attempt(s, &skip, CLERK, w).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition);
    let docs = [doc("X1"), doc("D1")];
    let mut sides = vec![];
    for document in docs {
        let booked = do_it(
            s,
            w,
            &api::Request {
                document,
                ..command(p, Action::Book)
            },
        )
        .await;
        let mut rows = booked.posting.unwrap().rows;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.amount == amount("10")));
        rows.sort_by_key(|r| r.side);
        sides.push(rows.into_iter().map(|r| r.account).collect::<Vec<_>>());
    }
    sides[1].reverse();
    assert_eq!(sides[0], sides[1]);
    let view = do_it(s, w, &command(p, Action::Dashboard)).await;
    let state = view.states.iter().find(|v| v.document == docs[1]).unwrap();
    assert_eq!(state.next(), api::Next::SetOff);
    do_it(
        s,
        w,
        &api::Request {
            document: docs[0],
            other_document: docs[1],
            date: "2027-01-23".into(),
            amount: amount("10"),
            ..command(p, Action::Offset)
        },
    )
    .await;
    let view = do_it(s, w, &command(p, Action::Dashboard)).await;
    for document in docs {
        let state = view.states.iter().find(|v| v.document == document).unwrap();
        assert_eq!(state.unpaid, amount("0"));
        assert_eq!(state.phase(), api::Phase::Paid);
    }
}
