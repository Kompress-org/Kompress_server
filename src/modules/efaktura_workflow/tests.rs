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
    let setup = setup::install(s, p, setup::preset(&c).unwrap(), w, seller)
        .await
        .unwrap();
    let c = Catalog::load(&mut conn, p).await.unwrap();
    let reg: i64 = sqlx::query_scalar(
        "INSERT INTO company_directory (schema_id, name, country_code)
         SELECT id, 'Buyer', 'SK' FROM schemas WHERE name = 'global' RETURNING id",
    )
    .fetch_one(&pool)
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
            (&a.number.as_ref().unwrap().name, text("2027001")),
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
                    &a.item_id.as_ref().unwrap().name,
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
    let preview = attempt(s, &request, CLERK, w)
        .await
        .unwrap()
        .preview
        .unwrap();
    assert!(
        preview
            .questions
            .iter()
            .any(|q| q.table.as_ref().is_some_and(|t| t.name == PAIRS))
    );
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
    let preview = attempt(s, &request, CLERK, w)
        .await
        .unwrap()
        .preview
        .unwrap();
    assert!(
        preview
            .questions
            .iter()
            .any(|q| q.table.as_ref().is_some_and(|t| t.name == RULES)
                && q.conditions.contains_key("Rate"))
    );
    attempt(
        s,
        &api::Request {
            profile: p.into(),
            action: Action::AddRate.into(),
            rate: "19".into(),
            category: "S".into(),
            apply: true,
            ..Default::default()
        },
        CLERK,
        w,
    )
    .await
    .unwrap();
    insert(s, w, &c, &role(PARTIES), &[("Firma", link(reg))]).await;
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
    assert_eq!(ids.len(), 9);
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
    for (i, line) in data.rows(id(LINES)).unwrap().iter().enumerate() {
        assert_eq!(c.read(line, "Seller item ID").unwrap(), text(100 + i));
    }
    request.sent = ids[0];
    request.action = Action::Differences.into();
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
    request.action = Action::Discard.into();
    attempt(s, &request, CLERK, w).await.unwrap();
    let exported = td::export_profile_blueprint(
        &s.db,
        proto::ExportProfileBlueprintRequest {
            profile_name: p.into(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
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
        assert_ne!(copy.orders, setup.orders);
        assert_eq!(invoice::mapping(&copy).unwrap().source, copy.orders);
    }
    purchase(s, w, &c, setup.clone(), seller).await;
    advances(s, w, &c, &setup, order, buyer).await;
}
async fn purchase(
    s: &grpc::Service,
    w: &Writer,
    c: &Catalog,
    mut settings: api::Settings,
    own: i64,
) {
    let p = c.profile.as_str();
    let supplier = insert(s, w, c, &role(PARTIES), &[("Nazov", text("Paper mill"))]).await;
    let eur = |v: &str| Cell::Money(common::iso_money::money_from_strings("EUR", v).unwrap());
    let bill = insert(
        s,
        w,
        c,
        &role(RECEIVED),
        &[
            ("Number", text("R88")),
            ("Issue date", Cell::Temporal("2027-01-03".into())),
            ("Type code", text("380")),
            ("Seller", link(supplier)),
            ("Seller country", text("SK")),
            ("Buyer", link(own)),
            ("Currency code", text("EUR")),
            ("Tax inclusive total", eur("100")),
            ("Payable amount", eur("100")),
        ],
    )
    .await;
    let mut r = api::Request {
        profile: p.into(),
        action: Action::Take.into(),
        received: bill,
        apply: true,
        ..Default::default()
    };
    let doc = attempt(s, &r, CLERK, w).await.unwrap().ids[0];
    r.profile = "fiscal_two".into();
    assert!(attempt(s, &r, CLERK, w).await.is_err());
    r.action = Action::Pay.into();
    r.document = doc;
    r.date = "2027-01-09".into();
    for (year, v) in [(p, "60"), ("fiscal_two", "40")] {
        r.profile = year.into();
        r.amount = Some(common::iso_money::money_to_proto(
            &common::iso_money::money_from_strings("EUR", v).unwrap(),
        ));
        attempt(s, &r, CLERK, w).await.unwrap();
    }
    let mut conn = s.db.acquire().await.unwrap();
    let id = c.get(&role(DOCS)).unwrap().id;
    let data = c
        .snapshot(&mut conn, CLERK, &[id].into(), &[])
        .await
        .unwrap();
    assert_eq!(
        c.read(data.row(id, doc).unwrap(), "Unpaid")
            .unwrap()
            .to_string(),
        "0.00"
    );
    for profile in [p, "fiscal_two"] {
        let dashboard = attempt(
            s,
            &api::Request {
                profile: profile.into(),
                action: Action::Dashboard.into(),
                ..Default::default()
            },
            CLERK,
            w,
        )
        .await
        .unwrap();
        let state = dashboard.states.iter().find(|r| r.document == doc).unwrap();
        assert_eq!(state.payments.len(), 2);
        let balance = need(&state.unpaid).unwrap();
        assert_eq!(balance.currency, "EUR");
        assert_eq!(balance.amount, "0.00");
    }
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
    for account in ["321", "501"] {
        insert(s, w, c, chart, &[(&field.display_name, text(account))]).await;
    }
    let template: i64 = sqlx::query_scalar(
        "INSERT INTO post_templates (schema_id, name, target_table_id, active)
         VALUES ($1, 'Materials', $2, true) RETURNING id",
    )
    .bind(schema)
    .bind(need(&settings.entries).unwrap().id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO post_inputs (schema_id, template_id, key, label, kind)
         VALUES ($1, $2, 'gross', 'Gross', 'money')",
    )
    .bind(schema)
    .bind(template)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO post_lines (schema_id, template_id, ordinal, account, side, amount_kind, amount_input)
         VALUES ($1, $2, 1, '501', 'debit', 'input', 'gross'),
                ($1, $2, 2, '321', 'credit', 'rest', NULL)",
    )
    .bind(schema).bind(template).execute(&mut *conn).await.unwrap();
    settings.mappings.push(api::NamedMapping {
        name: "cost".into(),
        purpose: api::Purpose::Booking.into(),
        mapping: Some(Mapping {
            source: Some(role(RECEIVED)),
            steps: vec![Step {
                assignments: vec![Assignment {
                    input: "gross".into(),
                    value: Some(starter::read(&column(
                        &role(RECEIVED),
                        "Tax inclusive total",
                    ))),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }),
    });
    settings.rules.push(api::BookingRule {
        direction: api::Direction::Purchase.into(),
        received: true,
        type_code: "380".into(),
        mapping: "cost".into(),
        template: "Materials".into(),
        payment: false,
    });
    let item_name = need(&need(&settings.warehouse).unwrap().item_name).unwrap();
    let item = insert(
        s,
        w,
        c,
        need(&settings.items).unwrap(),
        &[(&item_name.name, text("Paper"))],
    )
    .await;
    blueprint::save(&mut conn, schema, p, settings)
        .await
        .unwrap();
    r.profile = p.into();
    r.action = Action::Book.into();
    r.apply = false;
    assert_eq!(
        attempt(s, &r, CLERK, w)
            .await
            .unwrap()
            .posting
            .unwrap()
            .rows
            .len(),
        2
    );
    r.apply = true;
    r.booking = attempt(s, &r, CLERK, w).await.unwrap().ids[0];
    assert!(attempt(s, &r, CLERK, w).await.is_err());
    r.action = Action::Undo.into();
    attempt(s, &r, CLERK, w).await.unwrap();
    r.action = Action::Receive.into();
    for i in 1..=2 {
        r.line = insert(
            s,
            w,
            c,
            &role(INLINES),
            &[
                ("Invoice", link(bill)),
                ("Item", text("Paper")),
                ("Quantity", Cell::Decimal(2.into())),
                ("Unit price", eur("25")),
                ("Currency code", text("EUR")),
                ("Line ID", text(i)),
            ],
        )
        .await;
        r.item = if i == 1 { item } else { 0 };
        let received = attempt(s, &r, CLERK, w).await.unwrap();
        assert_eq!(received.item, item);
        assert_eq!(received.ids.len(), if i == 1 { 4 } else { 3 });
        assert!(attempt(s, &r, CLERK, w).await.is_err());
    }
}
async fn advances(
    s: &grpc::Service,
    w: &Writer,
    c: &Catalog,
    settings: &api::Settings,
    order: i64,
    buyer: i64,
) {
    let mut conn = s.db.acquire().await.unwrap();
    let rule = c.get(&role(RULES)).unwrap().id;
    let data = c
        .snapshot(&mut conn, CLERK, &[rule].into(), &[])
        .await
        .unwrap();
    let standard = data
        .rows(rule)
        .unwrap()
        .iter()
        .find(|r| c.read(r, "Rate").unwrap().to_string() == "23")
        .unwrap();
    let r = api::Request {
        profile: c.profile.clone(),
        action: Action::Advance.into(),
        order,
        number: "A37".into(),
        parts: vec![api::AdvancePart {
            rule: standard.id,
            base: Some(common::iso_money::money_to_proto(
                &common::iso_money::money_from_strings("EUR", "5").unwrap(),
            )),
        }],
        apply: true,
        ..Default::default()
    };
    let advance = attempt(s, &r, CLERK, w).await.unwrap().ids[0];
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
        need(&settings.orders).unwrap().name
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
                Cell::Money(common::iso_money::money_from_strings("EUR", "10").unwrap()),
            ),
            (&need(&a.rate).unwrap().name, Cell::Decimal(23.into())),
        ],
    )
    .await;
    let final_id = attempt(
        s,
        &api::Request {
            profile: p.into(),
            action: Action::Create.into(),
            order,
            deduct: vec![advance],
            apply: true,
            ..Default::default()
        },
        CLERK,
        w,
    )
    .await
    .unwrap()
    .ids[0];
    let data = catalog
        .snapshot(&mut conn, CLERK, &[sent].into(), &[])
        .await
        .unwrap();
    for id in [final_id, advance] {
        assert_eq!(
            catalog
                .read(data.row(sent, id).unwrap(), "Counted amount")
                .unwrap()
                .to_string(),
            "6.15"
        );
    }
}
