use super::*;
use crate::{auth::rbac::SUPERADMIN, table_definition as td};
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
    let reg:i64=sqlx::query_scalar("INSERT INTO company_directory (schema_id,name,country_code) SELECT id,'Buyer','SK' FROM schemas WHERE name='global' RETURNING id").fetch_one(&pool).await.unwrap();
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
            &[(
                &warehouse.item_name.as_ref().unwrap().name,
                text(format!("Product {i}")),
            )],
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
    let preview = attempt(s, &request, SUPERADMIN, w)
        .await
        .unwrap()
        .preview
        .unwrap();
    assert!(!preview.questions.is_empty());
    insert(s, w, &c, &role(PARTIES), &[("Firma", link(reg))]).await;
    request.apply = true;
    assert!(attempt(s, &request, "no_access", w).await.is_err());
    let ids = attempt(s, &request, SUPERADMIN, w).await.unwrap().ids;
    assert_eq!(ids.len(), 9);
    assert!(attempt(s, &request, SUPERADMIN, w).await.is_err());
    let id = |name| c.get(&role(name)).unwrap().id;
    let data = c
        .snapshot(
            &mut conn,
            SUPERADMIN,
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
    request.sent = ids[0];
    request.action = Action::Differences.into();
    request.apply = false;
    assert!(
        attempt(s, &request, SUPERADMIN, w)
            .await
            .unwrap()
            .preview
            .unwrap()
            .questions
            .is_empty()
    );
    request.action = Action::Refill.into();
    request.apply = true;
    attempt(s, &request, SUPERADMIN, w).await.unwrap();
    request.action = Action::Discard.into();
    attempt(s, &request, SUPERADMIN, w).await.unwrap();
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
}
