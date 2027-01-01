use crate::{
    db::DatabaseContext,
    modules::xml::{
        Writer, blueprint, service,
        tests::database::{PROFILE, create_table, insert, rename, setup},
    },
};
use common::proto::kompress::{
    table_definition::{ColumnDefinition, PostTableDefinitionRequest},
    tables_data::GetTableDataRequest,
    xml as api,
};

fn field(path: &str, column: &str) -> api::XmlMappingNode {
    api::XmlMappingNode {
        path: path.into(),
        column: column.into(),
        ..Default::default()
    }
}

fn mapping() -> api::XmlMapping {
    api::XmlMapping {
        profile_name: PROFILE.into(),
        name: "Incoming".into(),
        table_name: "bills".into(),
        root_element: "Bill".into(),
        nodes: vec![
            field("Seller/@scheme", "Seller scheme"),
            field("Seller", "Seller address"),
            field("Number", "Number"),
        ],
        ..Default::default()
    }
}

fn pair(target: &str, source: &str, enclosing: Option<&str>) -> api::XmlLinkPair {
    api::XmlLinkPair {
        target_column: target.into(),
        source_column: source.into(),
        enclosing_table: enclosing.map(str::to_owned),
    }
}

fn supplier() -> api::XmlLinkRule {
    api::XmlLinkRule {
        table_name: "bills".into(),
        link_column: "Supplier".into(),
        pairs: vec![
            pair("Scheme", "Seller scheme", None),
            pair("Address", "Seller address", None),
        ],
    }
}

async fn tables(db: &DatabaseContext, global: bool) {
    crate::table_definition::post_table_definition(
        db,
        PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            global,
            table_name: "contacts".into(),
            columns: ["Scheme", "Address"]
                .into_iter()
                .map(|name| ColumnDefinition {
                    name: name.into(),
                    field_type: "text".into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    create_table(
        db,
        "bills",
        &[
            ("Seller scheme", "text"),
            ("Seller address", "text"),
            ("Number", "numeric"),
            ("Supplier", "link(contacts)"),
        ],
    )
    .await;
}

async fn import(db: &DatabaseContext, writer: &Writer, xml: &str) -> api::ImportXmlResponse {
    let template = service::template(db, PROFILE, "Incoming").await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let response = service::import(db, &indexer, writer, PROFILE, &template, xml)
        .await
        .unwrap();
    let kept = response.import.as_ref().unwrap();
    assert_eq!(kept.outcome(), api::XmlImportOutcome::Exact, "{kept:?}");
    assert!(!kept.needs_revision && kept.problems.is_empty());
    let mut connection = db.acquire().await.unwrap();
    let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
    let stored = crate::modules::xml::imports::get(&mut connection, schema, kept.id).await.unwrap();
    assert_eq!(stored.into_proto(), *kept);
    response
}

async fn linked(db: &DatabaseContext, table: &str, id: i64, column: &str, expected: i64) {
    let row = crate::tables_data::operations::get_table_data(
        db,
        GetTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap();
    assert_eq!(row.data[column], expected.to_string());
}

const BILL: &str = r#"<Bill><Seller scheme="9950">SK2020123456</Seller><Number>42</Number></Bill>"#;
const CONTACT: &[(&str, &str)] = &[("Scheme", "9950"), ("Address", "SK2020123456")];

#[sqlx::test(migrations = false)]
async fn global_supplier_matches_both_values_after_rename(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &["xml"]).await;
    tables(&db, true).await;
    let id = insert(&db, "contacts", CONTACT).await;
    insert(&db, "contacts", &[("Scheme", "other"), CONTACT[1]]).await;
    service::put_definition(&db, mapping(), &[supplier()], None)
        .await
        .unwrap();
    rename(&db, "bills", "Supplier", "Vendor").await;
    rename(&db, "bills", "Seller address", "Endpoint").await;
    let result = import(&db, &writer, BILL).await;
    assert!(result.import.unwrap().unfilled_links.is_empty());
    linked(&db, "bills", result.record.unwrap().record_id, "Vendor", id).await;
}

#[sqlx::test(migrations = false)]
async fn optional_link_misses_are_kept_separately(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &["xml"]).await;
    tables(&db, false).await;
    service::put_definition(&db, mapping(), &[supplier()], None)
        .await
        .unwrap();
    rename(&db, "contacts", "Address", "Endpoint").await;
    rename(&db, "bills", "Supplier", "Vendor").await;
    let values = &[CONTACT[0], ("Endpoint", CONTACT[1].1)];
    let deleted = insert(&db, "contacts", values).await;
    sqlx::query("UPDATE xml_profile.contacts SET deleted = TRUE WHERE id = $1")
        .bind(deleted)
        .execute(&pool)
        .await
        .unwrap();
    for reason in [api::XmlLinkMiss::None, api::XmlLinkMiss::Several] {
        let result = import(&db, &writer, BILL).await;
        let reports = result.import.unwrap().unfilled_links;
        assert_eq!(reports.len(), 1);
        let report = &reports[0];
        assert_eq!(report.reason(), reason);
        assert_eq!(report.table_name, "bills");
        assert_eq!(report.row_id, result.record.unwrap().record_id);
        assert_eq!(report.link_column, "Vendor");
        assert_eq!(report.values[1].target_column, "Endpoint");
        assert_eq!(
            report.values[1].value,
            Some(super::Cell::Text("SK2020123456".into()).to_proto())
        );
        if reason == api::XmlLinkMiss::None {
            insert(&db, "contacts", values).await;
            insert(&db, "contacts", values).await;
        }
    }
    let empty = import(&db, &writer, "<Bill><Seller>SK2020123456</Seller></Bill>").await;
    assert!(empty.import.unwrap().unfilled_links.is_empty());
}

#[sqlx::test(migrations = false)]
async fn child_matches_enclosing_seller_and_own_number_including_earlier_insert(
    pool: sqlx::PgPool,
) {
    let (db, writer) = setup(&pool, &["xml"]).await;
    tables(&db, false).await;
    create_table(
        &db,
        "refs",
        &[
            ("Parent", "link(bills)"),
            ("Original", "link(bills)"),
            ("Referenced", "numeric"),
        ],
    )
    .await;
    let mut layout = mapping();
    layout.nodes.push(api::XmlMappingNode {
        repeat_table: "refs".into(),
        ..field("Ref", "Parent")
    });
    layout.nodes.push(field("Ref/ID", "Referenced"));
    let rule = api::XmlLinkRule {
        table_name: "refs".into(),
        link_column: "Original".into(),
        pairs: vec![
            pair("Seller scheme", "Seller scheme", Some("bills")),
            pair("Seller address", "Seller address", Some("bills")),
            pair("Number", "Referenced", None),
        ],
    };
    let mut invalid = rule.clone();
    invalid.link_column = "Parent".into();
    assert!(
        service::put_definition(&db, layout.clone(), &[invalid], None)
            .await
            .is_err()
    );
    service::put_definition(&db, layout, &[rule], None)
        .await
        .unwrap();
    let original = insert(
        &db,
        "bills",
        &[
            ("Seller scheme", "A B"),
            ("Seller address", "C"),
            ("Number", "12.5"),
        ],
    )
    .await;
    insert(
        &db,
        "bills",
        &[
            ("Seller scheme", "A"),
            ("Seller address", "B C"),
            ("Number", "12.5"),
        ],
    )
    .await;
    let xml = concat!(
        r#"<Bill><Seller scheme="A B">C</Seller><Number>42</Number>"#,
        "<Ref><ID>12.50</ID></Ref><Ref><ID>42</ID></Ref><Ref><ID>9</ID></Ref></Bill>"
    );
    let result = import(&db, &writer, xml).await;
    let rows = result.record.unwrap();
    let ids = &rows
        .tables
        .iter()
        .find(|table| table.table_name == "refs")
        .unwrap()
        .inserted_ids;
    linked(&db, "refs", ids[0], "Original", original).await;
    linked(&db, "refs", ids[1], "Original", rows.record_id).await;
    let reports = result.import.unwrap().unfilled_links;
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].row_id, ids[2]);
    assert_eq!(reports[0].table_name, "refs");
}

#[sqlx::test(migrations = false)]
async fn blueprint_round_trip_and_invalid_rules(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml"]).await;
    tables(&db, false).await;
    for case in 0..4 {
        let mut rule = supplier();
        match case {
            0 => rule.pairs.clear(),
            1 => rule.pairs[0].source_column = "Number".into(),
            2 => rule.pairs[0].target_column = "Unknown".into(),
            _ => rule.link_column = "Seller address".into(),
        }
        assert!(
            service::put_definition(&db, mapping(), &[rule], None)
                .await
                .is_err()
        );
    }
    assert!(
        service::put_definition(&db, mapping(), &[supplier(), supplier()], None)
            .await
            .is_err()
    );
    let mut tx = db.begin().await.unwrap();
    let schema = service::require_enabled(&mut tx, PROFILE).await.unwrap();
    for rules in [vec![supplier()], vec![]] {
        let layout = mapping();
        let mut catalog = super::Catalog::new(schema);
        let (resolved, _) = crate::modules::xml::storage::resolve_definition(
            &mut tx,
            &mut catalog,
            &layout,
            &rules,
        )
        .await
        .unwrap();
        crate::modules::xml::storage::save(&mut tx, schema, &resolved)
            .await
            .unwrap();
        let exported = blueprint::capture(&mut tx, schema).await.unwrap();
        let json = serde_json::to_value(&exported).unwrap();
        assert_eq!(json[0].get("link_rules").is_none(), rules.is_empty());
        let decoded: Vec<blueprint::PortableMapping> = serde_json::from_value(json).unwrap();
        crate::modules::xml::storage::delete(&mut tx, schema, &layout.name)
            .await
            .unwrap();
        blueprint::apply(&mut tx, schema, PROFILE, &decoded)
            .await
            .unwrap();
        assert_eq!(
            blueprint::capture(&mut tx, schema).await.unwrap()[0].link_rules
                .iter().map(|rule| rule.to_proto()).collect::<Vec<_>>(),
            rules
        );
    }
}

#[sqlx::test(migrations = false)]
async fn csv_column_still_refuses_missing_and_ambiguous_values(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml"]).await;
    tables(&db, false).await;
    insert(&db, "contacts", CONTACT).await;
    insert(&db, "contacts", CONTACT).await;
    let mut connection = pool.acquire().await.unwrap();
    let table = super::Catalog::new(
        service::require_enabled(&mut connection, PROFILE)
            .await
            .unwrap(),
    )
    .table_by_name(&mut connection, "bills")
    .await
    .unwrap()
    .table
    .id;
    let link = super::load_link_targets(&mut connection, table)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let column = &link
        .columns
        .iter()
        .find(|(name, _)| name == "Address")
        .unwrap()
        .1;
    let mut cache = std::collections::HashMap::new();
    let mut titles = Vec::new();
    for value in ["missing", "SK2020123456"] {
        let error = crate::catalog::shared::link_paths::resolve_label(
            &mut connection,
            &link,
            std::slice::from_ref(column),
            Some("Address"),
            value,
            Some(&mut cache),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        let problem = common::grpc_error::import_row_problem(&error).unwrap();
        assert_eq!(problem.column, "Supplier");
        assert_eq!(problem.received.as_deref(), Some(value));
        titles.push(problem.title);
    }
    assert_ne!(titles[0], titles[1]);
}

mod lookup;
