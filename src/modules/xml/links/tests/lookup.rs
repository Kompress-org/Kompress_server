use super::*;
use crate::auth::rbac;
use crate::modules::xml::grpc::XmlService;
use api::xml_server::Xml;
use sqlx::PgPool;
use tokio::sync::mpsc;

#[sqlx::test(migrations = false)]
async fn only_active_targets_count_including_retirement_through_owner(pool: PgPool) {
    use crate::table_definition::lifecycle_policy::{
        TableLifecyclePolicy, set_table_lifecycle_policy,
    };

    let (db, writer) = setup(&pool, &["xml"]).await;
    create_table(&db, "directories", &[("Title", "text")]).await;
    create_table(
        &db,
        "contacts",
        &[
            ("Scheme", "text"),
            ("Address", "text"),
            ("Directory", "link(directories)"),
        ],
    )
    .await;
    create_table(
        &db,
        "bills",
        &[
            ("Seller scheme", "text"),
            ("Seller address", "text"),
            ("Number", "numeric"),
            ("Supplier", "link(contacts)"),
        ],
    )
    .await;
    let revision = sqlx::query_scalar(
        "SELECT row_revision FROM table_definitions WHERE table_name = 'contacts'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    set_table_lifecycle_policy(
        &db,
        PROFILE,
        "contacts",
        TableLifecyclePolicy {
            owner_link_column: Some("Directory".into()),
            ..Default::default()
        },
        revision,
    )
    .await
    .unwrap();
    service::put_definition(&db, mapping(), &[supplier()], None)
        .await
        .unwrap();

    let old = insert(&db, "directories", &[("Title", "Old")]).await;
    let current = insert(&db, "directories", &[("Title", "Current")]).await;
    fn contact(directory: &str) -> [(&str, &str); 3] {
        [CONTACT[0], CONTACT[1], ("Directory", directory)]
    }
    insert(&db, "contacts", &contact(&old.to_string())).await;
    let retired = insert(&db, "contacts", &contact(&current.to_string())).await;
    let (indexer, _receiver) = mpsc::channel(32);
    for (table, id, query) in [
        (
            "contacts",
            retired,
            "SELECT row_revision FROM xml_profile.contacts WHERE id = $1",
        ),
        (
            "directories",
            old,
            "SELECT row_revision FROM xml_profile.directories WHERE id = $1",
        ),
    ] {
        let version = sqlx::query_scalar(query)
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        crate::tables_data::retire_row(
            &db,
            PROFILE,
            table,
            id,
            version,
            Some(writer.actor),
            "Retire",
            &indexer,
        )
        .await
        .unwrap();
    }
    let missing = import(&db, &writer, BILL).await.import.unwrap();
    assert_eq!(missing.unfilled_links.len(), 1);
    assert_eq!(missing.unfilled_links[0].reason(), api::XmlLinkMiss::None);
    let active = insert(&db, "contacts", &contact(&current.to_string())).await;
    let matched = import(&db, &writer, BILL).await.import.unwrap();
    assert!(matched.unfilled_links.is_empty());
    linked(&db, "bills", matched.record_id.unwrap(), "Supplier", active).await;
}

fn request<T>(actor: uuid::Uuid, value: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(value);
    request.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn target_read_grant_controls_import_and_saved_reports(pool: PgPool) {
    let (db, writer) = setup(&pool, &["xml"]).await;
    tables(&db, false).await;
    service::put_definition(&db, mapping(), &[supplier()], None)
        .await
        .unwrap();
    let kept = import(&db, &writer, BILL).await.import.unwrap();
    assert_eq!(kept.unfilled_links.len(), 1);

    let actor = writer.actor;
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('billreader', 'data', FALSE)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE users SET role = 'billreader' WHERE id = $1")
        .bind(actor)
        .execute(&pool)
        .await
        .unwrap();
    for action in [
        rbac::action::READ,
        rbac::action::UPDATE,
        rbac::action::IMPORT,
    ] {
        sqlx::query(
            "INSERT INTO role_permissions (role, object, action) VALUES ('billreader', $1, $2)",
        )
        .bind(rbac::table_object(PROFILE, "bills"))
        .bind(action)
        .execute(&pool)
        .await
        .unwrap();
    }
    if rbac::init_rbac(&pool).await.is_err() {
        rbac::reload(&pool).await.unwrap();
    }
    let (indexer_tx, _receiver) = mpsc::channel(32);
    let api = XmlService {
        db_pool: db,
        indexer_tx,
    };
    let attempt = api
        .import_xml(request(
            actor,
            api::ImportXmlRequest {
                profile_name: PROFILE.into(),
                mapping_name: "Incoming".into(),
                xml: BILL.into(),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(attempt.code(), tonic::Code::PermissionDenied);
    let list = api
        .list_xml_imports(request(
            actor,
            api::ListXmlImportsRequest {
                profile_name: PROFILE.into(),
                table_name: "bills".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list.imports.len(), 1);
    assert!(list.imports[0].unfilled_links.is_empty());
    let get = || {
        request(
            actor,
            api::GetXmlImportRequest {
                profile_name: PROFILE.into(),
                id: kept.id,
            },
        )
    };
    let read = api
        .get_xml_import(get())
        .await
        .unwrap()
        .into_inner()
        .import
        .unwrap();
    assert!(read.unfilled_links.is_empty());
    let revised = api
        .revise_xml_import(request(
            actor,
            api::ReviseXmlImportRequest {
                profile_name: PROFILE.into(),
                id: kept.id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(revised.unfilled_links.is_empty());

    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('billreader', $1, 'read')",
    )
    .bind(rbac::table_object(PROFILE, "contacts"))
    .execute(&pool)
    .await
    .unwrap();
    rbac::reload(&pool).await.unwrap();
    let visible = api
        .get_xml_import(get())
        .await
        .unwrap()
        .into_inner()
        .import
        .unwrap();
    assert_eq!(visible.unfilled_links, kept.unfilled_links);
}

#[sqlx::test(migrations = false)]
async fn missing_required_link_keeps_a_rejected_document(pool: PgPool) {
    let (db, writer) = setup(&pool, &["xml"]).await;
    create_table(&db, "contacts", &[("Scheme", "text"), ("Address", "text")]).await;
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: "bills".into(),
            columns: [
                ("Seller scheme", "text"),
                ("Seller address", "text"),
                ("Number", "numeric"),
                ("Supplier", "link(contacts)"),
            ]
            .into_iter()
            .map(|(name, kind)| ColumnDefinition {
                name: name.into(),
                field_type: kind.into(),
                required: name == "Supplier",
                ..Default::default()
            })
            .collect(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    service::put_definition(&db, mapping(), &[supplier()], None)
        .await
        .unwrap();
    let template = service::template(&db, PROFILE, "Incoming").await.unwrap();
    let (indexer, _receiver) = mpsc::channel(32);
    let response = service::import(&db, &indexer, &writer, PROFILE, &template, BILL)
        .await
        .unwrap();
    assert!(response.record.is_none());
    let kept = response.import.unwrap();
    assert_eq!(kept.outcome(), api::XmlImportOutcome::Rejected);
    assert!(kept.unfilled_links.is_empty());
    let saved = service::get_import(&db, PROFILE, kept.id, rbac::SUPERADMIN)
        .await
        .unwrap();
    assert_eq!(saved.xml, BILL);
    assert_eq!(saved.import, Some(kept));
}

#[sqlx::test(migrations = false)]
async fn spaced_iban_matches_on_the_row_and_from_its_child(pool: PgPool) {
    let (db, writer) = setup(&pool, &["xml"]).await;
    create_table(&db, "xml_bank_accounts", &[("IBAN", "iban")]).await;
    create_table(
        &db,
        "bills",
        &[("Bank", "iban"), ("Account", "link(xml_bank_accounts)")],
    )
    .await;
    create_table(
        &db,
        "items",
        &[
            ("Bill", "link(bills)"),
            ("Description", "text"),
            ("Account", "link(xml_bank_accounts)"),
        ],
    )
    .await;
    let account = insert(&db, "xml_bank_accounts", &[("IBAN", "SK3112000000198742637541")]).await;
    let layout = api::XmlMapping {
        nodes: vec![
            field("Bank", "Bank"),
            api::XmlMappingNode {
                repeat_table: "items".into(),
                ..field("Item", "Bill")
            },
            field("Item/Name", "Description"),
        ],
        ..mapping()
    };
    let rule = |table: &str, enclosing| api::XmlLinkRule {
        table_name: table.into(),
        link_column: "Account".into(),
        pairs: vec![pair("IBAN", "Bank", enclosing)],
    };
    service::put_definition(
        &db,
        layout,
        &[rule("bills", None), rule("items", Some("bills"))],
        None,
    )
    .await
    .unwrap();
    let xml =
        "<Bill><Bank>SK31 1200 0000 1987 4263 7541</Bank><Item><Name>One</Name></Item></Bill>";
    let result = import(&db, &writer, xml).await;
    assert!(result.import.unwrap().unfilled_links.is_empty());
    let rows = result.record.unwrap();
    linked(&db, "bills", rows.record_id, "Account", account).await;
    let items = rows
        .tables
        .iter()
        .find(|table| table.table_name == "items")
        .unwrap();
    linked(&db, "items", items.inserted_ids[0], "Account", account).await;
}
