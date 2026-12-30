use super::*;
use crate::{
    auth::rbac,
    modules::{
        connect_tables::{ID, SetupService},
        xml::tests::database::{self, PROFILE},
    },
};
use api::connect_tables_setup_server::ConnectTablesSetup;
use serde_json::json;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

fn rule(name: &str) -> Value {
    json!({
        "name": name, "source": {"name": "documents"},
        "groups": [{"key": "record", "main": "entry", "targets": [{
            "key": "entry", "table": {"name": "entries"}, "can_create": true,
            "pairs": [{"column": {"name": "Reference"}, "value": {"kind": {
                "Source": {"table": {"name": "documents"}, "name": "Number"}
            }}}]
        }]}]
    })
}

fn source(rules: Vec<Value>) -> api::ConnectionsImportRequest {
    api::ConnectionsImportRequest {
        profile: PROFILE.into(),
        json: json!({
            "format": "kompress-table-connections", "version": 1, "table_connections": rules
        }).to_string(),
    }
}

fn request<T>(actor: Uuid, value: T) -> Request<T> {
    let mut request = Request::new(value);
    request.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: actor, exp: i64::MAX, iat: 0, epoch: 0,
    });
    request
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn connection_files_require_management_and_explicit_replacement(pool: PgPool) {
    let (db, writer) = database::setup(&pool, &[ID]).await;
    database::create_table(&db, "documents", &[("Number", "text")]).await;
    database::create_table(&db, "entries", &[("Reference", "text")]).await;
    if rbac::init_rbac(&pool).await.is_err() {
        rbac::reload(&pool).await.unwrap();
    }
    let service = SetupService { db };
    let actor = writer.actor;
    let mut following = rule("Two");
    following["follow"] = json!(true);
    let file = source(vec![rule("One"), following]);
    let subset = api::ExportConnectionsRequest { profile: PROFILE.into(), names: vec!["Two".into()] };
    let mut approval = api::ApplyConnectionsImportRequest {
        source: Some(file.clone()),
        create: vec!["One".into(), "Two".into()],
        ..Default::default()
    };
    assert_eq!(service.export_connections(request(actor, subset.clone())).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(service.plan_connections_import(request(actor, file.clone())).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(service.import_connections(request(actor, approval.clone())).await.unwrap_err().code(), Code::PermissionDenied);
    sqlx::query("UPDATE users SET role = 'admin' WHERE id = $1")
        .bind(actor).execute(&pool).await.unwrap();
    let review = service.plan_connections_import(request(actor, file)).await.unwrap().into_inner();
    assert_eq!(review.items.len(), 2);
    assert!(review.items.iter().all(|item| item.action() == Action::Create));
    approval.digest = review.digest;
    service.import_connections(request(actor, approval)).await.unwrap();

    let output = service.export_connections(request(actor, subset)).await.unwrap().into_inner();
    let json: Value = serde_json::from_str(&output.json).unwrap();
    assert_eq!(json["format"], FORMAT);
    assert_eq!(json["version"], VERSION);
    assert_eq!(json["table_connections"].as_array().unwrap().len(), 1);
    let mut exported = json["table_connections"][0].clone();
    assert_eq!(exported["name"], "Two");
    assert!(exported.get("profile").is_none() && exported.get("revision").is_none());
    assert!(exported["source"].get("id").is_none());
    assert!(exported["groups"][0]["targets"][0]["pairs"][0]["column"].get("id").is_none());
    let mut tx = service.db.begin().await.unwrap();
    let again = api::ConnectionsImportRequest { profile: PROFILE.into(), json: output.json };
    assert_eq!(plan(&mut tx, &again).await.unwrap().items[0].action(), Action::Unchanged);
    drop(tx);

    exported["follow"] = json!(false);
    exported["groups"][0]["label"] = json!("Updated");
    let change = source(vec![exported, rule("Three")]);
    let review = service.plan_connections_import(request(actor, change.clone())).await.unwrap().into_inner();
    assert_eq!(review.items[0].action(), Action::Replace);
    assert_eq!(review.items[0].detail, crate::i18n::text("server-connect-detach"));
    let mut approval = api::ApplyConnectionsImportRequest {
        source: Some(change), digest: review.digest,
        create: vec!["Three".into(), "Two".into()], replace: vec![],
    };
    assert_eq!(service.import_connections(request(actor, approval.clone())).await.unwrap_err().code(), Code::InvalidArgument);
    approval.create.clear();
    approval.replace.push("Two".into());
    service.import_connections(request(actor, approval.clone())).await.unwrap();
    assert_eq!(service.import_connections(request(actor, approval)).await.unwrap_err().code(), Code::FailedPrecondition);
    let mut tx = service.db.begin().await.unwrap();
    let schema = enabled(&mut tx, PROFILE).await.unwrap();
    let saved = storage::read(&mut tx, schema, None).await.unwrap();
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[0].name, "One");
    assert_eq!(saved[1].groups[0].label, "Updated");
}

#[sqlx::test(migrations = false)]
async fn file_transfer_rejects_fixed_record_ids_but_keeps_dynamic_links(pool: PgPool) {
    let (db, _) = database::setup(&pool, &[ID]).await;
    database::create_table(&db, "firms", &[("Name", "text")]).await;
    database::create_table(&db, "documents", &[("Number", "text"), ("Firm", "link(firms)")]).await;
    database::create_table(&db, "entries", &[("Reference", "text"), ("Firm", "link(firms)")]).await;
    let id = database::insert(&db, "firms", &[("Name", "Local supplier")]).await;
    let mut fixed = rule("Local supplier");
    fixed["groups"][0]["targets"][0]["pairs"][0] = json!({
        "column": {"name": "Firm"},
        "value": {"kind": {"First": {"values": [
            {"kind": {"Fixed": {"kind": {"Link": {"id": id}}}}}
        ]}}}
    });
    let mut filtered = rule("Only this supplier");
    filtered["conditions"] = json!([{"column": {"name": "Firm"}, "values": [id.to_string()]}]);
    let mut dynamic = rule("Use supplier on document");
    dynamic["conditions"] = json!([{"column": {"name": "Firm"}, "filled": true}]);
    dynamic["groups"][0]["targets"][0]["pairs"][0] = json!({
        "column": {"name": "Firm"},
        "value": {"kind": {"Source": {"table": {"name": "documents"}, "name": "Firm"}}}
    });
    let mut tx = db.begin().await.unwrap();
    let rules = vec![fixed, filtered, dynamic];
    let preview = plan(&mut tx, &source(rules.clone())).await.unwrap();
    assert_eq!(preview.items[0].action(), Action::Invalid);
    assert_eq!(preview.items[1].action(), Action::Invalid);
    assert_eq!(preview.items[2].action(), Action::Create);
    for rule in rules {
        let mut def: api::Connection = serde_json::from_value(rule).unwrap();
        def.profile = PROFILE.into();
        let name = def.name.clone();
        crate::modules::connect_tables::setup::put(&mut tx, def, "").await.unwrap();
        let result = export(&mut tx, &api::ExportConnectionsRequest {
            profile: PROFILE.into(), names: vec![name.clone()],
        }).await;
        if name == "Use supplier on document" {
            assert!(result.is_ok());
        } else {
            assert_eq!(result.unwrap_err().message(), problem("server-connect-file-record", &name).message());
        }
    }
}

#[sqlx::test(migrations = false)]
async fn renamed_copy_invalidates_an_earlier_create_preview(pool: PgPool) {
    let (db, _) = database::setup(&pool, &[ID]).await;
    database::create_table(&db, "documents", &[("Number", "text")]).await;
    database::create_table(&db, "entries", &[("Reference", "text")]).await;
    let incoming = source(vec![rule("Original")]);
    let mut tx = db.begin().await.unwrap();
    let preview = plan(&mut tx, &incoming).await.unwrap();
    assert!(preview.items[0].duplicate_of.is_empty());
    tx.commit().await.unwrap();

    let saved = source(vec![rule("Renamed")]);
    crate::modules::connect_tables::setup::tests::import_connections(&db, PROFILE, saved.json, 1).await;
    let mut tx = db.begin().await.unwrap();
    let updated = plan(&mut tx, &incoming).await.unwrap();
    assert_eq!(updated.items[0].duplicate_of, "Renamed");
    assert_eq!(updated.items[0].action(), Action::Create);
    let mut request = api::ApplyConnectionsImportRequest {
        source: Some(incoming), digest: preview.digest, create: vec!["Original".into()], replace: vec![],
    };
    assert_eq!(apply(&mut tx, &request).await.unwrap_err().code(), Code::FailedPrecondition);
    request.digest = updated.digest;
    apply(&mut tx, &request).await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn connection_files_preserve_links_added_after_review(pool: PgPool) {
    let (db, _) = database::setup(&pool, &[ID]).await;
    database::create_table(&db, "documents", &[("Number", "text")]).await;
    database::create_table(&db, "entries", &[("Reference", "text"), ("Document", "link(documents)")]).await;
    let mut linked = rule("Linked");
    linked["groups"][0]["link_back"] = json!({"name": "Document"});
    let initial = source(vec![linked]);
    crate::modules::connect_tables::setup::tests::import_connections(&db, PROFILE, initial.json, 1).await;

    let change = source(vec![rule("New"), rule("Linked")]);
    let mut tx = db.begin().await.unwrap();
    let preview = plan(&mut tx, &change).await.unwrap();
    assert_eq!(preview.items[1].action(), Action::Replace);
    tx.commit().await.unwrap();

    let id = database::insert(&db, "documents", &[("Number", "A")]).await;
    database::insert(&db, "entries", &[("Reference", "A"), ("Document", &id.to_string())]).await;
    let mut tx = db.begin().await.unwrap();
    let blocked = plan(&mut tx, &change).await.unwrap();
    assert_eq!(blocked.items[1].action(), Action::Invalid);
    let result = apply(&mut tx, &api::ApplyConnectionsImportRequest {
        source: Some(change), digest: preview.digest,
        create: vec!["New".into()], replace: vec!["Linked".into()],
    }).await.unwrap_err();
    assert_eq!(result.code(), Code::FailedPrecondition);
    let schema = enabled(&mut tx, PROFILE).await.unwrap();
    let saved = storage::read(&mut tx, schema, None).await.unwrap();
    assert_eq!(saved.len(), 1);
    assert!(saved[0].groups[0].link_back.is_some());
}

#[sqlx::test(migrations = false)]
async fn connection_files_validate_names_and_references_before_writing(pool: PgPool) {
    let (db, _) = database::setup(&pool, &[ID]).await;
    database::create_table(&db, "documents", &[("Number", "text")]).await;
    database::create_table(&db, "entries", &[("Reference", "text")]).await;
    let mut tx = db.begin().await.unwrap();
    let oversized = api::ConnectionsImportRequest { profile: PROFILE.into(), json: " ".repeat(MAX_FILE_BYTES + 1) };
    assert_eq!(plan(&mut tx, &oversized).await.unwrap_err().code(), Code::ResourceExhausted);
    for json in ["{}", r#"{"format":"kompress-table-connections","version":2,"table_connections":[]}"#,
        include_str!("../../review/tests/parcels.json")] {
        let file = api::ConnectionsImportRequest { profile: PROFILE.into(), json: json.into() };
        assert_eq!(plan(&mut tx, &file).await.unwrap_err().code(), Code::InvalidArgument);
    }
    let duplicate = source(vec![rule("Same"), rule("SAME")]);
    assert_eq!(plan(&mut tx, &duplicate).await.unwrap_err().code(), Code::InvalidArgument);

    let mut valid = rule("Valid");
    valid["source"]["id"] = json!(99999);
    valid["revision"] = json!(99);
    valid["profile"] = json!("another_profile");
    let mut missing = rule("Missing");
    missing["groups"][0]["link_back"] = json!({"name": "No such column"});
    let mut unknown = rule("Unknown");
    unknown["groups"][0]["targets"][0]["create_it"] = json!(true);
    let mut physical = rule("Physical");
    physical["groups"][0]["targets"][0]["pairs"][0]["column"]["name"] = json!("c1");
    let mut repeated = rule("Repeated");
    let pairs = repeated["groups"][0]["targets"][0]["pairs"].as_array_mut().unwrap();
    let mut second = pairs[0].clone();
    second["column"]["name"] = json!("REFERENCE");
    pairs.push(second);
    let file = source(vec![valid, missing, unknown, physical, repeated]);
    let review = plan(&mut tx, &file).await.unwrap();
    assert_eq!(review.items[0].action(), Action::Create);
    assert!(review.items[1..].iter().all(|item| item.action() == Action::Invalid && !item.detail.is_empty()));
    let mut approval = api::ApplyConnectionsImportRequest {
        source: Some(file), digest: review.digest, create: vec![], replace: vec![],
    };
    let schema = enabled(&mut tx, PROFILE).await.unwrap();
    for names in [vec![], vec!["Valid", "Missing"], vec!["Valid", "Valid"], vec!["Absent"]] {
        approval.create = names.into_iter().map(String::from).collect();
        assert_eq!(apply(&mut tx, &approval).await.unwrap_err().code(), Code::InvalidArgument);
        assert!(storage::read(&mut tx, schema, None).await.unwrap().is_empty());
    }
    approval.create = vec!["Valid".into()];
    apply(&mut tx, &approval).await.unwrap();
    let saved = storage::read(&mut tx, schema, None).await.unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].name, "Valid");
    assert_eq!(saved[0].profile, PROFILE);
}
