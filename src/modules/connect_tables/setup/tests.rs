use super::*;
use crate::{
    catalog::{repo::tables, shared::table_data_state::table_has_rows},
    modules::xml::tests::database::{self, PROFILE},
    table_definition as td,
};
use common::proto::kompress::table_definition as proto;
use sqlx::PgPool;
use uuid::Uuid;

pub(in crate::modules::connect_tables) async fn import(db: &DatabaseContext, profile: &str, json: String, actor: Uuid) {
    let plan = td::plan_profile_blueprint_import(
        db,
        proto::PlanProfileBlueprintImportRequest {
            target_profile_name: profile.into(),
            blueprint_json: json.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{profile}: {:?}", plan.actions);
    td::import_profile_blueprint(
        db,
        proto::ImportProfileBlueprintRequest {
            target_profile_name: profile.into(),
            blueprint_json: json,
            expected_plan_sha256: plan.plan_sha256,
            ..Default::default()
        },
        actor,
    )
    .await
    .unwrap();
}

pub(in crate::modules::connect_tables) async fn import_connections(
    db: &DatabaseContext,
    profile: &str,
    json: String,
    expected: usize,
) {
    let mut tx = db.begin().await.unwrap();
    let source = api::ConnectionsImportRequest { profile: profile.into(), json };
    let plan = files::plan(&mut tx, &source).await.unwrap();
    assert_eq!(plan.items.len(), expected);
    for item in &plan.items {
        assert_eq!(item.action, api::ConnectionImportAction::Create as i32, "{item:?}");
    }
    let names: Vec<_> = plan.items.into_iter().map(|item| item.name).collect();
    files::apply(&mut tx, &api::ApplyConnectionsImportRequest {
        source: Some(source),
        digest: plan.digest,
        create: names.clone(),
        replace: Vec::new(),
    }).await.unwrap();
    let file = files::export(&mut tx, &api::ExportConnectionsRequest {
        profile: profile.into(), names,
    }).await.unwrap();
    let again = files::plan(&mut tx, &api::ConnectionsImportRequest {
        profile: profile.into(), json: file.json,
    }).await.unwrap();
    assert_eq!(again.items.len(), expected);
    for item in again.items {
        assert_eq!(item.action(), api::ConnectionImportAction::Unchanged, "{item:?}");
    }
    tx.commit().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn blueprint_exports_keep_the_module_without_embedding_connections(pool: PgPool) {
    let (db, writer) = database::setup(&pool, &[]).await;
    import(&db, "original", include_str!("../review/tests/parcels.json").into(), writer.actor).await;
    let mut conn = pool.acquire().await.unwrap();
    let schema = enabled(&mut conn, "original").await.unwrap();
    let saved = load(&mut conn, schema, "Labels").await.unwrap();
    let connections = files::export(&mut conn, &api::ExportConnectionsRequest {
        profile: "original".into(),
        names: vec![saved.name.clone()],
    }).await.unwrap();
    drop(conn);

    for partial in [true, false] {
        let export = td::export_profile_blueprint(&db, proto::ExportProfileBlueprintRequest {
            profile_name: "original".into(),
            table_names: if partial { vec!["labels".into()] } else { Vec::new() },
        }).await.unwrap();
        let file: serde_json::Value = serde_json::from_str(&export.blueprint_json).unwrap();
        assert!(file["profile"].get("table_connections").is_none());
        assert_eq!(file["modules"], serde_json::json!([super::super::ID]));
        if partial {
            assert_eq!(file["tables"].as_array().unwrap().len(), 1);
            assert_eq!(file["tables"][0]["name"], "labels");
        } else {
            import(&db, "restored", export.blueprint_json, writer.actor).await;
        }
    }
    let mut conn = pool.acquire().await.unwrap();
    let restored = enabled(&mut conn, "restored").await.unwrap();
    assert!(storage::read(&mut conn, restored, None).await.unwrap().is_empty());
    drop(conn);
    import_connections(&db, "restored", connections.json, 1).await;
    let mut conn = pool.acquire().await.unwrap();
    let rebound = load(&mut conn, restored, "Labels").await.unwrap();
    assert_ne!(saved.source, rebound.source);
    assert_eq!(blueprint::portable(saved).unwrap(), blueprint::portable(rebound).unwrap());
}

#[sqlx::test(migrations = false)]
async fn only_full_exports_include_shared_tables_reached_through_connections(pool: PgPool) {
    let (db, writer) = database::setup(&pool, &[]).await;
    let mut profile: serde_json::Value = serde_json::from_str(include_str!("../review/tests/parcels.json")).unwrap();
    let rules = profile["profile"]["table_connections"].as_array_mut().unwrap();
    rules.retain(|rule| rule["name"] == "Labels");
    rules[0]["groups"][0]["targets"][0]["table"]["global"] = true.into();
    profile["tables"] = serde_json::json!([
        {"name": "issues", "columns": [{"name": "Customer", "field_type": "text"}]},
        {"name": "labels", "global": true, "columns": [
            {"name": "Customer", "field_type": "text"},
            {"name": "Partner", "field_type": "link(partners)"}
        ]},
        {"name": "partners", "global": true, "columns": [{"name": "Name", "field_type": "text"}]},
        {"name": "unrelated", "global": true, "columns": [{"name": "Name", "field_type": "text"}]}
    ]);
    import(&db, "original", profile.to_string(), writer.actor).await;

    for full in [false, true] {
        let export = td::export_profile_blueprint(&db, proto::ExportProfileBlueprintRequest {
            profile_name: "original".into(),
            table_names: if full { Vec::new() } else { vec!["issues".into()] },
        }).await.unwrap();
        let file: serde_json::Value = serde_json::from_str(&export.blueprint_json).unwrap();
        assert!(file["profile"].get("table_connections").is_none());
        let tables = file["tables"].as_array().unwrap();
        let shared = |name: &str| tables.iter().any(|t| t["global"] == true && t["name"] == name);
        assert_eq!(shared("labels"), full);
        assert_eq!(shared("partners"), full);
        assert!(!shared("unrelated"));
    }
}

fn memory(def: &api::Connection) -> &api::Remember {
    def.groups
        .iter()
        .flat_map(|group| &group.targets)
        .find_map(|t| t.remember.as_ref())
        .unwrap()
}

async fn renamed(db: &DatabaseContext, profile: &str, column: &api::Column) {
    let table = column.table.as_ref().unwrap();
    let revision = tables::row_revision_by_id(db.pool(), table.id)
        .await
        .unwrap()
        .unwrap();
    let columns: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(table.id).fetch_all(db.pool()).await.unwrap();
    td::set_column_presentation(
        db,
        proto::SetColumnPresentationRequest {
            profile_name: profile.into(),
            table_name: table.name.clone(),
            expected_row_version: revision,
            columns: columns
                .into_iter()
                .map(|(column_id, alias)| proto::ColumnPresentation {
                    column_id,
                    alias: if column_id == column.id {
                        "Renamed input".into()
                    } else {
                        alias
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires the private fiscal blueprint supplied by CONNECT_ERP"]
async fn receipt_connection_on_erp_blueprint(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), receipt_roundtrip(pool))
        .await
        .unwrap();
}

pub(in crate::modules::connect_tables) fn only_tables(
    blueprint: &mut serde_json::Value,
    names: &std::collections::HashSet<&str>,
) {
    blueprint["tables"]
        .as_array_mut()
        .unwrap()
        .retain(|table| names.contains(table["name"].as_str().unwrap()));
    blueprint["profile"] = serde_json::json!({"is_active":true});
    blueprint["module_tables"] = serde_json::json!([]);
    blueprint["modules"] = serde_json::json!([super::super::ID]);
}

pub(in crate::modules::connect_tables) fn invoice_preset(name: &str) -> serde_json::Value {
    let mut preset: serde_json::Value = serde_json::from_str(include_str!(
        "../../einvoicing/presets/sk_efaktura_peppol_bis3.json"
    ))
    .unwrap();
    preset["profile"]["xml_mappings"].as_array_mut().unwrap().retain(|m| m["name"] == name);
    preset
}

pub(in crate::modules::connect_tables) fn year_file() -> serde_json::Value {
    let path = std::env::var("CONNECT_ERP").unwrap();
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

pub(in crate::modules::connect_tables) async fn import_year(
    db: &DatabaseContext,
    actor: Uuid,
    year: &str,
    selected: Option<&api::Connection>,
) {
    // Keep the received invoice mapping and its ordinary tables. Outbound
    // formats, delivery channels and the sender's address book are unrelated.
    let mut received = invoice_preset("Peppol invoice (received)");
    received["profile"]["xml_mappings"][0].as_object_mut().unwrap().remove("link_rules");
    received["profile"]
        .as_object_mut()
        .unwrap()
        .remove("einvoicing");
    received["modules"] = serde_json::json!(["company_directory", "xml"]);
    let tables = received["tables"].as_array_mut().unwrap();
    tables.retain(|t| t["name"].as_str().unwrap().starts_with("received_"));
    let invoices = tables
        .iter_mut()
        .find(|t| t["name"] == "received_invoices")
        .unwrap();
    invoices["columns"].as_array_mut().unwrap()
        .retain(|c| !matches!(c["name"].as_str(), Some("Seller" | "Buyer")));
    let mut blueprint = year_file();
    // The connection from an order has its own test, its invoice tables are not here.
    blueprint["profile"]["table_connections"].as_array_mut().unwrap()
        .retain(|c| c["source"]["global"] == true);
    if selected.is_none() {
        // The company directory is there, the invoice tables are not yet.
        let mut directory = received.clone();
        directory["modules"] = serde_json::json!(["company_directory"]);
        directory["profile"] = serde_json::json!({"is_active":true});
        directory["tables"] = serde_json::json!([]);
        import(db, "global", directory.to_string(), actor).await;
        let plan = td::plan_profile_blueprint_import(
            db,
            proto::PlanProfileBlueprintImportRequest {
                target_profile_name: year.into(),
                blueprint_json: blueprint.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(!plan.can_import);
        assert!(plan.actions.iter().any(|item| {
            item.action == "conflict" && item.resource == "global/received_lines"
        }));
    }
    import(db, "global", received.to_string(), actor).await;
    // Round-tripping imports three years in a single test. Keep the actual
    // table definitions, without provisioning unrelated modules each time.
    // Review and approval use the complete fiscal profile.
    if let Some(def) = selected {
        let names = def
            .groups
            .iter()
            .flat_map(|group| &group.targets)
            .map(|target| target.table.as_ref().unwrap().name.as_str())
            .collect::<std::collections::HashSet<_>>();
        only_tables(&mut blueprint, &names);
        // Saving the connection adds the link back and the remembered table.
        let back = &def.groups[1].link_back.as_ref().unwrap().name;
        for table in blueprint["tables"].as_array_mut().unwrap() {
            table["columns"].as_array_mut().unwrap().retain(|c| c["name"] != back.as_str());
        }
    }
    import(db, year, blueprint.to_string(), actor).await;
}

async fn receipt_roundtrip(pool: PgPool) {
    let (db, writer) = database::setup(&pool, &[]).await;
    let year = "year_one";
    let mut def: api::Connection =
        serde_json::from_value(year_file()["profile"]["table_connections"][0].take()).unwrap();
    import_year(&db, writer.actor, year, Some(&def)).await;
    let mut tx = db.begin().await.unwrap();
    let schema = enabled(&mut tx, year).await.unwrap();
    def.profile = year.into();
    let catalog = Catalog::resolve(&mut tx, schema, &mut def, Mode::Put)
        .await
        .unwrap();
    validate::check(&def, &catalog).unwrap();
    assert_eq!(memory(&def).table.as_ref().unwrap().id, 0);
    assert_eq!(def.groups[1].link_back.as_ref().unwrap().id, 0);
    let mut wrong = def.clone();
    wrong.groups[1].targets[2].pairs.remove(0);
    assert_eq!(
        put(&mut tx, wrong, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut wrong = def.clone();
    wrong.groups[1].targets[0].remember.as_mut().unwrap().inputs[0].ask = "unknown".into();
    assert_eq!(
        put(&mut tx, wrong, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut wrong = def.clone();
    wrong.groups[1].targets[1].pairs[1]
        .value
        .as_mut()
        .unwrap()
        .kind = Some(api::value::Kind::Row("receipt".into()));
    assert_eq!(
        put(&mut tx, wrong, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut nested = def.clone();
    let number = nested.groups[1].targets[1].pairs[3].value.clone().unwrap();
    let Some(api::value::Kind::Ask(vat)) = &mut nested.groups[1].targets[1].pairs[2]
        .value
        .as_mut()
        .unwrap()
        .kind
    else {
        panic!()
    };
    vat.initial = Some(Box::new(number));
    assert_eq!(
        put(&mut tx, nested, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let saved = put(&mut tx, def, "").await.unwrap();
    assert!(saved.revision > 0);
    assert!(saved.groups[1].link_back.as_ref().unwrap().id > 0);
    assert!(memory(&saved).table.as_ref().unwrap().id > 0);
    let global = saved.conditions[0].column.as_ref().unwrap();
    let guards = crate::capabilities::registry()
        .column_restrictions(&mut tx, global.table.as_ref().unwrap().id)
        .await
        .unwrap();
    assert!(guards[&global.id].remove_error.is_some());
    tx.commit().await.unwrap();

    let input = memory(&saved).inputs[0].column.as_ref().unwrap();
    renamed(&db, year, input).await;
    let mut conn = pool.acquire().await.unwrap();
    let current = load(&mut conn, schema, &saved.name).await.unwrap();
    let renamed = memory(&current).inputs[0].column.as_ref().unwrap();
    assert_eq!(renamed.id, input.id);
    assert_eq!(renamed.name, "Renamed input");
    drop(conn);

    let item = current.groups[1].targets[0].table.as_ref().unwrap();
    let (indexer, _rx) = tokio::sync::mpsc::channel(16);
    let name = current.groups[1].targets[0].pairs[1]
        .column
        .as_ref()
        .unwrap();
    crate::tables_data::post_table_data(
        db.pool(),
        common::proto::kompress::tables_data::PostTableDataRequest {
            profile_name: year.into(),
            table_name: item.name.clone(),
            data: common::cell_input::value_writes([(
                name.name.clone(),
                crate::catalog::shared::cell::Cell::Text("Sample".into()).to_proto(),
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let exported = td::export_profile_blueprint(
        &db,
        proto::ExportProfileBlueprintRequest {
            profile_name: year.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let connections = files::export(&mut conn, &api::ExportConnectionsRequest {
        profile: year.into(),
        names: vec![current.name.clone()],
    }).await.unwrap();
    drop(conn);
    let portable: serde_json::Value = serde_json::from_str(&connections.json).unwrap();
    let portable = &portable["table_connections"][0];
    assert_eq!(portable["name"], current.name);
    assert!(portable["source"].get("id").is_none());
    assert!(portable["groups"][1]["link_back"].get("id").is_none());
    let initial =
        &portable["groups"][1]["targets"][1]["pairs"][2]["value"]["kind"]["Ask"]["initial"];
    assert_eq!(initial["kind"]["Source"]["name"], "VAT rate");
    assert_eq!(initial["only_when"][0]["column"]["name"], "VAT category");
    assert!(initial["only_when"][0]["column"].get("id").is_none());
    import(&db, "year_import", exported.blueprint_json, writer.actor).await;
    import_connections(&db, "year_import", connections.json, 1).await;
    td::copy_profile(
        &db,
        proto::CopyProfileRequest {
            source_profile_name: year.into(),
            target_profile_name: "year_copy".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    for target in ["year_import", "year_copy"] {
        let mut conn = pool.acquire().await.unwrap();
        let other_schema = enabled(&mut conn, target).await.unwrap();
        let rebound = load(&mut conn, other_schema, &saved.name).await.unwrap();
        assert_eq!(rebound.source, current.source);
        assert_eq!(
            rebound.groups[1].targets[1].pairs[2].value,
            current.groups[1].targets[1].pairs[2].value
        );
        assert_eq!(
            rebound.groups[1].targets[2].pairs[2].value,
            current.groups[1].targets[2].pairs[2].value
        );
        assert_ne!(rebound.groups[1].link_back, current.groups[1].link_back);
        assert_ne!(memory(&rebound).table, memory(&current).table);
        let copied = memory(&rebound).inputs[0].column.as_ref().unwrap();
        assert_eq!(copied.name, renamed.name);
        assert_ne!(copied.id, input.id);
        assert_eq!(
            tables::schema_id_by_id(&mut *conn, copied.table.as_ref().unwrap().id)
                .await
                .unwrap(),
            Some(other_schema)
        );
        drop(conn);
        assert!(!table_has_rows(&pool, target, &item.name).await.unwrap());
    }
}

#[sqlx::test(migrations = false)]
async fn invalid_bindings_and_stale_edits_are_refused(pool: PgPool) {
    let (db, _) = database::setup(&pool, &[super::super::ID]).await;
    database::create_table(&db, "setup_documents", &[("Number", "text")]).await;
    database::create_table(
        &db,
        "setup_entries",
        &[("Reference", "text"), ("Amount", "numeric")],
    )
    .await;
    let mut tx = db.begin().await.unwrap();
    let schema = enabled(&mut tx, PROFILE).await.unwrap();
    let mut def: api::Connection = serde_json::from_value(serde_json::json!({
        "name":"connection", "profile": PROFILE, "source":{"name":"setup_documents"},
        "groups":[{"key":"record","main":"entry","link_back":{"name":"Document"},
            "targets":[{"key":"entry","table":{"name":"setup_entries"},"can_create":true,
                "pairs":[{"column":{"name":"Reference"},"value":{"kind":{"Source":{"table":{"name":"setup_documents"},"name":"Number"}}}}]
            }]
        }]
    })).unwrap();
    for column in ["Amount", "unknown", "c1"] {
        let mut wrong = def.clone();
        wrong.groups[0].targets[0].pairs[0]
            .column
            .as_mut()
            .unwrap()
            .name = column.into();
        assert_eq!(
            put(&mut tx, wrong, "").await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let mut duplicate = def.clone();
    let mut second = def.groups[0].targets[0].pairs[0].clone();
    second.column.as_mut().unwrap().name = "REFERENCE".into();
    duplicate.groups[0].targets[0].pairs.push(second);
    assert_eq!(
        put(&mut tx, duplicate, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    def = put(&mut tx, def, "").await.unwrap();
    let mut wrong = def.clone();
    wrong.groups[0].link_back = wrong.groups[0].targets[0].pairs[0].column.clone();
    assert_eq!(
        put(&mut tx, wrong, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut update = def.clone();
    update.name = "renamed".into();
    let saved = put(&mut tx, update, &def.name).await.unwrap();
    assert_ne!(saved.revision, def.revision);
    assert_eq!(
        put(&mut tx, def.clone(), "").await.unwrap_err().code(),
        Code::Aborted
    );
    let mut remove = api::DeleteConnectionRequest {
        profile: PROFILE.into(),
        name: saved.name.clone(),
        revision: def.revision,
    };
    assert_eq!(
        storage::delete(&mut tx, schema, &remove)
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    remove.revision = saved.revision;
    storage::delete(&mut tx, schema, &remove).await.unwrap();
    assert!(
        storage::read(&mut tx, schema, None)
            .await
            .unwrap()
            .is_empty()
    );
}
