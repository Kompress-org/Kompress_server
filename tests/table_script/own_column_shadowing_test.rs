
use common::proto::kompress::common::{CellValue, LinkValue, cell_value::Kind};
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, ExportProfileBlueprintRequest,
    ImportProfileBlueprintRequest, LinkMode, PlanProfileBlueprintImportRequest,
    PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::{
    GetTableScriptsRequest, PostTableScriptRequest, table_script_server::TableScript,
};
use common::proto::kompress::tables_data::{GetTableDataRequest, PostTableDataRequest};
use serial_test::parallel;
use server::table_definition::{
    add_table_columns, export_profile_blueprint, import_profile_blueprint,
    plan_profile_blueprint_import, post_table_definition,
};
use server::table_script::{grpc::TableScriptService, post_table_script};
use server::tables_data::{get_table_data, post_table_data};
use tonic::Code;
use uuid::Uuid;

use crate::common::{
    create_test_profile, setup_isolated_db, superadmin_request, unique_profile_name,
};

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn decimal(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Decimal(value.to_string())),
    }
}

fn link(id: i64) -> CellValue {
    CellValue {
        kind: Some(Kind::Link(LinkValue { id, revision: None })),
    }
}

fn col(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn copied_link(name: &str, target: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: format!("link({target})"),
        link_mode: LinkMode::Copied as i32,
        ..Default::default()
    }
}

#[tokio::test]
#[parallel(db)]
async fn link_named_like_own_table_does_not_shadow_own_columns_and_rejects_two_arg_own_table() {
    let pool = setup_isolated_db().await;
    let profile = create_test_profile(&pool).await;
    let db = server::db::DatabaseContext::uncached(pool.pool().clone());

    post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "Sk_Osnova".into(),
            columns: vec![col("Kod", "text"), col("Cena", "numeric")],
            ..Default::default()
        },
    )
    .await
    .expect("create Sk_Osnova");

    post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "Tovar".into(),
            columns: vec![
                col("Kod", "text"),
                col("Cena", "numeric"),
                col("Dvojnasobok", "numeric"),
                col("Kombinacia", "text"),
            ],
            ..Default::default()
        },
    )
    .await
    .expect("create Tovar");

    let tovar_id: i64 = sqlx::query_scalar(
        "SELECT td.id FROM active_table_definitions td JOIN schemas s ON s.id = td.schema_id \
         WHERE s.name = $1 AND td.table_name = 'Tovar'",
    )
    .bind(&profile)
    .fetch_one(pool.pool())
    .await
    .expect("load Tovar id");

    // 1. 2-arg own-table reads are rejected; own-row reads must use 1-arg `steel_get_column`.
    let rejected_two_arg = post_table_script(
        pool.pool(),
        PostTableScriptRequest {
            table_definition_id: tovar_id,
            target_column: "Dvojnasobok".into(),
            script: r#"(decimal-mul (steel_get_column "Tovar" "Cena") 2)"#.into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect_err("2-arg steel_get_column must not fall back to the script's own table");
    assert_eq!(rejected_two_arg.code(), Code::InvalidArgument);

    post_table_script(
        pool.pool(),
        PostTableScriptRequest {
            table_definition_id: tovar_id,
            target_column: "Dvojnasobok".into(),
            script: r#"(decimal-mul (steel_get_column "Cena") 2)"#.into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("1-arg own-table script saves cleanly");

    // 2. Add a link column also named `Tovar` pointing to `Sk_Osnova` (the issue #7 trigger).
    add_table_columns(
        &db,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "Tovar".into(),
            columns: vec![copied_link("Tovar", "Sk_Osnova")],
            ..Default::default()
        },
    )
    .await
    .expect("add shadowing link column Tovar.Tovar -> Sk_Osnova");

    // 3. 2-arg `(steel_get_column "Tovar" ...)` targets the link `Tovar -> Sk_Osnova`,
    // so requesting an own-only column via 2-arg `"Tovar"` fails cleanly.
    let link_missing_col = post_table_script(
        pool.pool(),
        PostTableScriptRequest {
            table_definition_id: tovar_id,
            target_column: "Kombinacia".into(),
            script: r#"(steel_get_column "Tovar" "Dvojnasobok")"#.into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect_err("2-arg steel_get_column with shadowing link name targets Sk_Osnova, not Tovar");
    assert_eq!(link_missing_col.code(), Code::InvalidArgument);

    // 4. 1-arg own + 2-arg linked reads in the SAME script stay completely distinct.
    post_table_script(
        pool.pool(),
        PostTableScriptRequest {
            table_definition_id: tovar_id,
            target_column: "Kombinacia".into(),
            script: r#"(string-append (steel_get_column "Kod") "|" (steel_get_column "Tovar" "Kod"))"#
                .into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("1-arg own and 2-arg linked reads must both succeed");

    // 5. Insert rows and verify BOTH scripts read the right tables!
    let (indexer, _indexed) = tokio::sync::mpsc::channel(64);
    let actor = Uuid::new_v4();
    let osnova_id = post_table_data(
        pool.pool(),
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Sk_Osnova".into(),
            data: common::cell_input::value_writes([("Kod".into(), text("OSN-99")), ("Cena".into(), decimal("500"))]),
        },
        &indexer,
    )
    .await
    .expect("insert Sk_Osnova")
    .inserted_id;

    // A value computed from Sk_Osnova.Cena (500 * 2 = 1000) must be rejected as a mismatch!
    let shadowed_wrong = post_table_data(
        pool.pool(),
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Tovar".into(),
            data: common::cell_input::value_writes([
                ("Tovar".into(), link(osnova_id)),
                ("Kod".into(), text("TOV-1")),
                ("Cena".into(), decimal("12")),
                ("Dvojnasobok".into(), decimal("1000")),
                ("Kombinacia".into(), text("TOV-1|OSN-99")),
            ]),
        },
        &indexer,
    )
    .await
    .expect_err("server must compute Dvojnasobok from Tovar.Cena (24), not Sk_Osnova.Cena (1000)");
    assert_eq!(shadowed_wrong.code(), Code::FailedPrecondition);

    let tovar_row_id = post_table_data(
        pool.pool(),
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Tovar".into(),
            data: common::cell_input::value_writes([
                ("Tovar".into(), link(osnova_id)),
                ("Kod".into(), text("TOV-1")),
                ("Cena".into(), decimal("12")),
                ("Dvojnasobok".into(), decimal("24")),
                ("Kombinacia".into(), text("TOV-1|OSN-99")),
            ]),
        },
        &indexer,
    )
    .await
    .expect("insert Tovar with own + linked computed values")
    .inserted_id;

    let row = get_table_data(
        &db,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Tovar".into(),
            id: tovar_row_id,
        },
    )
    .await
    .expect("read Tovar row");
    assert_eq!(
        row.data["Dvojnasobok"], "24",
        "pre-existing own-table script must still read Tovar.Cena (12 * 2 = 24), not Sk_Osnova.Cena (500)"
    );
    assert_eq!(
        row.data["Kombinacia"], "TOV-1|OSN-99",
        "own and linked reads must return Tovar.Kod and Sk_Osnova.Kod respectively"
    );

    // 6. GetTableScripts returns both scripts with their distinct own and linked reads.
    let service = TableScriptService {
        db_pool: pool.pool().clone(),
    };
    let scripts = service
        .get_table_scripts(superadmin_request(GetTableScriptsRequest {
            profile_name: profile.clone(),
            table_name: "Tovar".into(),
        }))
        .await
        .expect("get_table_scripts")
        .into_inner()
        .scripts;
    let own_script = scripts
        .iter()
        .find(|script| script.target_column == "Dvojnasobok")
        .expect("Dvojnasobok script");
    assert_eq!(
        own_script.script,
        r#"(decimal-mul (steel_get_column "Cena") 2)"#
    );
    assert_eq!(own_script.dependencies.len(), 1);
    assert!(own_script.dependencies[0].link_column.is_empty());

    let combined = scripts
        .iter()
        .find(|script| script.target_column == "Kombinacia")
        .expect("Kombinacia script");
    assert_eq!(
        combined.script,
        r#"(string-append (steel_get_column "Kod") "|" (steel_get_column "Tovar" "Kod"))"#
    );
    assert_eq!(combined.dependencies.len(), 2);

    // 7. Export blueprint and re-import into a fresh profile cleanly.
    let exported = export_profile_blueprint(
        &db,
        ExportProfileBlueprintRequest {
            profile_name: profile.clone(),
            table_names: vec!["Sk_Osnova".into(), "Tovar".into()],
        },
    )
    .await
    .expect("export blueprint");
    let imported_profile = unique_profile_name();
    let plan = plan_profile_blueprint_import(
        &db,
        PlanProfileBlueprintImportRequest {
            target_profile_name: imported_profile.clone(),
            blueprint_json: exported.blueprint_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("plan import");
    assert!(
        plan.can_import,
        "exported blueprint must be re-importable: {:?}",
        plan.actions
    );
    import_profile_blueprint(
        &db,
        ImportProfileBlueprintRequest {
            target_profile_name: imported_profile,
            blueprint_json: exported.blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .expect("re-importing exported blueprint with shadowing link must succeed");
}
