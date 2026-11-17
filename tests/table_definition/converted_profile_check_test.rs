//! Temporary: imports a converted profile file into an empty profile.

use crate::common::{enable_profile_modules, setup_isolated_db, unique_profile_name};
use common::proto::komp_ac::table_definition::{
    ExportProfileBlueprintRequest, ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest,
};
use server::table_definition::{
    export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
};

#[tokio::test]
#[ignore]
async fn converted_profile_imports() {
    let path = std::env::var("CONVERTED_PROFILE").expect("CONVERTED_PROFILE");
    let blueprint_json = std::fs::read_to_string(&path).unwrap();
    let blueprint: serde_json::Value = serde_json::from_str(&blueprint_json).unwrap();
    let modules = blueprint["modules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|module| module.as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let db = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&db)
        .await
        .unwrap();
    // System-wide, so a real database has it on already.
    enable_profile_modules(&db, "directories", &["company_directory"]).await;
    let profile = unique_profile_name();
    enable_profile_modules(&db, &profile, &modules.iter().map(String::as_str).collect::<Vec<_>>())
        .await;
    let plan = plan_profile_blueprint_import(
        &db,
        PlanProfileBlueprintImportRequest {
            keep_existing_tables: Vec::new(),
            target_profile_name: profile.clone(),
            blueprint_json: blueprint_json.clone(),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("PLAN FAILED: {}", error.message()));
    assert!(plan.can_import, "PLAN CONFLICTS: {:#?}", plan.actions);
    let imported = import_profile_blueprint(
        &db,
        ImportProfileBlueprintRequest {
            keep_existing_tables: Vec::new(),
            target_profile_name: profile.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .unwrap_or_else(|error| panic!("IMPORT FAILED: {}", error.message()));
    eprintln!("IMPORTED {} tables", imported.tables_created);
    export_profile_blueprint(
        &db,
        ExportProfileBlueprintRequest { profile_name: profile, table_names: Vec::new() },
    )
    .await
    .unwrap_or_else(|error| panic!("EXPORT FAILED: {}", error.message()));
    eprintln!("EXPORT OK");
}
