use super::shared::{base, consumer, preview, setup};
use super::{
    DatabaseContext, ImportProfileBlueprintRequest, import_prepared_blueprint,
    import_profile_blueprint, unique_profile_name,
};

async fn contacts_state(
    pool: &DatabaseContext,
) -> (i64, i64, serde_json::Value, Vec<String>, Vec<i64>) {
    sqlx::query_as(
        "SELECT d.row_revision, d.import_revision, d.recipe,
                ARRAY(SELECT column_name::text FROM information_schema.columns
                      WHERE table_schema = 'global' AND table_name = 'contacts' ORDER BY ordinal_position),
                ARRAY(SELECT column_id FROM shared_table_fields WHERE table_definition_id = d.id ORDER BY column_id)
         FROM table_definitions d WHERE d.is_global AND d.table_name = 'contacts'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[parallel(db)]
async fn shared_extension_membership_failure_rolls_back_ddl_and_profile() {
    let (pool, actor) = setup().await;
    import_prepared_blueprint(&pool, "global", "base", base().to_string(), actor).await;
    let before = contacts_state(&pool).await;
    assert!(!before.3.is_empty());
    let target = unique_profile_name();
    let file = consumer(&["Referral"]);
    let plan = preview(&pool, &target, &file).await;
    assert!(plan.can_import);
    // Force the last ownership write to fail after the column and its identity exist.
    sqlx::query(
        "ALTER TABLE shared_table_profile_fields ADD CONSTRAINT reject_membership CHECK (false)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let request = ImportProfileBlueprintRequest {
        target_profile_name: target.clone(),
        blueprint_json: file.to_string(),
        expected_plan_sha256: plan.plan_sha256,
        keep_existing_tables: Vec::new(),
    };
    let error = import_profile_blueprint(&pool, request.clone(), actor)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    let cause = std::error::Error::source(&error).unwrap().to_string();
    assert!(cause.contains("reject_membership"), "{cause}");
    assert_eq!(contacts_state(&pool).await, before);
    let unchanged: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM schemas WHERE name = $1)
            AND NOT EXISTS (SELECT 1 FROM shared_table_profiles)
            AND NOT EXISTS (SELECT 1 FROM table_definition_columns WHERE display_name = 'Referral')",
    )
    .bind(&target).fetch_one(&pool).await.unwrap();
    assert!(unchanged);

    sqlx::query("ALTER TABLE shared_table_profile_fields DROP CONSTRAINT reject_membership")
        .execute(&pool)
        .await
        .unwrap();
    import_profile_blueprint(&pool, request, actor)
        .await
        .unwrap();
}

#[tokio::test]
#[parallel(db)]
async fn shared_extension_rejects_preview_stale_only_by_membership() {
    let (pool, actor) = setup().await;
    import_prepared_blueprint(&pool, "global", "base", base().to_string(), actor).await;
    let target = unique_profile_name();
    let file = consumer(&["Referral"]);
    import_prepared_blueprint(&pool, &target, "consumer", file.to_string(), actor).await;
    let plan = preview(&pool, &target, &file).await;
    assert!(plan.can_import);
    let before = contacts_state(&pool).await;
    let deleted = sqlx::query(
        "DELETE FROM shared_table_profile_fields WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)",
    )
    .bind(&target).execute(&pool).await.unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    let revised = preview(&pool, &target, &file).await;
    assert!(revised.can_import);
    assert_ne!(plan.plan_sha256, revised.plan_sha256);
    let error = import_profile_blueprint(
        &pool,
        ImportProfileBlueprintRequest {
            target_profile_name: target.clone(),
            blueprint_json: file.to_string(),
            expected_plan_sha256: plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        revised.plan_sha256,
        preview(&pool, &target, &file).await.plan_sha256
    );
    assert_eq!(contacts_state(&pool).await, before);
}

#[tokio::test]
#[parallel(db)]
async fn shared_extension_connection_lookup_requires_a_declared_field() {
    use serde_json::json;

    let (pool, actor) = setup().await;
    server::db::migrate(&pool).await.unwrap();
    import_prepared_blueprint(&pool, "global", "base", base().to_string(), actor).await;
    import_prepared_blueprint(
        &pool,
        &unique_profile_name(),
        "other",
        consumer(&["Referral"]).to_string(),
        actor,
    )
    .await;
    let target = unique_profile_name();
    let mut file = consumer(&["Region"]);
    file["modules"] = json!(["connect_tables"]);
    file["tables"].as_array_mut().unwrap().push(json!({
        "name": "requests", "columns": [{"name": "Search", "field_type": "text"}]
    }));
    for (field, global, allowed) in [
        ("NAME", true, true),
        ("region", true, true),
        ("Referral", true, false),
        ("c1", true, false),
        ("Region", false, false),
    ] {
        let lookup = json!({
            "table": {"name": "CONTACTS", "global": global},
            "find": [{"pairs": [{
                "column": {"name": field},
                "value": {"kind": {"Source": {"table": {"name": "requests"}, "name": "Search"}}}
            }]}]
        });
        file["profile"]["table_connections"] = json!([{
            "name": "contact_lookup", "source": {"name": "requests"},
            "groups": [{"key": "record", "main": "order", "targets": [{
                "key": "order", "table": {"name": "orders"}, "can_create": true,
                "pairs": [{"column": {"name": "Contact"}, "value": {"kind": {"Lookup": lookup}}}]
            }]}]
        }]);
        let plan = preview(&pool, &target, &file).await;
        assert_eq!(
            plan.can_import, allowed,
            "{field} global={global}: {:?}",
            plan.actions
        );
        if !allowed {
            assert!(
                plan.actions.iter().any(
                    |a| a.action == "conflict" && a.resource == "connect_tables/contact_lookup"
                )
            );
        }
    }
}
