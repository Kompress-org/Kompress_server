use super::*;
use common::proto::kompress::table_definition::PlanProfileBlueprintImportResponse;
use serde_json::{Value, json};

pub(super) async fn setup() -> (DatabaseContext, uuid::Uuid) {
    let pool = setup_isolated_db().await;
    ensure_rbac(&pool).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    (pool, actor)
}

fn blueprint(tables: Value) -> Value {
    json!({
        "format": "kompress-profile-blueprint", "version": 5, "source_profile": "warehouse",
        "profile": { "description": null, "is_active": true },
        "tables": tables, "reports": [], "modules": [], "module_tables": []
    })
}

pub(super) fn base() -> Value {
    let mut columns = vec![json!({"name": "Name", "field_type": "text", "required": true})];
    columns.extend((2..=20).map(|i| json!({"name": format!("Field {i}"), "field_type": "text"})));
    blueprint(json!([{
        "name": "contacts", "global": true,
        "shared": { "kind": "base", "contract": "warehouse.contacts.v1" },
        "columns": columns, "row_display_columns": ["Name"]
    }]))
}

pub(super) fn consumer(names: &[&str]) -> Value {
    let extras: Vec<_> = names
        .iter()
        .map(|name| json!({"name": name, "field_type": "text"}))
        .collect();
    blueprint(json!([{
        "name": "contacts", "global": true, "create": false,
        "shared": { "kind": "extend", "contract": "warehouse.contacts.v1" },
        "columns": extras
    }, {
        "name": "orders",
        "columns": [{ "name": "Contact", "field_type": "link(contacts)" },
                    { "name": "Customer", "linked_value": { "link_column": "Contact", "source_column": "Name" } }]
    }]))
}

pub(super) async fn preview(
    pool: &DatabaseContext,
    target: &str,
    file: &Value,
) -> PlanProfileBlueprintImportResponse {
    plan_profile_blueprint_import(
        pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: target.into(),
            blueprint_json: file.to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("preview shared blueprint")
}

async fn fields(pool: &DatabaseContext) -> Vec<(i64, i64, String, String, bool)> {
    sqlx::query_as(
        "SELECT f.table_definition_id, f.column_id, c.physical_name, f.portable_name, f.is_base
         FROM shared_table_fields f
         JOIN table_definition_columns c ON c.id = f.column_id
         JOIN shared_table_contracts t ON t.table_definition_id = f.table_definition_id
         WHERE t.contract = 'warehouse.contacts.v1' ORDER BY c.ordinal",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn revisions(pool: &DatabaseContext) -> (i64, i64) {
    sqlx::query_as(
        "SELECT d.row_revision, d.import_revision FROM table_definitions d
         JOIN shared_table_contracts t ON d.id = t.table_definition_id
         WHERE t.contract = 'warehouse.contacts.v1'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[parallel(db)]
async fn shared_import_preserves_base_fields_and_rows_and_reuses_extensions() {
    let (pool, actor) = setup().await;
    let mut warehouse = base();
    warehouse["tables"][0]["scripts"] = json!([{
        "column": "Field 2", "script": r#"(steel_get_column "Name")"#
    }]);
    import_prepared_blueprint(&pool, "global", "base", warehouse.to_string(), actor).await;
    let original = fields(&pool).await;
    assert_eq!(original.len(), 20);
    assert!(original.iter().all(|field| field.4));
    let id: i64 =
        sqlx::query_scalar(r#"INSERT INTO "global".contacts ("1") VALUES ('Anna') RETURNING id"#)
            .fetch_one(&pool)
            .await
            .unwrap();

    let year = unique_profile_name();
    let names = ["KZ", "Region", "Route", "Priority", "Note"];
    let mut file = consumer(&names);
    file["tables"][1]["columns"].as_array_mut().unwrap().push(json!({
        "name": "Customer code", "linked_value": { "link_column": "Contact", "source_column": "KZ" }
    }));
    let initial = preview(&pool, &year, &file).await;
    for name in names {
        assert!(
            initial.actions.iter().any(
                |a| a.resource == format!("global/contacts/column/{name}") && a.action == "add"
            )
        );
    }
    assert_eq!(fields(&pool).await, original);
    import_prepared_blueprint(&pool, &year, "first year", file.to_string(), actor).await;
    let tables = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: year.clone(),
        }),
    )
    .await
    .unwrap()
    .into_inner()
    .tables;
    let orders = tables.iter().find(|table| table.name == "orders").unwrap();
    let code = orders
        .columns
        .iter()
        .find(|column| column.name == "Customer code")
        .unwrap();
    assert_eq!(code.linked_value.as_ref().unwrap().source_column, "KZ");
    let extended = fields(&pool).await;
    assert_eq!(extended.len(), 25);
    assert_eq!(&extended[..20], &original);
    assert!(extended[20..].iter().all(|field| !field.4));
    let unchanged = revisions(&pool).await;
    let owner = preview(&pool, "global", &warehouse).await;
    assert!(owner.can_import, "{:?}", owner.actions);
    assert!(
        owner
            .actions
            .iter()
            .any(|a| a.resource == "global/contacts" && a.action == "reuse")
    );

    warehouse["tables"][0]["scripts"][0]["script"] = json!(r#"(begin "changed")"#);
    assert!(!preview(&pool, "global", &warehouse).await.can_import);

    // Reusing the fields alone must not rewrite the global recipe. A new
    // local link would also install a profile-scoped reverse reference.
    import_prepared_blueprint(&pool, &year, "repeat", file.to_string(), actor).await;
    let next = unique_profile_name();
    let mut fields_only = file.clone();
    fields_only["tables"].as_array_mut().unwrap().truncate(1);
    let plan = preview(&pool, &next, &fields_only).await;
    for name in names {
        assert!(
            plan.actions
                .iter()
                .any(|a| a.resource == format!("global/contacts/column/{name}")
                    && a.action == "reuse")
        );
    }
    import_prepared_blueprint(&pool, &next, "next year", fields_only.to_string(), actor).await;
    assert_eq!(revisions(&pool).await, unchanged);
    let memberships: Vec<i64> = sqlx::query_scalar(
        "SELECT COUNT(*) FROM shared_table_profile_fields WHERE table_definition_id = $1 GROUP BY schema_id"
    ).bind(original[0].0).fetch_all(&pool).await.unwrap();
    assert_eq!(memberships, [5, 5]);
    import_prepared_blueprint(
        &pool,
        &unique_profile_name(),
        "base dependency",
        consumer(&[]).to_string(),
        actor,
    )
    .await;
    assert_eq!(fields(&pool).await, extended);
    let another = unique_profile_name();
    import_prepared_blueprint(
        &pool,
        &another,
        "overlap",
        consumer(&["KZ", "Zone"]).to_string(),
        actor,
    )
    .await;
    let expanded = fields(&pool).await;
    assert_eq!(expanded.len(), 26);
    assert_eq!(&expanded[..25], &extended);
    assert_eq!(expanded[25].3, "Zone");
    let requested: Vec<String> = sqlx::query_scalar(
        "SELECT f.portable_name FROM shared_table_profile_fields p
         JOIN schemas s ON s.id = p.schema_id
         JOIN shared_table_fields f ON f.column_id = p.column_id
         WHERE s.name = $1 ORDER BY p.ordinal",
    )
    .bind(another)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(requested, ["KZ", "Zone"]);
    let value: String = sqlx::query_scalar(r#"SELECT "1" FROM "global".contacts WHERE id = $1"#)
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(value, "Anna");
}

async fn assert_blocked(pool: &DatabaseContext, actor: uuid::Uuid, file: Value) {
    assert_consumer_blocked(pool, actor, file, Vec::new()).await;
}

async fn assert_consumer_blocked(
    pool: &DatabaseContext,
    actor: uuid::Uuid,
    file: Value,
    keep_existing_tables: Vec<BlueprintTableRef>,
) {
    let target = unique_profile_name();
    let plan = plan_profile_blueprint_import(
        pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: target.clone(),
            blueprint_json: file.to_string(),
            keep_existing_tables: keep_existing_tables.clone(),
        },
    )
    .await
    .unwrap();
    assert!(!plan.can_import);
    assert!(
        plan.actions
            .iter()
            .any(|a| a.resource.contains("contacts") && a.action == "conflict")
    );
    let error = import_profile_blueprint(
        pool,
        ImportProfileBlueprintRequest {
            target_profile_name: target.clone(),
            blueprint_json: file.to_string(),
            expected_plan_sha256: plan.plan_sha256,
            keep_existing_tables,
        },
        actor,
    )
    .await
    .expect_err("conflicting dependency");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
        .bind(target)
        .fetch_one(pool)
        .await
        .unwrap();
    assert!(!exists);
}

#[tokio::test]
#[parallel(db)]
async fn shared_import_refuses_missing_base_wrong_contract_and_field_conflicts() {
    let (pool, actor) = setup().await;
    assert_blocked(&pool, actor, consumer(&["KZ"])).await;
    import_prepared_blueprint(&pool, "global", "base", base().to_string(), actor).await;
    let mut wrong = consumer(&["KZ"]);
    wrong["tables"][0]["shared"]["contract"] = json!("warehouse.contacts.v2");
    assert_blocked(&pool, actor, wrong).await;
    assert_blocked(&pool, actor, consumer(&["Name"])).await;
    import_prepared_blueprint(
        &pool,
        &unique_profile_name(),
        "first year",
        consumer(&["KZ"]).to_string(),
        actor,
    )
    .await;
    let previous = fields(&pool).await;
    let mut different = consumer(&["KZ", "New"]);
    different["tables"][0]["columns"][0]["field_type"] = json!("int");
    assert_blocked(&pool, actor, different).await;
    assert_eq!(fields(&pool).await, previous);
}

#[tokio::test]
#[parallel(db)]
async fn shared_import_does_not_adopt_an_identical_unregistered_global() {
    let (pool, actor) = setup().await;
    let mut ordinary = base();
    ordinary["tables"][0]
        .as_object_mut()
        .unwrap()
        .remove("shared");
    import_prepared_blueprint(&pool, "global", "ordinary", ordinary.to_string(), actor).await;
    let snapshot = "SELECT id, row_revision, import_revision FROM table_definitions
                    WHERE is_global AND table_name = 'contacts'";
    let before: (i64, i64, i64) = sqlx::query_as(snapshot).fetch_one(&pool).await.unwrap();
    let owner = preview(&pool, "global", &base()).await;
    assert!(!owner.can_import);
    assert_blocked(&pool, actor, consumer(&["KZ"])).await;
    let after: (i64, i64, i64) = sqlx::query_as(snapshot).fetch_one(&pool).await.unwrap();
    assert_eq!(before, after);
    let registered: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM shared_table_contracts WHERE table_definition_id = $1)",
    )
    .bind(before.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!registered);
}

#[tokio::test]
#[parallel(db)]
async fn shared_import_keep_existing_cannot_claim_or_extend_a_table() {
    let (pool, actor) = setup().await;
    import_prepared_blueprint(&pool, "global", "base", base().to_string(), actor).await;
    let before = revisions(&pool).await;
    let keep = vec![BlueprintTableRef {
        name: "contacts".into(),
        global: true,
    }];
    let file = consumer(&["KZ"]);
    assert!(
        preview(&pool, &unique_profile_name(), &file)
            .await
            .can_import
    );
    assert_consumer_blocked(&pool, actor, file, keep).await;
    assert_eq!(revisions(&pool).await, before);
    assert_eq!(fields(&pool).await.len(), 20);
    let claimed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM shared_table_profiles)")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!claimed);
}

#[tokio::test]
#[parallel(db)]
async fn shared_import_refuses_to_recreate_a_renamed_base_field() {
    use crate::common::{SingleColumnAliasChange, set_single_column_alias};

    let (pool, actor) = setup().await;
    import_prepared_blueprint(&pool, "global", "base", base().to_string(), actor).await;
    let original = fields(&pool).await;
    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: "global".into(),
            table_name: "contacts".into(),
            old_column_name: "Field 2".into(),
            new_column_name: "Renamed".into(),
        },
    )
    .await
    .unwrap();
    let renamed = revisions(&pool).await;
    assert!(!preview(&pool, "global", &base()).await.can_import);
    assert_blocked(&pool, actor, consumer(&["Field 2"])).await;
    assert_eq!(fields(&pool).await, original);
    assert_eq!(revisions(&pool).await, renamed);
    let aliases: Vec<String> = sqlx::query_scalar(
        "SELECT display_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND display_name IN ('Field 2', 'Renamed')",
    )
    .bind(original[0].0)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(aliases, ["Renamed"]);
}

#[tokio::test]
#[parallel(db)]
async fn shared_import_reuses_linked_base_after_appending_a_scalar() {
    let (pool, actor) = setup().await;
    // The projected Name precedes a stored field. Adding a column can put
    // stored fields first in the recipe without changing the owner contract.
    let warehouse = blueprint(json!([{
        "name": "partners", "global": true,
        "columns": [{ "name": "Label", "field_type": "text" }]
    }, {
        "name": "contacts", "global": true,
        "shared": { "kind": "base", "contract": "warehouse.contacts.v1" },
        "columns": [
            { "name": "Partner", "field_type": "link(partners)" },
            { "name": "Name", "linked_value": { "link_column": "Partner", "source_column": "Label" } },
            { "name": "Caption", "field_type": "text" }
        ],
        "scripts": [{ "column": "Caption", "script": r#"(steel_get_column "Name")"# }]
    }]));
    import_prepared_blueprint(&pool, "global", "linked base", warehouse.to_string(), actor).await;
    assert!(preview(&pool, "global", &warehouse).await.can_import);
    // orders.Customer reads contacts.Name, which itself reads partners.Label.
    import_prepared_blueprint(
        &pool,
        &unique_profile_name(),
        "nested lookup",
        consumer(&["KZ"]).to_string(),
        actor,
    )
    .await;
    let owner = preview(&pool, "global", &warehouse).await;
    assert!(owner.can_import, "{:?}", owner.actions);
    assert!(
        owner
            .actions
            .iter()
            .any(|a| a.resource == "global/contacts" && a.action == "reuse")
    );
    assert!(
        fields(&pool)
            .await
            .iter()
            .any(|field| field.3 == "KZ" && !field.4)
    );
}
