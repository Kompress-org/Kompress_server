use crate::common::{setup_isolated_db, superadmin_request, unique_profile_name};
use common::interaction::{DialogTone, TableInteractionRule, rules_from_proto, rules_to_proto};
use common::proto::kompress::table_definition::{
    ColumnDefinition, CopyProfileRequest, ExportProfileBlueprintRequest,
    ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest, PostTableDefinitionRequest,
    PutTableDefinitionRequest,
};
use common::proto::kompress::table_interaction::{
    GetTableInteractionsRequest, SetTableInteractionsRequest,
    table_interaction_server::TableInteraction,
};
use server::auth::{error::AuthError, jwt::Claims, rbac};
use server::db::DatabaseContext;
use server::table_definition::{
    copy_profile, export_profile_blueprint, import_profile_blueprint,
    plan_profile_blueprint_import, post_table_definition, put_table_definition,
};
use server::table_interaction::grpc::TableInteractionService;
use tonic::{Code, Request};
use uuid::Uuid;

async fn setup() -> DatabaseContext {
    let pool = setup_isolated_db().await;
    match rbac::init_rbac(&pool).await {
        Ok(()) => {}
        Err(AuthError::ConfigError(message)) if message == "RBAC already initialized" => {}
        Err(error) => panic!("initialize interaction test RBAC: {error}"),
    }
    pool
}

async fn superadmin_id(pool: &DatabaseContext) -> Uuid {
    sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool)
        .await
        .expect("superadmin user")
}

async fn create_user(pool: &DatabaseContext, username: &str, role: &str) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country) VALUES ($1, $2, 'UTC', 'SK') RETURNING id",
    )
    .bind(username)
    .bind(role)
    .fetch_one(pool)
    .await
    .expect("create interaction test user")
}

fn user_request<T>(user_id: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: user_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

async fn create_table(
    pool: &DatabaseContext,
    profile: &str,
    table: &str,
    columns: &[(&str, &str, Option<&str>)],
) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            columns: columns
                .iter()
                .map(|(name, field_type, currency)| ColumnDefinition {
                    name: (*name).into(),
                    field_type: (*field_type).into(),
                    currency: currency.unwrap_or_default().into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
    )
    .await
    .expect("create table");

    sqlx::query_scalar::<_, i64>(
        "SELECT d.id
         FROM table_definitions d
         JOIN schemas s ON s.id = d.schema_id
         WHERE s.name = $1 AND d.table_name = $2 AND d.deleted = FALSE",
    )
    .bind(profile)
    .bind(table)
    .fetch_one(pool)
    .await
    .expect("table definition id")
}

async fn column_id(pool: &DatabaseContext, table_id: i64, display_name: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2",
    )
    .bind(table_id)
    .bind(display_name)
    .fetch_one(pool)
    .await
    .expect("column id")
}

fn warning_rule(
    name: &str,
    position: i32,
    script: &str,
    focus_column: Option<&str>,
) -> TableInteractionRule {
    TableInteractionRule {
        name: name.into(),
        description: String::new(),
        enabled: true,
        position,
        only_when_changed_columns: Vec::new(),
        condition_script: script.into(),
        title: "Check".into(),
        body: String::new(),
        tone: DialogTone::Warning,
        focus_column: focus_column.map(str::to_string),
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_set_interactions_enforce_rbac_versioning_and_validation() {
    let pool = setup().await;
    let service = TableInteractionService {
        db_pool: pool.clone(),
    };
    let profile = unique_profile_name();
    create_table(&pool, &profile, "orders", &[("Price", "money", Some("EUR"))]).await;

    let initial = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
        }))
        .await
        .expect("get initial interactions")
        .into_inner();
    assert!(initial.rules.is_empty());

    let valid_rule = warning_rule(
        "zero price",
        0,
        "(or (blank? \"Price\") (money-eq @Price (money-new \"EUR\" 0)))",
        Some("Price"),
    );

    let guest = create_user(&pool, &format!("ia_{}", Uuid::new_v4().simple()), rbac::GUEST).await;
    let denied = service
        .set_table_interactions(user_request(
            guest,
            SetTableInteractionsRequest {
                profile_name: profile.clone(),
                table_name: "orders".into(),
                rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
                expected_table_revision: initial.table_revision,
            },
        ))
        .await
        .expect_err("guest without SCRIPT permission must be denied");
    assert_eq!(denied.code(), Code::PermissionDenied);

    let saved = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
            expected_table_revision: initial.table_revision,
        }))
        .await
        .expect("save valid warning rule")
        .into_inner();
    assert_eq!(saved.table_revision, initial.table_revision + 1);

    let stale = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
            expected_table_revision: initial.table_revision,
        }))
        .await
        .expect_err("stale table revision must be rejected");
    assert_eq!(stale.code(), Code::FailedPrecondition);

    let noop = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
            expected_table_revision: saved.table_revision,
        }))
        .await
        .expect("no-op save")
        .into_inner();
    assert_eq!(noop.table_revision, saved.table_revision);

    for invalid in [
        warning_rule("bad col", 0, "(blank? \"Missing\")", None),
        warning_rule("bad table", 0, "(blank? \"other\" \"Price\")", None),
        warning_rule("unsafe", 0, "(define x 1)", None),
    ] {
        let error = service
            .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
                profile_name: profile.clone(),
                table_name: "orders".into(),
                rules: rules_to_proto(&[invalid]),
                expected_table_revision: saved.table_revision,
            }))
            .await
            .expect_err("invalid rule must be rejected");
        assert_eq!(error.code(), Code::InvalidArgument);
    }

    let loaded = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: profile,
            table_name: "orders".into(),
        }))
        .await
        .expect("read saved interactions")
        .into_inner();
    assert_eq!(rules_from_proto(loaded.rules).unwrap(), vec![valid_rule]);
}

#[tokio::test]
#[parallel(db)]
async fn profile_copy_and_blueprint_rebind_version_actions_without_copying_history() {
    use common::proto::kompress::tables_data::{
        GetRecordVersionPolicyRequest, SetRecordVersionPolicyRequest, tables_data_server::TablesData,
    };
    use server::tables_data::grpc::TablesDataService;
    let pool = setup().await;
    let rows = TablesDataService { db_pool: pool.clone(), indexer_tx: tokio::sync::mpsc::channel(8).0 };
    let source = unique_profile_name();
    let copied = unique_profile_name();
    let imported = unique_profile_name();
    use common::proto::kompress::table_definition::{ColumnPresentation, SetColumnPresentationRequest};
    let table = create_table(&pool, &source, "orders", &[("Status", "text", None), ("State", "text", None)]).await;
    let shared = format!("shared_{}", Uuid::new_v4().simple());
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: "global".into(), global: true, table_name: shared.clone(),
        columns: vec![ColumnDefinition { name: "Stage".into(), field_type: "text".into(), ..Default::default() }],
        ..Default::default()
    }).await.unwrap();
    let shared_rule = r#"(when (changed-to? "Stage" "ok") (create-version "Shared"))"#;
    rows.set_record_version_policy(superadmin_request(SetRecordVersionPolicyRequest {
        profile_name: source.clone(), table_name: shared.clone(), script: shared_rule.into(),
        ..Default::default()
    })).await.unwrap();
    let script = r#"(when (and (changed-to? "Status" "ok") (equal? (steel_get_column "State") "Status")) (create-version "Status"))"#;
    let original = SetRecordVersionPolicyRequest {
        profile_name: source.clone(), table_name: "orders".into(),
        manual: true, buttons: vec!["Quote".into()], script: script.into(), expected_revision: 0,
    };
    let saved = rows.set_record_version_policy(superadmin_request(original.clone())).await.unwrap().into_inner();
    let ids = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(table).fetch_all(&pool).await.unwrap();
    server::table_definition::set_column_presentation(&pool, SetColumnPresentationRequest {
        profile_name: source.clone(), table_name: "orders".into(), expected_table_revision: 1,
        columns: vec![
            ColumnPresentation { column_id: ids[0], alias: "State".into() },
            ColumnPresentation { column_id: ids[1], alias: "Status".into() },
        ],
    }).await.unwrap();
    let script = r#"(when (and (changed-to? "State" "ok") (equal? (steel_get_column "Status") "Status")) (create-version "Status"))"#;
    let renamed = rows.get_record_version_policy(superadmin_request(GetRecordVersionPolicyRequest {
        profile_name: source.clone(), table_name: "orders".into(),
    })).await.unwrap().into_inner();
    assert_eq!(renamed.script, script);
    assert!(rows.set_record_version_policy(superadmin_request(SetRecordVersionPolicyRequest {
        expected_revision: saved.revision, ..original.clone()
    })).await.is_err());
    rows.set_record_version_policy(superadmin_request(SetRecordVersionPolicyRequest {
        script: renamed.script, expected_revision: renamed.revision, ..original
    })).await.unwrap();
    sqlx::query(
        "INSERT INTO record_versions (schema_id, table_id, row_id, number, name, actor, actor_name, source_revision, member_tables, root_table_name)
         SELECT schema_id, id, 1, 1, 'Quote', $2, 'admin', 1, ARRAY[id], table_name FROM table_definitions WHERE id = $1",
    ).bind(table).bind(superadmin_id(&pool).await).execute(&pool).await.unwrap();
    copy_profile(&pool, CopyProfileRequest {
        source_profile_name: source.clone(), target_profile_name: copied.clone(), table_names: Vec::new(),
    }).await.unwrap();
    let single = export_profile_blueprint(&pool, ExportProfileBlueprintRequest {
        profile_name: source.clone(), table_names: vec![shared.clone()],
    }).await.unwrap();
    let single: common::blueprint::Blueprint = serde_json::from_str(&single.blueprint_json).unwrap();
    assert_eq!(single.source_profile, source);
    assert!(single.tables.iter().any(|table| table.global && table.name == shared));
    assert_eq!(single.version_actions.len(), 1);
    assert!(single.version_actions[0].global);
    assert_eq!(single.version_actions[0].table, shared);
    assert_eq!(single.version_actions[0].script, shared_rule);
    let exported = export_profile_blueprint(&pool, ExportProfileBlueprintRequest {
        profile_name: source, table_names: Vec::new(),
    }).await.unwrap();
    let plan = plan_profile_blueprint_import(&pool, PlanProfileBlueprintImportRequest {
        target_profile_name: imported.clone(), blueprint_json: exported.blueprint_json.clone(),
        keep_existing_tables: Vec::new(),
    }).await.unwrap();
    import_profile_blueprint(&pool, ImportProfileBlueprintRequest {
        target_profile_name: imported.clone(), blueprint_json: exported.blueprint_json,
        expected_plan_sha256: plan.plan_sha256, keep_existing_tables: Vec::new(),
    }, superadmin_id(&pool).await).await.unwrap();

    for profile in [copied, imported] {
        let read = GetRecordVersionPolicyRequest { profile_name: profile.clone(), table_name: "orders".into() };
        let config = rows.get_record_version_policy(superadmin_request(read)).await.unwrap().into_inner();
        assert!(config.manual);
        assert_eq!(config.buttons, ["Quote"]);
        assert_eq!(config.script, script);
        let global = rows.get_record_version_policy(superadmin_request(GetRecordVersionPolicyRequest {
            profile_name: profile.clone(), table_name: shared.clone(),
        })).await.unwrap().into_inner();
        assert_eq!(global.script, shared_rule);
        let rebound = sqlx::query_scalar::<_, bool>(
            "SELECT (h.bindings->>'State')::bigint = c.id FROM record_version_hooks h
             JOIN schemas s ON s.id = h.schema_id
             JOIN table_definition_columns c ON c.table_definition_id = h.table_id
             WHERE s.name = $1 AND c.display_name = 'State' AND c.ordinal = 1",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        assert!(rebound);
    }
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM record_versions").fetch_one(&pool).await.unwrap(), 1);
}

#[tokio::test]
#[parallel(db)]
async fn copy_profile_and_blueprint_export_import_and_reuse_preserve_interactions() {
    let pool = setup().await;
    let service = TableInteractionService {
        db_pool: pool.clone(),
    };
    let actor = superadmin_id(&pool).await;
    let source = unique_profile_name();
    create_table(&pool, &source, "orders", &[("Price", "money", Some("EUR"))]).await;

    let initial = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: source.clone(),
            table_name: "orders".into(),
        }))
        .await
        .unwrap()
        .into_inner();

    let rule = warning_rule(
        "zero price",
        0,
        "(or (blank? \"Price\") (money-eq @Price (money-new \"EUR\" 0)))",
        Some("Price"),
    );
    service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: source.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&rule)),
            expected_table_revision: initial.table_revision,
        }))
        .await
        .expect("store source rule");

    let copied_profile = unique_profile_name();
    copy_profile(
        &pool,
        CopyProfileRequest {
            source_profile_name: source.clone(),
            target_profile_name: copied_profile.clone(),
            table_names: Vec::new(),
        },
    )
    .await
    .expect("copy profile");
    let copied_rules = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: copied_profile,
            table_name: "orders".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rules_from_proto(copied_rules.rules).unwrap(), vec![rule.clone()]);

    let exported = export_profile_blueprint(
        &pool,
        ExportProfileBlueprintRequest {
            profile_name: source,
            table_names: Vec::new(),
        },
    )
    .await
    .expect("export blueprint");

    // Reuse an existing table that matches columns but lacks the warning rule.
    let reuse_target = unique_profile_name();
    let existing_id = create_table(
        &pool,
        &reuse_target,
        "orders",
        &[("Price", "money", Some("EUR"))],
    )
    .await;
    let reuse_plan = plan_profile_blueprint_import(
        &pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: reuse_target.clone(),
            blueprint_json: exported.blueprint_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("plan reuse import");
    assert!(reuse_plan.can_import, "{:?}", reuse_plan.actions);
    import_profile_blueprint(
        &pool,
        ImportProfileBlueprintRequest {
            target_profile_name: reuse_target.clone(),
            blueprint_json: exported.blueprint_json,
            expected_plan_sha256: reuse_plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .expect("import into reused table");

    let still_id = sqlx::query_scalar::<_, i64>(
        "SELECT d.id
         FROM table_definitions d
         JOIN schemas s ON s.id = d.schema_id
         WHERE s.name = $1 AND d.table_name = 'orders' AND d.deleted = FALSE",
    )
    .bind(&reuse_target)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(still_id, existing_id);
    let reused_rules = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: reuse_target,
            table_name: "orders".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rules_from_proto(reused_rules.rules).unwrap(), vec![rule]);
}

#[tokio::test]
#[parallel(db)]
async fn column_removal_and_table_rename_guard_or_cascade_interactions() {
    let pool = setup().await;
    let service = TableInteractionService {
        db_pool: pool.clone(),
    };
    let profile = unique_profile_name();
    let table_id = create_table(
        &pool,
        &profile,
        "orders",
        &[("Price", "money", Some("EUR")), ("Extra", "text", None)],
    )
    .await;
    let extra_id = column_id(&pool, table_id, "Extra").await;

    let initial = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
        }))
        .await
        .unwrap()
        .into_inner();

    let uses_extra = warning_rule("extra rule", 0, "(blank? \"Extra\")", None);
    let shorthand_price = warning_rule(
        "shorthand price",
        1,
        "(money-eq @Price (money-new \"EUR\" 0))",
        Some("Price"),
    );

    let saved = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(&[uses_extra, shorthand_price.clone()]),
            expected_table_revision: initial.table_revision,
        }))
        .await
        .expect("save warning rules")
        .into_inner();

    let blocked = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            new_table_name: "orders".into(),
            remove_column_ids: vec![extra_id],
            expected_table_revision: saved.table_revision,
            ..Default::default()
        },
    )
    .await
    .expect_err("column removal must block when referenced by a warning rule");
    assert_eq!(blocked.code(), Code::FailedPrecondition);

    let removed = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            new_table_name: "orders".into(),
            remove_column_ids: vec![extra_id],
            expected_table_revision: saved.table_revision,
            cascade_delete_interactions: true,
            ..Default::default()
        },
    )
    .await
    .expect("column removal with cascade must succeed");

    let remaining = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        rules_from_proto(remaining.rules).unwrap(),
        vec![shorthand_price.clone()]
    );

    let renamed = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            new_table_name: "invoices".into(),
            expected_table_revision: removed.table_revision,
            ..Default::default()
        },
    )
    .await
    .expect("rename with shorthand-only Steel rule must succeed");

    let explicit_table = warning_rule(
        "explicit table",
        2,
        "(money-eq (steel_get_column \"invoices\" \"Price\") (money-new \"EUR\" 0))",
        None,
    );
    let updated = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "invoices".into(),
            rules: rules_to_proto(&[shorthand_price, explicit_table]),
            expected_table_revision: renamed.table_revision,
        }))
        .await
        .expect("save explicit table rule")
        .into_inner();

    let blocked_rename = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile,
            table_name: "invoices".into(),
            new_table_name: "bills".into(),
            expected_table_revision: updated.table_revision,
            ..Default::default()
        },
    )
    .await
    .expect_err("rename must block when Steel rule explicitly names the old table");
    assert_eq!(blocked_rename.code(), Code::FailedPrecondition);
}
