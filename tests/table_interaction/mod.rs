use crate::common::{setup_isolated_db, superadmin_request, unique_profile_name};
use common::interaction::{
    AfterSetFields, ButtonContinuation, ButtonVariant, ConditionClause, ConditionCombinator,
    ConditionGroup, ConditionNode, ConditionOperand, ConditionOperator, DialogButton, DialogTone,
    FieldAssignment, FieldValueSource, InteractionCondition, InteractionDialog,
    InteractionSaveScope, InteractionTriggerEvent, TableInteractionRule, rules_from_proto,
    rules_to_proto,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, CopyProfileRequest, ExportProfileBlueprintRequest,
    ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest, PostTableDefinitionRequest,
    PutTableDefinitionRequest,
};
use common::proto::kompress::table_interaction::{
    GetTableInteractionsRequest, SetTableInteractionsRequest,
    table_interaction_server::TableInteraction,
};
use common::proto::kompress::table_script::{PostTableScriptRequest, ScriptEnforcement};
use server::auth::{error::AuthError, jwt::Claims, rbac};
use server::db::DatabaseContext;
use server::table_definition::{
    copy_profile, export_profile_blueprint, import_profile_blueprint,
    plan_profile_blueprint_import, post_table_definition, put_table_definition,
};
use server::table_interaction::grpc::TableInteractionService;
use server::table_script::post_table_script;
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

fn simple_rule(
    name: &str,
    position: i32,
    dialog_id: &str,
    column: &str,
    operator: ConditionOperator,
    rhs: Option<ConditionOperand>,
    continuation: ButtonContinuation,
) -> TableInteractionRule {
    TableInteractionRule {
        name: name.into(),
        description: String::new(),
        enabled: true,
        position,
        event: InteractionTriggerEvent::BeforeSave,
        save_scope: InteractionSaveScope::Both,
        only_when_changed_columns: Vec::new(),
        condition: InteractionCondition::Simple(ConditionGroup {
            combinator: ConditionCombinator::All,
            items: vec![ConditionNode::Leaf(ConditionClause {
                column: column.into(),
                operator,
                rhs,
            })],
        }),
        dialog: InteractionDialog {
            id: dialog_id.into(),
            title: "Check".into(),
            body: String::new(),
            tone: DialogTone::Warning,
            buttons: vec![DialogButton {
                id: "ok".into(),
                label: "OK".into(),
                variant: ButtonVariant::Default,
                continuation,
            }],
        },
        extra_dialogs: Vec::new(),
    }
}

fn steel_rule(name: &str, dialog_id: &str, script: &str) -> TableInteractionRule {
    TableInteractionRule {
        name: name.into(),
        description: String::new(),
        enabled: true,
        position: 0,
        event: InteractionTriggerEvent::BeforeSave,
        save_scope: InteractionSaveScope::Both,
        only_when_changed_columns: Vec::new(),
        condition: InteractionCondition::Steel {
            script: script.into(),
        },
        dialog: InteractionDialog {
            id: dialog_id.into(),
            title: "Check".into(),
            body: String::new(),
            tone: DialogTone::Warning,
            buttons: vec![DialogButton {
                id: "ok".into(),
                label: "OK".into(),
                variant: ButtonVariant::Default,
                continuation: ButtonContinuation::Proceed,
            }],
        },
        extra_dialogs: Vec::new(),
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
    create_table(&pool, &profile, "customers", &[("Name", "text", None)]).await;
    let table_id = create_table(
        &pool,
        &profile,
        "orders",
        &[
            ("Price", "money", Some("EUR")),
            ("StrictTotal", "money", Some("EUR")),
            ("SuggestedTotal", "money", Some("EUR")),
            ("Customer", "link(customers)", None),
            ("Stage", "enum_ledger(draft, sent)", None),
        ],
    )
    .await;

    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "StrictTotal".into(),
            script: "@Price".into(),
            description: String::new(),
            enforcement: ScriptEnforcement::Strict as i32,
            display_equation: String::new(),
        },
    )
    .await
    .expect("create strict script");
    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "SuggestedTotal".into(),
            script: "@Price".into(),
            description: String::new(),
            enforcement: ScriptEnforcement::Overridable as i32,
            display_equation: String::new(),
        },
    )
    .await
    .expect("create overridable script");

    let initial = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
        }))
        .await
        .expect("get initial interactions")
        .into_inner();
    assert!(initial.rules.is_empty());

    let valid_rule = simple_rule(
        "zero price",
        1,
        "zero-price",
        "Price",
        ConditionOperator::Equals,
        Some(ConditionOperand::Literal { value: "0".into() }),
        ButtonContinuation::SetFields {
            assignments: vec![FieldAssignment {
                column: "SuggestedTotal".into(),
                value: FieldValueSource::Literal { value: "10".into() },
            }],
            next: AfterSetFields::Proceed,
        },
    );

    // Data-plane user without SCRIPT manage permission is denied.
    let guest = create_user(&pool, &format!("ia_{}", Uuid::new_v4().simple()), rbac::GUEST).await;
    let denied = service
        .set_table_interactions(user_request(
            guest,
            SetTableInteractionsRequest {
                profile_name: profile.clone(),
                table_name: "orders".into(),
                rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
                expected_row_version: initial.row_version,
            },
        ))
        .await
        .expect_err("guest without SCRIPT permission must be denied");
    assert_eq!(denied.code(), Code::PermissionDenied);

    // Superadmin saves valid rule and bumps row_version.
    let saved = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
            expected_row_version: initial.row_version,
        }))
        .await
        .expect("save valid interaction rule")
        .into_inner();
    assert_eq!(saved.row_version, initial.row_version + 1);

    // Stale expected_row_version is rejected.
    let stale = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
            expected_row_version: initial.row_version,
        }))
        .await
        .expect_err("stale row version must be rejected");
    assert_eq!(stale.code(), Code::FailedPrecondition);

    // Saving identical rules is a no-op and keeps row_version.
    let noop = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&valid_rule)),
            expected_row_version: saved.row_version,
        }))
        .await
        .expect("no-op save")
        .into_inner();
    assert_eq!(noop.row_version, saved.row_version);

    // Reject SetFields into a strict scripted column, invalid Link literal, and unknown EnumLedger option.
    let invalid_rules = [
        simple_rule(
            "strict target",
            0,
            "strict-target",
            "Price",
            ConditionOperator::IsEmpty,
            None,
            ButtonContinuation::SetFields {
                assignments: vec![FieldAssignment {
                    column: "StrictTotal".into(),
                    value: FieldValueSource::Literal { value: "5".into() },
                }],
                next: AfterSetFields::Proceed,
            },
        ),
        simple_rule(
            "bad link",
            0,
            "bad-link",
            "Customer",
            ConditionOperator::Equals,
            Some(ConditionOperand::Literal {
                value: "not-an-id".into(),
            }),
            ButtonContinuation::Proceed,
        ),
        simple_rule(
            "bad enum",
            0,
            "bad-enum",
            "Stage",
            ConditionOperator::Equals,
            Some(ConditionOperand::Literal {
                value: "archived".into(),
            }),
            ButtonContinuation::Proceed,
        ),
    ];
    for invalid in invalid_rules {
        let error = service
            .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
                profile_name: profile.clone(),
                table_name: "orders".into(),
                rules: rules_to_proto(&[invalid]),
                expected_row_version: saved.row_version,
            }))
            .await
            .expect_err("invalid interaction rule must be rejected");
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

    let rule = simple_rule(
        "zero price",
        0,
        "zero-price",
        "Price",
        ConditionOperator::Equals,
        Some(ConditionOperand::Literal { value: "0".into() }),
        ButtonContinuation::Proceed,
    );
    service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: source.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(std::slice::from_ref(&rule)),
            expected_row_version: initial.row_version,
        }))
        .await
        .expect("store source rule");

    // copy_profile copies interaction rules.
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

    // Export blueprint and import into a fresh profile.
    let exported = export_profile_blueprint(
        &pool,
        ExportProfileBlueprintRequest {
            profile_name: source,
            table_names: Vec::new(),
        },
    )
    .await
    .expect("export blueprint");

    let fresh_target = unique_profile_name();
    let fresh_plan = plan_profile_blueprint_import(
        &pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: fresh_target.clone(),
            blueprint_json: exported.blueprint_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    )
    .await
    .expect("plan fresh import");
    assert!(fresh_plan.can_import, "{:?}", fresh_plan.actions);
    import_profile_blueprint(
        &pool,
        ImportProfileBlueprintRequest {
            target_profile_name: fresh_target.clone(),
            blueprint_json: exported.blueprint_json.clone(),
            expected_plan_sha256: fresh_plan.plan_sha256,
            keep_existing_tables: Vec::new(),
        },
        actor,
    )
    .await
    .expect("import into fresh profile");
    let imported_rules = service
        .get_table_interactions(superadmin_request(GetTableInteractionsRequest {
            profile_name: fresh_target,
            table_name: "orders".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rules_from_proto(imported_rules.rules).unwrap(), vec![rule.clone()]);

    // Reuse an existing table that matches columns but lacks the interaction rule.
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
    assert!(reuse_plan.can_import, "expected reuse without conflict: {:?}", reuse_plan.actions);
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
        &[
            ("Price", "money", Some("EUR")),
            ("Note", "text", None),
            ("Extra", "text", None),
        ],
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

    let uses_extra = simple_rule(
        "extra rule",
        0,
        "extra-dialog",
        "Extra",
        ConditionOperator::IsEmpty,
        None,
        ButtonContinuation::Proceed,
    );
    let opens_extra_dialog = simple_rule(
        "dependent rule",
        1,
        "dep-dialog",
        "Note",
        ConditionOperator::IsEmpty,
        None,
        ButtonContinuation::OpenDialog {
            dialog_id: "extra-dialog".into(),
        },
    );
    let shorthand_price = steel_rule(
        "shorthand price",
        "shorthand-dialog",
        "(money-eq @Price (money-new \"EUR\" (decimal \"0\")))",
    );

    let saved = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            rules: rules_to_proto(&[
                uses_extra,
                opens_extra_dialog,
                shorthand_price.clone(),
            ]),
            expected_row_version: initial.row_version,
        }))
        .await
        .expect("save interaction rules")
        .into_inner();

    // Removing Extra without cascade fails with FailedPrecondition.
    let blocked = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            new_table_name: "orders".into(),
            remove_column_ids: vec![extra_id],
            expected_row_version: saved.row_version,
            ..Default::default()
        },
    )
    .await
    .expect_err("column removal must block when referenced by an interaction rule");
    assert_eq!(blocked.code(), Code::FailedPrecondition);

    // Removing Extra with cascade_delete_interactions succeeds and prunes
    // both the referencing rule and its dependent OpenDialog rule.
    let removed = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            new_table_name: "orders".into(),
            remove_column_ids: vec![extra_id],
            expected_row_version: saved.row_version,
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

    // Renaming succeeds when Steel scripts only use `@Price` shorthand.
    let renamed = put_table_definition(
        &pool,
        PutTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            new_table_name: "invoices".into(),
            expected_row_version: removed.row_version,
            ..Default::default()
        },
    )
    .await
    .expect("rename with shorthand-only Steel rule must succeed");

    // Adding a Steel rule that explicitly names "invoices" blocks renaming away from "invoices".
    let explicit_table = steel_rule(
        "explicit table",
        "explicit-dialog",
        "(money-eq (steel_get_column \"invoices\" \"Price\") (money-new \"EUR\" (decimal \"0\")))",
    );
    let updated = service
        .set_table_interactions(superadmin_request(SetTableInteractionsRequest {
            profile_name: profile.clone(),
            table_name: "invoices".into(),
            rules: rules_to_proto(&[shorthand_price, explicit_table]),
            expected_row_version: renamed.row_version,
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
            expected_row_version: updated.row_version,
            ..Default::default()
        },
    )
    .await
    .expect_err("rename must block when Steel rule explicitly names the old table");
    assert_eq!(blocked_rename.code(), Code::FailedPrecondition);
}
