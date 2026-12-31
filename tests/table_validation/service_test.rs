use crate::common::{setup_isolated_db, superadmin_request, test_profile_name};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::table_validation::validation_set_rule_item::Source as ValidationSetRuleItemSource;
use common::proto::kompress::table_validation::{
    AllowedValues, ApplyValidationSetRequest, CharacterConstraint, CharacterConstraintKind,
    CharacterLimits, FieldValidation, GetTableValidationRequest, ListValidationRulesRequest,
    ListValidationSetsRequest, PatternPosition, PatternPositionKind, PatternRule, PatternRules,
    ReplaceTableValidationRequest, UpdateFieldValidationRequest, UpsertValidationRuleRequest,
    UpsertValidationSetRequest, ValidationRuleDefinition, ValidationSetDefinition,
    ValidationSetRuleItem, table_validation_service_server::TableValidationService,
};
use server::db::DatabaseContext;
use server::table_definition::post_table_definition;
use server::table_validation::grpc::TableValidationSvc;
use tonic::Code;

struct ValidationTestContext {
    pool: DatabaseContext,
    profile_name: String,
    table_name: String,
}

fn unique_table_name() -> String {
    format!("validation_demo_{}", jiff::Timestamp::now().as_nanosecond())
}

async fn setup_validation_table() -> ValidationTestContext {
    let pool = setup_isolated_db().await;
    let table_name = unique_table_name();
    let profile_name = test_profile_name(&pool).await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            columns: vec![
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: 0,
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    exchange_rate: None,
                    required: false,
                    unique: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    rounding: 0,
                    name: "code".into(),
                    field_type: "text".into(),
                    currency: String::new(),
                },
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: 0,
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    exchange_rate: None,
                    required: false,
                    unique: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    rounding: 0,
                    name: "status".into(),
                    field_type: "text".into(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("failed to create validation test table");

    ValidationTestContext {
        pool,
        profile_name,
        table_name,
    }
}

#[tokio::test]
#[parallel(db)]
async fn update_field_validation_persists_and_get_returns_canonical_config() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };

    let error = TableValidationService::update_field_validation(
        &svc,
        superadmin_request(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            validation: Some(FieldValidation::default()),
            update_mask: None,
        }),
    )
    .await
    .expect_err("an omitted update mask must be rejected");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);

    let update_response = TableValidationService::update_field_validation(
        &svc,
        superadmin_request(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            validation: Some(FieldValidation { required_by: Vec::new(),
                data_key: "ignored_by_server".into(),
                limits: Some(CharacterLimits {
                    min: 2,
                    max: 8,
                    warn_at: Some(6),
                    count_mode: 0,
                }),
                pattern: Some(PatternRules {
                    rules: vec![PatternRule {
                        position: Some(PatternPosition {
                            kind: PatternPositionKind::PatternPositionSingle as i32,
                            single: 0,
                            start: 0,
                            end: 0,
                            positions: vec![],
                        }),
                        constraint: Some(CharacterConstraint {
                            kind: CharacterConstraintKind::CharacterConstraintAlphabetic as i32,
                            exact: None,
                            one_of: vec![],
                            regex: None,
                        }),
                    }],
                    description: Some(" Code format ".into()),
                }),
                allowed_values: Some(AllowedValues {
                    values: vec![" A1 ".into(), "B2".into()],
                    allow_empty: false,
                    case_insensitive: true,
                }),
                external_validation_enabled: true,
                mask: None,
                required: true,
                locked: false,
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: [
                    "limits",
                    "pattern",
                    "allowed_values",
                    "external_validation_enabled",
                    "mask",
                    "required",
                    "locked",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            }),
        }),
    )
    .await
    .expect("update_field_validation should succeed")
    .into_inner();

    assert!(update_response.success);

    let response = TableValidationService::get_table_validation(
        &svc,
        superadmin_request(GetTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
        }),
    )
    .await
    .expect("get_table_validation should succeed")
    .into_inner();

    assert_eq!(response.fields.len(), 1);

    let field = &response.fields[0];
    assert_eq!(field.data_key, "code");
    assert!(field.required);
    assert!(field.external_validation_enabled);

    let limits = field.limits.as_ref().expect("limits should exist");
    assert_eq!(limits.min, 2);
    assert_eq!(limits.max, 8);
    assert_eq!(limits.warn_at, Some(6));

    let allowed_values = field
        .allowed_values
        .as_ref()
        .expect("allowed values should exist");
    assert_eq!(
        allowed_values.values,
        vec!["A1".to_string(), "B2".to_string()]
    );
    assert!(!allowed_values.allow_empty);
    assert!(allowed_values.case_insensitive);
}

#[tokio::test]
#[parallel(db)]
async fn the_guide_of_a_code_list_reaches_the_clients_without_pattern_rules() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };
    let guide = PatternRules {
        rules: vec![],
        description: Some("H87 je kus.\nKGM je kilogram.".into()),
    };
    TableValidationService::update_field_validation(
        &svc,
        superadmin_request(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            validation: Some(FieldValidation {
                pattern: Some(guide.clone()),
                allowed_values: Some(AllowedValues {
                    values: vec!["H87".into(), "KGM".into()],
                    allow_empty: true,
                    case_insensitive: false,
                }),
                ..Default::default()
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["pattern".into(), "allowed_values".into()],
            }),
        }),
    )
    .await
    .expect("a guide needs no pattern rules");

    let response = TableValidationService::get_table_validation(
        &svc,
        superadmin_request(GetTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
        }),
    )
    .await
    .expect("get_table_validation should succeed")
    .into_inner();
    let field = response.fields.iter().find(|field| field.data_key == "code").unwrap();
    assert_eq!(field.pattern.as_ref(), Some(&guide));
    assert_eq!(field.allowed_values.as_ref().unwrap().values, ["H87", "KGM"]);
}

#[tokio::test]
#[parallel(db)]
async fn field_mask_preserves_unselected_options_and_can_remove_them_explicitly() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };
    let validation = FieldValidation { required_by: Vec::new(),
        data_key: String::new(),
        limits: None,
        pattern: None,
        allowed_values: Some(AllowedValues {
            values: vec!["draft".into(), "posted".into()],
            allow_empty: true,
            case_insensitive: false,
        }),
        external_validation_enabled: false,
        mask: None,
        required: false,
        locked: false,
    };
    TableValidationService::update_field_validation(
        &svc,
        superadmin_request(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "status".into(),
            validation: Some(validation),
            update_mask: Some(prost_types::FieldMask {
                paths: [
                    "limits",
                    "pattern",
                    "allowed_values",
                    "external_validation_enabled",
                    "mask",
                    "required",
                    "locked",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            }),
        }),
    )
    .await
    .expect("initial full validation update should succeed");

    let mut required_patch = FieldValidation { required_by: Vec::new(),
        data_key: String::new(),
        limits: None,
        pattern: None,
        allowed_values: None,
        external_validation_enabled: false,
        mask: None,
        required: true,
        locked: false,
    };
    TableValidationService::update_field_validation(
        &svc,
        superadmin_request(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "status".into(),
            validation: Some(required_patch.clone()),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["required".into()],
            }),
        }),
    )
    .await
    .expect("required patch should succeed");

    let response = TableValidationService::get_table_validation(
        &svc,
        superadmin_request(GetTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
        }),
    )
    .await
    .expect("patched validation should be readable")
    .into_inner();
    let status = response
        .fields
        .iter()
        .find(|field| field.data_key == "status")
        .expect("status validation should exist");
    assert!(status.required);
    assert_eq!(
        status.allowed_values.as_ref().unwrap().values,
        ["draft", "posted"]
    );

    required_patch.required = false;
    TableValidationService::update_field_validation(
        &svc,
        superadmin_request(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "status".into(),
            validation: Some(required_patch),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["allowed_values".into()],
            }),
        }),
    )
    .await
    .expect("explicit allowed-values removal should succeed");

    let response = TableValidationService::get_table_validation(
        &svc,
        superadmin_request(GetTableValidationRequest {
            profile_name: ctx.profile_name,
            table_name: ctx.table_name,
        }),
    )
    .await
    .expect("validation should remain readable")
    .into_inner();
    let status = response
        .fields
        .iter()
        .find(|field| field.data_key == "status")
        .expect("required validation should remain");
    assert!(status.required);
    assert!(status.allowed_values.is_none());
}

#[tokio::test]
#[parallel(db)]
async fn replace_table_validation_removes_omitted_fields() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };

    for data_key in ["code", "status"] {
        TableValidationService::update_field_validation(
            &svc,
            superadmin_request(UpdateFieldValidationRequest {
                profile_name: ctx.profile_name.clone(),
                table_name: ctx.table_name.clone(),
                data_key: data_key.into(),
                validation: Some(FieldValidation { required_by: Vec::new(),
                    data_key: data_key.into(),
                    limits: Some(CharacterLimits {
                        min: 1,
                        max: 10,
                        warn_at: None,
                        count_mode: 0,
                    }),
                    pattern: None,
                    allowed_values: None,
                    external_validation_enabled: false,
                    mask: None,
                    required: false,
                    locked: false,
                }),
                update_mask: Some(prost_types::FieldMask {
                    paths: [
                        "limits",
                        "pattern",
                        "allowed_values",
                        "external_validation_enabled",
                        "mask",
                        "required",
                        "locked",
                    ]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                }),
            }),
        )
        .await
        .expect("seed update should succeed");
    }

    let replace_response = TableValidationService::replace_table_validation(
        &svc,
        superadmin_request(ReplaceTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            fields: vec![FieldValidation { required_by: Vec::new(),
                data_key: "status".into(),
                limits: None,
                pattern: Some(PatternRules {
                    rules: vec![PatternRule {
                        position: Some(PatternPosition {
                            kind: PatternPositionKind::PatternPositionRange as i32,
                            single: 0,
                            start: 0,
                            end: 2,
                            positions: vec![],
                        }),
                        constraint: Some(CharacterConstraint {
                            kind: CharacterConstraintKind::CharacterConstraintRegex as i32,
                            exact: None,
                            one_of: vec![],
                            regex: Some("^[A-Z]$".into()),
                        }),
                    }],
                    description: None,
                }),
                allowed_values: None,
                external_validation_enabled: false,
                mask: None,
                required: false,
                locked: false,
            }],
        }),
    )
    .await
    .expect("replace should succeed")
    .into_inner();

    assert!(replace_response.success);

    let response = TableValidationService::get_table_validation(
        &svc,
        superadmin_request(GetTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
        }),
    )
    .await
    .expect("get should succeed")
    .into_inner();

    assert_eq!(response.fields.len(), 1);
    assert_eq!(response.fields[0].data_key, "status");
    assert!(response.fields[0].pattern.is_some());
    assert!(response.fields[0].limits.is_none());
}

#[tokio::test]
#[parallel(db)]
async fn update_field_validation_rejects_unknown_column() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };

    let error = TableValidationService::update_field_validation(
        &svc,
        superadmin_request(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "missing_column".into(),
            validation: Some(FieldValidation { required_by: Vec::new(),
                data_key: "missing_column".into(),
                limits: Some(CharacterLimits {
                    min: 1,
                    max: 5,
                    warn_at: None,
                    count_mode: 0,
                }),
                pattern: None,
                allowed_values: None,
                external_validation_enabled: false,
                mask: None,
                required: false,
                locked: false,
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: [
                    "limits",
                    "pattern",
                    "allowed_values",
                    "external_validation_enabled",
                    "mask",
                    "required",
                    "locked",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            }),
        }),
    )
    .await
    .expect_err("unknown column should fail");

    assert_eq!(error.code(), Code::InvalidArgument);
    assert!(error.message().contains("missing_column"));
}

#[tokio::test]
#[parallel(db)]
async fn validation_set_applies_resolved_rules_to_field() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };

    TableValidationService::upsert_validation_rule(
        &svc,
        superadmin_request(UpsertValidationRuleRequest {
            profile_name: ctx.profile_name.clone(),
            rule: Some(ValidationRuleDefinition {
                id: None,
                name: "phone-length".into(),
                description: None,
                validation: Some(FieldValidation { required_by: Vec::new(),
                    data_key: "ignored".into(),
                    limits: Some(CharacterLimits {
                        min: 10,
                        max: 10,
                        warn_at: None,
                        count_mode: 0,
                    }),
                    pattern: None,
                    allowed_values: None,
                    external_validation_enabled: false,
                    mask: None,
                    required: true,
                    locked: false,
                }),
            }),
        }),
    )
    .await
    .expect("length rule should save");

    TableValidationService::upsert_validation_rule(
        &svc,
        superadmin_request(UpsertValidationRuleRequest {
            profile_name: ctx.profile_name.clone(),
            rule: Some(ValidationRuleDefinition {
                id: None,
                name: "digits-only".into(),
                description: None,
                validation: Some(FieldValidation { required_by: Vec::new(),
                    data_key: "ignored".into(),
                    limits: None,
                    pattern: Some(PatternRules {
                        rules: vec![PatternRule {
                            position: Some(PatternPosition {
                                kind: PatternPositionKind::PatternPositionFrom as i32,
                                single: 0,
                                start: 0,
                                end: 0,
                                positions: vec![],
                            }),
                            constraint: Some(CharacterConstraint {
                                kind: CharacterConstraintKind::CharacterConstraintNumeric as i32,
                                exact: None,
                                one_of: vec![],
                                regex: None,
                            }),
                        }],
                        description: None,
                    }),
                    allowed_values: None,
                    external_validation_enabled: false,
                    mask: None,
                    required: false,
                    locked: false,
                }),
            }),
        }),
    )
    .await
    .expect("digits rule should save");

    TableValidationService::upsert_validation_set(
        &svc,
        superadmin_request(UpsertValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            set: Some(ValidationSetDefinition {
                name: "phone".into(),
                description: Some("Phone number".into()),
                rule_items: vec![
                    ValidationSetRuleItem {
                        position: 0,
                        name: Some("phone-length".into()),
                        description: None,
                        source: Some(ValidationSetRuleItemSource::GlobalRuleName(
                            "phone-length".into(),
                        )),
                    },
                    ValidationSetRuleItem {
                        position: 1,
                        name: Some("digits-only".into()),
                        description: None,
                        source: Some(ValidationSetRuleItemSource::GlobalRuleName(
                            "digits-only".into(),
                        )),
                    },
                ],
                resolved_validation: None,
            }),
        }),
    )
    .await
    .expect("set should save");

    let sets = TableValidationService::list_validation_sets(
        &svc,
        superadmin_request(ListValidationSetsRequest {
            profile_name: ctx.profile_name.clone(),
        }),
    )
    .await
    .expect("sets should list")
    .into_inner();

    assert_eq!(sets.sets.len(), 1);
    let resolved = sets.sets[0]
        .resolved_validation
        .as_ref()
        .expect("set should include resolved validation");
    assert!(resolved.required);
    assert!(resolved.limits.is_some());
    assert!(resolved.pattern.is_some());

    TableValidationService::apply_validation_set(
        &svc,
        superadmin_request(ApplyValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            set_name: "phone".into(),
        }),
    )
    .await
    .expect("set should apply");

    let response = TableValidationService::get_table_validation(
        &svc,
        superadmin_request(GetTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
        }),
    )
    .await
    .expect("get should succeed")
    .into_inner();

    assert_eq!(response.fields.len(), 1);
    let field = &response.fields[0];
    assert_eq!(field.data_key, "code");
    assert!(field.required);
    assert_eq!(field.limits.as_ref().expect("limits").min, 10);
    assert_eq!(field.pattern.as_ref().expect("pattern").rules.len(), 1);
}

#[tokio::test]
#[parallel(db)]
async fn inline_validation_set_applies_without_listing_inline_rule_globally() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };
    let set_name = format!("inline-only-{}", ctx.table_name);
    let inline_name = format!("inline-length-{}", ctx.table_name);

    TableValidationService::upsert_validation_set(
        &svc,
        superadmin_request(UpsertValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            set: Some(ValidationSetDefinition {
                name: set_name.clone(),
                description: None,
                rule_items: vec![ValidationSetRuleItem {
                    position: 0,
                    name: Some(inline_name.clone()),
                    description: Some("Private length".into()),
                    source: Some(ValidationSetRuleItemSource::InlineValidation(
                        limits_validation(3, 3),
                    )),
                }],
                resolved_validation: None,
            }),
        }),
    )
    .await
    .expect("inline set should save");

    let rules = TableValidationService::list_validation_rules(
        &svc,
        superadmin_request(ListValidationRulesRequest {
            profile_name: ctx.profile_name.clone(),
        }),
    )
    .await
    .expect("global rules should list")
    .into_inner();

    assert!(!rules.rules.iter().any(|rule| rule.name == inline_name));

    let sets = TableValidationService::list_validation_sets(
        &svc,
        superadmin_request(ListValidationSetsRequest {
            profile_name: ctx.profile_name.clone(),
        }),
    )
    .await
    .expect("sets should list")
    .into_inner();
    let set = sets
        .sets
        .iter()
        .find(|set| set.name == set_name)
        .expect("inline set should be listed");

    assert_eq!(set.rule_items.len(), 1);
    assert_eq!(
        set.resolved_validation
            .as_ref()
            .expect("resolved validation")
            .limits
            .as_ref()
            .expect("limits")
            .min,
        3
    );

    TableValidationService::apply_validation_set(
        &svc,
        superadmin_request(ApplyValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            set_name,
        }),
    )
    .await
    .expect("inline set should apply");

    let response = TableValidationService::get_table_validation(
        &svc,
        superadmin_request(GetTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
        }),
    )
    .await
    .expect("get should succeed")
    .into_inner();

    assert_eq!(response.fields[0].limits.as_ref().expect("limits").max, 3);
}

#[tokio::test]
#[parallel(db)]
async fn mixed_validation_set_resolves_global_updates_and_private_inline_updates() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };
    let global_name = format!("required-{}", ctx.table_name);
    let mixed_set = format!("mixed-{}", ctx.table_name);
    let private_set = format!("private-{}", ctx.table_name);

    upsert_required_rule(&svc, &ctx.profile_name, &global_name, false).await;

    upsert_inline_limits_set(&svc, &ctx.profile_name, &private_set, 2).await;
    upsert_mixed_set(&svc, &ctx.profile_name, &mixed_set, &global_name, 4).await;

    let applied = TableValidationService::apply_validation_set(
        &svc,
        superadmin_request(ApplyValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            set_name: mixed_set.clone(),
        }),
    )
    .await
    .expect("mixed set should apply")
    .into_inner()
    .validation
    .expect("applied validation should be returned");

    assert!(applied.required);
    assert_eq!(applied.limits.as_ref().expect("limits").min, 4);
    assert!(!applied.external_validation_enabled);

    upsert_required_rule(&svc, &ctx.profile_name, &global_name, true).await;

    let applied_after_global_update = TableValidationService::apply_validation_set(
        &svc,
        superadmin_request(ApplyValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "status".into(),
            set_name: mixed_set.clone(),
        }),
    )
    .await
    .expect("mixed set should use updated global rule")
    .into_inner()
    .validation
    .expect("applied validation should be returned");

    assert!(applied_after_global_update.required);
    assert!(applied_after_global_update.external_validation_enabled);
    assert_eq!(
        applied_after_global_update
            .limits
            .as_ref()
            .expect("limits")
            .min,
        4
    );

    upsert_mixed_set(&svc, &ctx.profile_name, &mixed_set, &global_name, 6).await;

    let mixed_after_inline_update = TableValidationService::apply_validation_set(
        &svc,
        superadmin_request(ApplyValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            set_name: mixed_set,
        }),
    )
    .await
    .expect("mixed set should apply updated inline rule")
    .into_inner()
    .validation
    .expect("applied validation should be returned");

    assert_eq!(
        mixed_after_inline_update
            .limits
            .as_ref()
            .expect("limits")
            .min,
        6
    );

    let private_after_other_set_update = TableValidationService::apply_validation_set(
        &svc,
        superadmin_request(ApplyValidationSetRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "status".into(),
            set_name: private_set,
        }),
    )
    .await
    .expect("private set should keep its own inline rule")
    .into_inner()
    .validation
    .expect("applied validation should be returned");

    assert_eq!(
        private_after_other_set_update
            .limits
            .as_ref()
            .expect("limits")
            .min,
        2
    );
    assert!(!private_after_other_set_update.required);
}

fn limits_validation(min: u32, max: u32) -> FieldValidation {
    FieldValidation { required_by: Vec::new(),
        data_key: "ignored".into(),
        limits: Some(CharacterLimits {
            min,
            max,
            warn_at: None,
            count_mode: 0,
        }),
        pattern: None,
        allowed_values: None,
        external_validation_enabled: false,
        mask: None,
        required: false,
        locked: false,
    }
}

async fn upsert_required_rule(
    svc: &TableValidationSvc,
    profile_name: &str,
    rule_name: &str,
    external_validation_enabled: bool,
) {
    TableValidationService::upsert_validation_rule(
        svc,
        superadmin_request(UpsertValidationRuleRequest {
            profile_name: profile_name.to_string(),
            rule: Some(ValidationRuleDefinition {
                id: None,
                name: rule_name.to_string(),
                description: None,
                validation: Some(FieldValidation { required_by: Vec::new(),
                    data_key: "ignored".into(),
                    limits: None,
                    pattern: None,
                    allowed_values: None,
                    external_validation_enabled,
                    mask: None,
                    required: true,
                    locked: false,
                }),
            }),
        }),
    )
    .await
    .expect("required global rule should save");
}

async fn upsert_inline_limits_set(
    svc: &TableValidationSvc,
    profile_name: &str,
    set_name: &str,
    min: u32,
) {
    TableValidationService::upsert_validation_set(
        svc,
        superadmin_request(UpsertValidationSetRequest {
            profile_name: profile_name.to_string(),
            set: Some(ValidationSetDefinition {
                name: set_name.to_string(),
                description: None,
                rule_items: vec![ValidationSetRuleItem {
                    position: 0,
                    name: Some("private-length".into()),
                    description: None,
                    source: Some(ValidationSetRuleItemSource::InlineValidation(
                        limits_validation(min, min),
                    )),
                }],
                resolved_validation: None,
            }),
        }),
    )
    .await
    .expect("inline set should save");
}

async fn upsert_mixed_set(
    svc: &TableValidationSvc,
    profile_name: &str,
    set_name: &str,
    global_rule_name: &str,
    min: u32,
) {
    TableValidationService::upsert_validation_set(
        svc,
        superadmin_request(UpsertValidationSetRequest {
            profile_name: profile_name.to_string(),
            set: Some(ValidationSetDefinition {
                name: set_name.to_string(),
                description: None,
                rule_items: vec![
                    ValidationSetRuleItem {
                        position: 0,
                        name: Some(global_rule_name.to_string()),
                        description: None,
                        source: Some(ValidationSetRuleItemSource::GlobalRuleName(
                            global_rule_name.to_string(),
                        )),
                    },
                    ValidationSetRuleItem {
                        position: 1,
                        name: Some("mixed-private-length".into()),
                        description: None,
                        source: Some(ValidationSetRuleItemSource::InlineValidation(
                            limits_validation(min, min),
                        )),
                    },
                ],
                resolved_validation: None,
            }),
        }),
    )
    .await
    .expect("mixed set should save");
}
