use crate::common::setup_test_db;
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::table_validation::{
    table_validation_service_server::TableValidationService, AllowedValues, CharacterConstraint,
    CharacterConstraintKind, CharacterLimits, FieldValidation, GetTableValidationRequest,
    PatternPosition, PatternPositionKind, PatternRule, PatternRules,
    ReplaceTableValidationRequest, UpdateFieldValidationRequest,
};
use server::table_definition::handlers::post_table_definition;
use server::table_validation::get::service::TableValidationSvc;
use std::time::{SystemTime, UNIX_EPOCH};
use sqlx::PgPool;
use tonic::{Code, Request};

struct ValidationTestContext {
    pool: PgPool,
    profile_name: String,
    table_name: String,
}

fn unique_table_name() -> String {
    format!(
        "validation_demo_{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after unix epoch")
            .as_nanos()
    )
}

async fn setup_validation_table() -> ValidationTestContext {
    let pool = setup_test_db().await;
    let table_name = unique_table_name();
    let profile_name = "default".to_string();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            columns: vec![
                ColumnDefinition {
                    name: "code".into(),
                    field_type: "text".into(),
                },
                ColumnDefinition {
                    name: "status".into(),
                    field_type: "text".into(),
                },
            ],
            indexes: vec![],
            links: vec![],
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
async fn update_field_validation_persists_and_get_returns_canonical_config() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };

    let update_response = TableValidationService::update_field_validation(
        &svc,
        Request::new(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "code".into(),
            validation: Some(FieldValidation {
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
                formatter: None,
                mask: None,
                required: true,
            }),
        }),
    )
    .await
    .expect("update_field_validation should succeed")
    .into_inner();

    assert!(update_response.success);

    let response = TableValidationService::get_table_validation(
        &svc,
        Request::new(GetTableValidationRequest {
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
async fn replace_table_validation_removes_omitted_fields() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };

    for data_key in ["code", "status"] {
        TableValidationService::update_field_validation(
            &svc,
            Request::new(UpdateFieldValidationRequest {
                profile_name: ctx.profile_name.clone(),
                table_name: ctx.table_name.clone(),
                data_key: data_key.into(),
                validation: Some(FieldValidation {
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
                    formatter: None,
                    mask: None,
                    required: false,
                }),
            }),
        )
        .await
        .expect("seed update should succeed");
    }

    let replace_response = TableValidationService::replace_table_validation(
        &svc,
        Request::new(ReplaceTableValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            fields: vec![FieldValidation {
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
                formatter: None,
                mask: None,
                required: false,
            }],
        }),
    )
    .await
    .expect("replace should succeed")
    .into_inner();

    assert!(replace_response.success);

    let response = TableValidationService::get_table_validation(
        &svc,
        Request::new(GetTableValidationRequest {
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
async fn update_field_validation_rejects_unknown_column() {
    let ctx = setup_validation_table().await;
    let svc = TableValidationSvc {
        db: ctx.pool.clone(),
    };

    let error = TableValidationService::update_field_validation(
        &svc,
        Request::new(UpdateFieldValidationRequest {
            profile_name: ctx.profile_name.clone(),
            table_name: ctx.table_name.clone(),
            data_key: "missing_column".into(),
            validation: Some(FieldValidation {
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
                formatter: None,
                mask: None,
                required: false,
            }),
        }),
    )
    .await
    .expect_err("unknown column should fail");

    assert_eq!(error.code(), Code::InvalidArgument);
    assert!(error.message().contains("missing_column"));
}
