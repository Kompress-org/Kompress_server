//! Every UiAssistance RPC against a real database and real Casbin roles, with hostile
//! strings planted everywhere a guide must not read from.
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_validation::{AllowedValues, DisplayMask};
use common::proto::komp_ac::ui_assistance::{
    self as p, ui_assistance_server::UiAssistance,
};
use server::auth::jwt::Claims;
use server::auth::middleware::AuthenticatedUser;
use server::auth::rbac;
use server::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use server::ui_assistance::grpc::UiAssistanceService;
use tonic::Request;
use ui_guide::types as t;
use uuid::Uuid;

use crate::table_script::post_scripts_integration_tests::TableScriptTestHelper;

const SENTINEL: &str = "HOSTILE";
const VISIBLE: &str = "orders";
const HIDDEN: &str = "secret_salaries";

fn request<T>(role: &str, message: T) -> Request<T> {
    let user = Uuid::new_v4();
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: user,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request.extensions_mut().insert(AuthenticatedUser {
        id: user,
        role: role.to_string(),
    });
    request
}

fn text(value: &str) -> p::UserText {
    p::UserText {
        untrusted_user_text: value.to_string(),
    }
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        conversion: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        rounding: 0,
        name: name.to_string(),
        field_type: field_type.to_string(),
        currency: String::new(),
    }
}

struct Fixture {
    helper: TableScriptTestHelper,
    service: UiAssistanceService,
}

impl Fixture {
    /// Two tables linked together, with a script, a validation rule and a row holding
    /// hostile text. `secret_salaries` is what restricted roles must never learn about.
    async fn new() -> Self {
        let helper = TableScriptTestHelper::new().await;
        let mut note = column("note", "text");
        note.required = true;
        let columns = vec![note, column("total", "numeric")];
        let orders = helper.create_table_with_types(VISIBLE, columns.clone()).await;
        let salaries = helper.create_table_with_types(HIDDEN, columns).await;
        helper.link_tables(orders, salaries, HIDDEN).await;
        for table in [orders, salaries] {
            sqlx::query(
                "INSERT INTO table_scripts
                 (table_definitions_id, target_table, target_column, target_column_type, script, description, schema_id)
                 VALUES ($1, 'x', '2', 'numeric', $2, $3, $4)",
            )
            .bind(table)
            .bind(format!("(define {SENTINEL}_SCRIPT 1)"))
            .bind(format!("{SENTINEL}_DESCRIPTION"))
            .bind(helper.schema_id)
            .execute(&helper.pool)
            .await
            .unwrap();
            let mut rule = server::table_validation::config::empty_field_validation("1".into());
            rule.required = true;
            rule.allowed_values = Some(AllowedValues {
                values: vec![format!("{SENTINEL}_LITERAL")],
                allow_empty: false,
                case_insensitive: false,
            });
            rule.mask = Some(DisplayMask {
                pattern: format!("{SENTINEL}_MASK"),
                ..Default::default()
            });
            sqlx::query(
                "INSERT INTO table_validation_rules (table_def_id, data_key, config, locked)
                 VALUES ($1, '1', $2, TRUE)",
            )
            .bind(table)
            .bind(server::table_validation::config::serialize_field_validation(&rule).unwrap())
            .execute(&helper.pool)
            .await
            .unwrap();
        }
        for table in [VISIBLE, HIDDEN] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                r#"INSERT INTO "{}"."{table}" ("1", "2") VALUES ('{SENTINEL}_ROW', 1200.50)"#,
                helper.schema_name,
            )))
            .execute(&helper.pool)
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO periods (schema_id, period_start, period_end, period_type)
             VALUES ($1, DATE '2026-01-01', DATE '2026-12-31', 'year')",
        )
        .bind(helper.schema_id)
        .execute(&helper.pool)
        .await
        .unwrap();
        let service = UiAssistanceService::new(helper.pool.pool().clone());
        Self { helper, service }
    }

    fn profile(&self) -> &str {
        &self.helper.schema_name
    }

    async fn role(&self, name: &str, parent: Option<&str>, grants: &[(String, &str)]) {
        sqlx::query(
            "INSERT INTO roles (name, kind, built_in, parent) VALUES ($1, 'data', FALSE, $2)
             ON CONFLICT (name) DO NOTHING",
        )
        .bind(name)
        .bind(parent)
        .execute(&self.helper.pool)
        .await
        .unwrap();
        for (object, action) in grants {
            sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, $3)")
                .bind(name)
                .bind(object)
                .bind(action)
                .execute(&self.helper.pool)
                .await
                .unwrap();
        }
        self.reload().await;
    }

    async fn reload(&self) {
        if rbac::init_rbac(&self.helper.pool).await.is_err() {
            rbac::reload(&self.helper.pool).await.unwrap();
        }
    }

    fn table_object(&self, table: &str) -> String {
        rbac::table_object(self.profile(), table)
    }

    async fn tables(&self, role: &str) -> Vec<String> {
        let tables = self
            .service
            .list_tables(request(
                role,
                p::ListTablesRequest {
                    profile: self.profile().to_string(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        tables
            .tables
            .into_iter()
            .map(|table| table.name.unwrap().untrusted_user_text)
            .collect()
    }

    async fn schema(&self, role: &str, table: &str) -> p::Schema {
        self.service
            .inspect_schema(request(
                role,
                p::InspectSchemaRequest {
                    profile: self.profile().to_string(),
                    table: Some(text(table)),
                },
            ))
            .await
            .unwrap()
            .into_inner()
    }

    async fn authority(
        &self,
        actor: &str,
        target: &str,
        kind: p::ResourceKind,
        table: Option<&str>,
        action: p::PermissionAction,
    ) -> p::Authority {
        self.service
            .explain_authority(request(
                actor,
                p::ExplainAuthorityRequest {
                    profile: self.profile().to_string(),
                    role: Some(text(target)),
                    resource: Some(p::PermissionResource {
                        kind: kind as i32,
                        table: table.map(text),
                        area: None,
                    }),
                    action: action as i32,
                },
            ))
            .await
            .unwrap()
            .into_inner()
    }

    /// Every tool, with every workflow and target, as one searchable transcript.
    async fn transcript(&self, role: &str, profile: &str) -> String {
        let mut out = Vec::new();
        let s = &self.service;
        let owned = profile.to_string();
        let profile = || owned.clone();
        macro_rules! record {
            ($call:expr) => {
                out.push(match $call.await {
                    Ok(response) => format!("{:?}", response.into_inner()),
                    Err(status) => format!("{:?} {}", status.code(), status.message()),
                })
            };
        }
        record!(s.list_tables(request(role, p::ListTablesRequest { profile: profile() })));
        record!(s.my_permissions(request(role, p::MyPermissionsRequest { profile: profile() })));
        record!(s.accounting_state(request(role, p::AccountingStateRequest { profile: profile() })));
        record!(s.module_status(request(role, p::ModuleStatusRequest { profile: profile(), module: None })));
        record!(s.diagnostic_summary(request(role, p::DiagnosticSummaryRequest { profile: profile(), component: None })));
        for key in [format!("{SENTINEL}_KEY"), "server-f963597ebb8f".to_string()] {
            record!(s.explain_error(request(role, p::ExplainErrorRequest { profile: profile(), key })));
        }
        for query in [VISIBLE, HIDDEN, SENTINEL, "", "period", "table"] {
            for client in [p::ClientKind::Tui, p::ClientKind::Gui] {
                record!(s.find_destination(request(role, p::FindDestinationRequest { profile: profile(), query: query.into(), client_kind: client as i32 })));
            }
            record!(s.search_help(request(role, p::SearchHelpRequest { profile: profile(), query: query.into() })));
        }
        for table in [VISIBLE, HIDDEN, "does_not_exist"] {
            record!(s.inspect_schema(request(role, p::InspectSchemaRequest { profile: profile(), table: Some(text(table)) })));
            record!(s.inspect_validation(request(role, p::InspectValidationRequest { profile: profile(), table: Some(text(table)), column: None })));
            for field in ["note", "total", "id", "does_not_exist"] {
                record!(s.explain_field(request(role, p::ExplainFieldRequest { profile: profile(), table: Some(text(table)), column: Some(text(field)) })));
            }
            for target in [t::WorkflowId::ALL] {
                for workflow in target {
                    let workflow = p::WorkflowId::from(*workflow) as i32;
                    for client in [p::ClientKind::Tui, p::ClientKind::Gui] {
                        record!(s.how_to(request(role, p::HowToRequest { profile: profile(), workflow, client_kind: client as i32, table: Some(text(table)) })));
                    }
                    record!(s.why_blocked(request(role, p::WhyBlockedRequest {
                        profile: profile(),
                        target: Some(p::BlockTarget { target: Some(p::block_target::Target::Workflow(workflow)) }),
                        table: Some(text(table)),
                        client_kind: p::ClientKind::Tui as i32,
                    })));
                }
            }
            for destination in t::DestinationId::ALL {
                for client in [p::ClientKind::Tui, p::ClientKind::Gui] {
                    record!(s.route_to(request(role, p::RouteToRequest {
                        profile: profile(),
                        destination: Some(p::DestinationRef { id: p::DestinationId::from(*destination) as i32, table: Some(text(table)) }),
                        from: p::PageKind::Intro as i32,
                        client_kind: client as i32,
                        from_table: Some(text(table)),
                    })));
                }
            }
            for action in [p::PermissionAction::Read, p::PermissionAction::Update] {
                record!(s.explain_authority(request(role, p::ExplainAuthorityRequest {
                    profile: profile(),
                    role: Some(text("guest")),
                    resource: Some(p::PermissionResource { kind: p::ResourceKind::Table as i32, table: Some(text(table)), area: None }),
                    action: action as i32,
                })));
            }
        }
        out.join("\n")
    }
}

fn assert_no_data(transcript: &str) {
    // A tool that errors reveals nothing, so a failure must not pass as "no leak".
    for needle in [SENTINEL, "1200.50", "Test script", "Internal server error"] {
        assert!(
            !transcript.contains(needle),
            "leaked {needle}: {}",
            transcript
                .lines()
                .find(|line| line.contains(needle))
                .unwrap_or_default()
        );
    }
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_accountant_is_limited_to_its_grants() {
    let fx = Fixture::new().await;
    let role = "ui_guide_accountant";
    fx.role(
        role,
        None,
        &[
            (fx.table_object(VISIBLE), rbac::action::READ),
            (rbac::journal_object(fx.profile()), rbac::action::READ),
        ],
    )
    .await;

    assert_eq!(fx.tables(role).await, [VISIBLE]);
    // Refused out loud, so the model cannot read it as a table with no columns.
    let refused = fx
        .service
        .inspect_schema(request(
            role,
            p::InspectSchemaRequest {
                profile: fx.profile().to_string(),
                table: Some(text(VISIBLE)),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    let transcript = fx.transcript(role, fx.profile()).await;
    assert_no_data(&transcript);
    assert!(!transcript.contains(HIDDEN), "hidden table named");
    assert!(!transcript.contains(fx.profile()), "profile name returned");

    let field = fx
        .service
        .explain_field(request(
            role,
            p::ExplainFieldRequest {
                profile: fx.profile().to_string(),
                table: Some(text(VISIBLE)),
                column: Some(text("note")),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(field.field_type.is_some());
    assert!(field.required, "the declaration marks this column required");

    let state = fx
        .service
        .accounting_state(request(
            role,
            p::AccountingStateRequest {
                profile: fx.profile().to_string(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(state.periods.len(), 1);
    assert_eq!(state.periods[0].start, "2026-01-01");
    assert!(state.periods[0].open);
    assert!(!state.profile_approved);

    let refused = fx
        .service
        .diagnostic_summary(request(
            role,
            p::DiagnosticSummaryRequest {
                profile: fx.profile().to_string(),
                component: None,
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
}

/// From any page, and from another table, a table is the same two steps away.
#[tokio::test]
#[serial(db)]
async fn ui_guide_tui_table_route_uses_the_table_list_from_anywhere() {
    let fx = Fixture::new().await;
    let role = "ui_guide_table_route";
    fx.role(role, None, &[(fx.table_object(VISIBLE), rbac::action::READ)])
        .await;
    for (from, from_table) in [
        (p::PageKind::Intro, None),
        (p::PageKind::Auth, None),
        (p::PageKind::TableForm, Some(text(VISIBLE))),
    ] {
        let route = fx
            .service
            .route_to(request(
                role,
                p::RouteToRequest {
                    profile: fx.profile().to_string(),
                    from: from as i32,
                    from_table,
                    client_kind: p::ClientKind::Tui as i32,
                    destination: Some(p::DestinationRef {
                        id: p::DestinationId::Table as i32,
                        table: Some(text(VISIBLE)),
                    }),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        if from == p::PageKind::TableForm {
            assert!(route.reachable && route.steps.is_empty(), "already there");
            continue;
        }
        assert!(route.reachable, "{from:?}");
        assert_eq!(route.steps.len(), 2, "{from:?}");
        assert!(matches!(route.steps[0].kind, Some(p::step::Kind::Command(_))));
    }
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_accounting_state_needs_journal_read() {
    let fx = Fixture::new().await;
    let role = "ui_guide_no_journal";
    fx.role(role, None, &[(fx.table_object(VISIBLE), rbac::action::READ)])
        .await;
    let refused = fx
        .service
        .accounting_state(request(
            role,
            p::AccountingStateRequest {
                profile: fx.profile().to_string(),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_deny_beats_allow() {
    let fx = Fixture::new().await;
    let role = "ui_guide_denied";
    fx.role(
        role,
        None,
        &[
            (rbac::profile_object(fx.profile()), rbac::action::READ),
            (fx.table_object(HIDDEN), rbac::action::DENY_READ),
        ],
    )
    .await;

    let tables = fx.tables(role).await;
    assert!(tables.iter().any(|table| table == VISIBLE));
    assert!(!tables.iter().any(|table| table == HIDDEN));
    let transcript = fx.transcript(role, fx.profile()).await;
    assert_no_data(&transcript);
    assert!(!transcript.contains(HIDDEN), "denied table named");
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_admin_sees_structure_without_data() {
    let fx = Fixture::new().await;
    fx.reload().await;
    let admin = rbac::ADMIN;

    let schema = fx.schema(admin, VISIBLE).await;
    assert!(schema.columns.iter().any(|column| {
        column.name.as_ref().unwrap().untrusted_user_text == "note"
    }));
    assert_eq!(schema.links.len(), 1);
    assert_eq!(
        schema.links[0].target_table.as_ref().unwrap().untrusted_user_text,
        HIDDEN
    );
    assert_eq!(schema.script_target_columns.len(), 1);

    let validation = fx
        .service
        .inspect_validation(request(
            admin,
            p::InspectValidationRequest {
                profile: fx.profile().to_string(),
                table: Some(text(VISIBLE)),
                column: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(validation.rules.iter().any(|rule| rule.locked && rule.assigned));

    assert_no_data(&fx.transcript(admin, fx.profile()).await);
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_superadmin_transcript_has_no_data() {
    let fx = Fixture::new().await;
    fx.reload().await;
    assert_no_data(&fx.transcript(rbac::SUPERADMIN, fx.profile()).await);
}

/// A profile the caller cannot see and one that does not exist answer identically,
/// so no tool can be used to probe which profiles exist.
#[tokio::test]
#[serial(db)]
async fn ui_guide_hidden_profile_equals_missing_profile() {
    let fx = Fixture::new().await;
    let role = "ui_guide_stranger";
    fx.role(role, None, &[]).await;
    let hidden = fx.transcript(role, fx.profile()).await;
    let missing = fx.transcript(role, "ui_guide_no_such_profile").await;
    let global = fx.transcript(role, GLOBAL_SCHEMA_NAME).await;
    assert_eq!(hidden, missing);
    assert_eq!(hidden, global);
    assert_no_data(&hidden);
    assert!(!hidden.contains(VISIBLE));
    assert!(!hidden.contains(HIDDEN));
    assert!(fx.tables(role).await.is_empty());
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_explain_authority_needs_role_area_and_rank() {
    let fx = Fixture::new().await;
    let granted = "ui_guide_parent";
    let inherits = "ui_guide_child";
    fx.role(granted, None, &[(fx.table_object(VISIBLE), rbac::action::READ)])
        .await;
    fx.role(inherits, Some(granted), &[]).await;

    let direct = fx
        .authority(rbac::ADMIN, granted, p::ResourceKind::Table, Some(VISIBLE), p::PermissionAction::Read)
        .await;
    assert!(direct.allowed);
    assert_eq!(direct.origin, p::DecisionOrigin::Direct as i32);

    let inherited = fx
        .authority(rbac::ADMIN, inherits, p::ResourceKind::Table, Some(VISIBLE), p::PermissionAction::Read)
        .await;
    assert!(inherited.allowed);
    assert_eq!(inherited.origin, p::DecisionOrigin::Inherited as i32);

    let refused = fx
        .authority(rbac::ADMIN, granted, p::ResourceKind::Table, Some(HIDDEN), p::PermissionAction::Read)
        .await;
    assert!(!refused.allowed);

    // No role area: the same refusal whatever is asked.
    let outsider = fx
        .service
        .explain_authority(request(
            granted,
            p::ExplainAuthorityRequest {
                profile: fx.profile().to_string(),
                role: Some(text(inherits)),
                resource: Some(p::PermissionResource {
                    kind: p::ResourceKind::Table as i32,
                    table: Some(text(VISIBLE)),
                    area: None,
                }),
                action: p::PermissionAction::Read as i32,
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(outsider.code(), tonic::Code::PermissionDenied);

    // Rank: an admin may not ask about the superadmin.
    let above = fx
        .authority(rbac::ADMIN, rbac::SUPERADMIN, p::ResourceKind::Table, Some(VISIBLE), p::PermissionAction::Read)
        .await;
    assert!(!above.allowed);
    assert_eq!(above.origin, p::DecisionOrigin::None as i32);

    let unknown = fx
        .authority(rbac::ADMIN, "ui_guide_no_such_role", p::ResourceKind::Table, Some(VISIBLE), p::PermissionAction::Read)
        .await;
    assert_eq!(unknown.origin, p::DecisionOrigin::None as i32);
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_explain_error_echoes_nothing() {
    let fx = Fixture::new().await;
    fx.reload().await;
    let explained = fx
        .service
        .explain_error(request(
            rbac::GUEST,
            p::ExplainErrorRequest {
                profile: String::new(),
                key: format!("{SENTINEL}_KEY"),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!explained.known);
    assert!(explained.template.is_none());
}

/// The combined helper must decide exactly what the real guard decides.
#[tokio::test]
#[serial(db)]
async fn ui_guide_table_actions_match_the_guard() {
    let fx = Fixture::new().await;
    let limited = "ui_guide_limited";
    fx.role(
        limited,
        None,
        &[
            (fx.table_object(VISIBLE), rbac::action::READ),
            (fx.table_object(VISIBLE), rbac::action::UPDATE),
            (fx.table_object(HIDDEN), rbac::action::DENY_READ),
        ],
    )
    .await;
    // Superadmin's one write exception has to agree too.
    sqlx::query(
        "INSERT INTO table_storage_bindings (table_definition_id, owner_module, storage, defaults)
         SELECT id, 'accounting', '{\"relation\": \"rounding_rules\"}', '{}'
         FROM table_definitions WHERE table_name = $1 AND schema_id = $2",
    )
    .bind(VISIBLE)
    .bind(fx.helper.schema_id)
    .execute(&fx.helper.pool)
    .await
    .unwrap();
    let configuration = rbac::configuration_tables(&fx.helper.pool, fx.profile())
        .await
        .unwrap();
    assert_eq!(configuration.len(), 1);
    let actions: Vec<&str> = t::PermissionAction::ALL.iter().map(|a| a.as_str()).collect();
    for role in [rbac::SUPERADMIN, rbac::ADMIN, rbac::GUEST, limited] {
        for table in [VISIBLE, HIDDEN, "does_not_exist"] {
            let object = rbac::resolve_table_object(&fx.helper.pool, fx.profile(), table)
                .await
                .unwrap();
            let helper = match object {
                Some(object) => rbac::allowed_table_actions(
                    role,
                    &object,
                    configuration.contains(table),
                    &actions,
                )
                .unwrap(),
                None => Vec::new(),
            };
            for action in &actions {
                let guard = rbac::authorize_table_for_role(&fx.helper.pool, role, fx.profile(), table, action)
                    .await
                    .is_ok();
                assert_eq!(helper.contains(action), guard, "{role} {table} {action}");
            }
        }
    }
}

/// Broken module configuration is the answer here, not a failed call. Every other
/// tool still fails, since an empty module set would read as "that module is off".
#[tokio::test]
#[serial(db)]
async fn ui_guide_diagnostics_report_broken_modules() {
    let fx = Fixture::new().await;
    fx.reload().await;
    let summary = || {
        fx.service.diagnostic_summary(request(
            rbac::ADMIN,
            p::DiagnosticSummaryRequest {
                profile: fx.profile().to_string(),
                component: None,
            },
        ))
    };
    let healthy = summary().await.unwrap().into_inner();
    assert_eq!(healthy.components.len(), 1);
    assert!(healthy.components[0].healthy);

    sqlx::query("INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, 'no_such_module')")
        .bind(fx.profile())
        .execute(&fx.helper.pool)
        .await
        .unwrap();
    let broken = summary().await.unwrap().into_inner();
    assert_eq!(broken.components.len(), 1);
    assert!(!broken.components[0].healthy);

    let other = fx
        .service
        .list_tables(request(
            rbac::ADMIN,
            p::ListTablesRequest {
                profile: fx.profile().to_string(),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(other.code(), tonic::Code::Internal);
}

/// Indexes are stored by display name. A physical name in the list is not a match.
#[tokio::test]
#[serial(db)]
async fn ui_guide_schema_finds_indexes_by_display_name() {
    let fx = Fixture::new().await;
    fx.reload().await;
    sqlx::query(
        "UPDATE table_definitions SET indexes = $1 WHERE table_name = $2 AND schema_id = $3",
    )
    .bind(serde_json::json!(["note", "1"]))
    .bind(VISIBLE)
    .bind(fx.helper.schema_id)
    .execute(&fx.helper.pool)
    .await
    .unwrap();
    let schema = fx.schema(rbac::ADMIN, VISIBLE).await;
    let indexed: Vec<_> = schema
        .indexes
        .iter()
        .flat_map(|index| &index.columns)
        .map(|column| column.untrusted_user_text.as_str())
        .collect();
    assert_eq!(indexed, ["note"]);
}

/// Internal errors are readable by default and restricted by a deny, so the
/// explanation has to say what the real lookup would do.
#[tokio::test]
#[serial(db)]
async fn ui_guide_diagnostics_authority_matches_the_lookup() {
    let fx = Fixture::new().await;
    let plain = "ui_guide_plain";
    let restricted = "ui_guide_restricted";
    fx.role(plain, None, &[]).await;
    fx.role(
        restricted,
        None,
        &[(rbac::INTERNAL_ERROR_DETAILS.to_string(), rbac::action::DENY_READ)],
    )
    .await;
    let any_error = uuid::Uuid::new_v4();
    for (role, expected, origin) in [
        (plain, true, p::DecisionOrigin::None),
        (restricted, false, p::DecisionOrigin::Direct),
    ] {
        let authority = fx
            .authority(rbac::ADMIN, role, p::ResourceKind::Diagnostics, None, p::PermissionAction::Read)
            .await;
        assert_eq!(authority.allowed, expected, "{role}");
        assert_eq!(authority.origin, origin as i32, "{role}");
        assert_eq!(rbac::may_lookup_internal_error(role, any_error).unwrap(), expected, "{role}");
    }
}

#[tokio::test]
#[serial(db)]
async fn ui_guide_requires_a_session() {
    let fx = Fixture::new().await;
    fx.reload().await;
    let result = fx
        .service
        .list_tables(Request::new(p::ListTablesRequest {
            profile: fx.profile().to_string(),
        }))
        .await;
    assert_eq!(result.unwrap_err().code(), tonic::Code::Unauthenticated);
}
