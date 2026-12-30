use common::proto::kompress::table_definition::{
    CreateOwnedTableRequest, GetTableLifecyclePolicyRequest, PostTableDefinitionRequest, SetTableLifecyclePolicyRequest,
    TableLifecyclePolicy, TableProfileApprovalPolicy, table_definition_server::TableDefinition,
};
use common::proto::kompress::tables_data::{
    ListRowAuditEventsRequest, ListSchemaAuditEventsRequest, OwnerMove, PostTableDataRequest,
    RowAuditEventKind, RowFreezeState, RowLifecycleActionRequest, RowLifecycleActionResponse,
    tables_data_server::TablesData,
};
use server::auth::{jwt::Claims, rbac};
use server::table_definition::{grpc::TableDefinitionService, post_table_definition};
use server::tables_data::{grpc::TablesDataService, post_table_data};
use tonic::{Code, Request, Status};
use uuid::Uuid;

use super::lifecycle_policy_test::{Fixture, column, owned_by, projected, text};
use crate::common::{
    SingleColumnAliasChange, automatic_cell, create_test_profile, manual_cell, resolve_db_column_name, set_single_column_alias,
};

fn authenticated<T>(user: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: user,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

async fn actor(fixture: &Fixture, username: &str, role: &str) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ($1, $2, 'SK')
         RETURNING id",
    )
    .bind(username)
    .bind(role)
    .fetch_one(&fixture.pool)
    .await
    .unwrap()
}

async fn grant(fixture: &Fixture, role: &str, object: &str, action: &str) {
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, $3)")
        .bind(role)
        .bind(object)
        .bind(action)
        .execute(&fixture.pool)
        .await
        .unwrap();
}

async fn reload_permissions(fixture: &Fixture) {
    let _ = rbac::init_rbac(&fixture.pool).await;
    rbac::reload(&fixture.pool).await.unwrap();
}

impl Fixture {
    pub(super) async fn move_owned(&self, table: &str, id: i64, link: &str, parent: &str, destination: i64) {
        self.replace_link(table, id, link, destination, Some(parent)).await;
    }

    pub(super) async fn replace_link(&self, table: &str, id: i64, link: &str, destination: i64, owner: Option<&str>) {
        self.review_link(table, id, link, crate::common::link_cell(destination), owner).await;
    }

    pub(super) async fn refresh_link(&self, table: &str, id: i64, link: &str, destination: i64, version: i64) {
        use common::proto::kompress::common::{CellValue, LinkValue, cell_value::Kind};
        let selection = CellValue { kind: Some(Kind::Link(LinkValue { id: destination, version: Some(version) })) };
        self.review_link(table, id, link, selection, None).await;
    }

    async fn review_link(&self, table: &str, id: i64, link: &str, selection: common::proto::kompress::common::CellValue, owner: Option<&str>) {
        use common::proto::kompress::tables_data::{OwnerMoveReview, PutTableDataConfirmedRequest, PutTableDataRequest};

        let user = crate::common::data_writer(&self.pool, &self.profile).await;
        let service = TablesDataService { db_pool: self.pool.clone(), indexer_tx: self.indexer.clone() };
        let mut request = PutTableDataConfirmedRequest {
            update: Some(PutTableDataRequest {
                profile_name: self.profile.clone(), table_name: table.into(), id,
                data: common::cell_input::value_writes([(link.into(), selection)]),
                expected_revision: self.revision(table, id).await,
            }),
            owner_move: Some(OwnerMoveReview::default()),
            ..Default::default()
        };
        let preview = service.preview_owner_move(authenticated(user, request.clone())).await.unwrap().into_inner();
        assert_eq!(preview.owner.as_ref().map(|value| value.table_name.as_str()), owner);
        request.owner_move.as_mut().unwrap().preview_token = preview.preview_token;
        service.put_table_data_confirmed(authenticated(user, request)).await.unwrap();
    }
}

fn assert_code<T: std::fmt::Debug>(result: Result<T, Status>, code: Code) {
    let error = result.unwrap_err();
    assert_eq!(error.code(), code, "{error:?}");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn deletion_lists_descendants_first_without_touching_them_or_references() {
    use common::proto::kompress::tables_data::DeletionBlockersRequest;
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)")]).await;
    f.define("discounts", vec![column("line", "link(lines)")]).await;
    f.define("notes", vec![column("order", "link(orders)")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("discounts", owned_by("line")).await.unwrap();
    let id = f.post("orders", vec![("title", text("A"))]).await.unwrap();
    let line = f.post("lines", vec![("order", crate::common::link_cell(id))]).await.unwrap();
    f.post("notes", vec![("order", crate::common::link_cell(id))]).await.unwrap();
    let discount = f.post("discounts", vec![("line", crate::common::link_cell(line))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let request = DeletionBlockersRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id, ..Default::default()
    };
    let result = service.list_deletion_blockers(authenticated(writer, request)).await.unwrap().into_inner();
    assert_eq!(result.groups.len(), 2);
    assert_eq!(result.groups[0].table_name, "discounts");
    assert_eq!(result.groups[0].ids, [discount]);
    assert_eq!(result.groups[1].ids, [line]);
    assert!(f.delete("orders", id).await.is_err());
    assert_eq!(f.read("discounts", discount, "line").await, line.to_string());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn owned_table_creation_rolls_back_invalid_links_and_exposes_one_public_alias() {
    use common::proto::kompress::table_definition::GetProfileDetailsRequest;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    let admin = actor(&f, "owner_admin", rbac::ADMIN).await;
    reload_permissions(&f).await;
    let service = TableDefinitionService::new(f.pool.clone());
    let create = |alias: &str| authenticated(admin, CreateOwnedTableRequest {
        definition: Some(PostTableDefinitionRequest {
            profile_name: f.profile.clone(),
            table_name: "items".into(),
            columns: vec![column("col_4242", "link(orders)"), column("memo", "text")],
            ..Default::default()
        }),
        owner_link_column: alias.into(),
        nonnegative_ledger_columns: vec![],
    });
    assert_code(service.create_owned_table(create("memo")).await, Code::InvalidArgument);
    service.create_owned_table(create("COL_4242")).await.unwrap();
    let details = service.get_profile_details(authenticated(admin, GetProfileDetailsRequest {
        profile_name: f.profile.clone(),
    })).await.unwrap().into_inner();
    let items = details.tables.iter().find(|table| table.name == "items").unwrap();
    assert_eq!(items.owner_link_column.as_deref(), Some("col_4242"));
    assert_code(f.post("items", vec![("memo", text("unowned"))]).await, Code::FailedPrecondition);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn table_policy_round_trips_public_aliases_and_enforces_rbac() {
    let fixture = Fixture::new().await;
    fixture
        .define("orders", vec![column("title", "text")])
        .await;
    fixture
        .define(
            "order_lines",
            vec![
                column("Order link", "link(orders)"), column("memo", "text"),
                common::proto::kompress::table_definition::ColumnDefinition {
                    quantity_ledger: true, ..column("Paid", "int")
                },
            ],
        )
        .await;
    let admin = actor(&fixture, "policy_admin", rbac::ADMIN).await;
    let reader = actor(&fixture, "policy_reader", rbac::GUEST).await;
    grant(
        &fixture,
        rbac::GUEST,
        &rbac::table_object(&fixture.profile, "order_lines"),
        rbac::action::READ,
    )
    .await;
    reload_permissions(&fixture).await;

    let service = TableDefinitionService::new(fixture.pool.clone());
    let get = GetTableLifecyclePolicyRequest {
        profile_name: fixture.profile.clone(),
        table_name: "order_lines".into(),
    };
    let initial = service
        .get_table_lifecycle_policy(authenticated(admin, get.clone()))
        .await
        .unwrap()
        .into_inner();
    let default = initial.policy.unwrap();
    assert_eq!(default.on_profile_approval(), TableProfileApprovalPolicy::SealAllRows);
    assert!(default.owner_link_column.is_none());

    let policy = TableLifecyclePolicy {
        owner_link_column: Some("Order link".into()),
        on_profile_approval: TableProfileApprovalPolicy::KeepOpen.into(),
        nonnegative_ledger_columns: vec!["Paid".into()],
        closed_period_date_column: None,
    };
    let set = SetTableLifecyclePolicyRequest {
        profile_name: get.profile_name.clone(),
        table_name: get.table_name.clone(),
        policy: Some(TableLifecyclePolicy {
            owner_link_column: Some("ORDER LINK".into()),
            nonnegative_ledger_columns: vec!["PAID".into(), "paid".into()],
            ..policy.clone()
        }),
        expected_row_version: initial.table_revision,
    };
    assert_code(
        service
            .set_table_lifecycle_policy(authenticated(reader, set.clone()))
            .await,
        Code::PermissionDenied,
    );

    for invalid in [
        None,
        Some(TableLifecyclePolicy {
            on_profile_approval: 0,
            ..policy.clone()
        }),
        Some(TableLifecyclePolicy {
            on_profile_approval: i32::MAX,
            ..policy.clone()
        }),
        Some(TableLifecyclePolicy {
            owner_link_column: Some(" ".into()),
            ..policy.clone()
        }),
    ] {
        assert_code(
            service
                .set_table_lifecycle_policy(authenticated(
                    admin,
                    SetTableLifecyclePolicyRequest {
                        policy: invalid,
                        ..set.clone()
                    },
                ))
                .await,
            Code::InvalidArgument,
        );
    }

    let saved = service
        .set_table_lifecycle_policy(authenticated(admin, set.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.policy.as_ref(), Some(&policy));
    assert!(saved.table_revision > initial.table_revision);
    assert_code(
        service
            .set_table_lifecycle_policy(authenticated(admin, set.clone()))
            .await,
        Code::FailedPrecondition,
    );
    let got = service
        .get_table_lifecycle_policy(authenticated(reader, get.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.policy, saved.policy);
    assert_eq!(got.table_revision, saved.table_revision);
    assert_code(
        service
            .get_table_lifecycle_policy(authenticated(
                reader,
                GetTableLifecyclePolicyRequest {
                    table_name: "orders".into(),
                    ..get.clone()
                },
            ))
            .await,
        Code::PermissionDenied,
    );

    let physical_link =
        resolve_db_column_name(&fixture.pool, &fixture.profile, "order_lines", "Order link").await;
    assert_ne!(physical_link, "Order link");
    let rename = |alias: &str| SingleColumnAliasChange {
        profile_name: fixture.profile.clone(),
        table_name: "order_lines".into(),
        old_column_name: "Order link".into(),
        new_column_name: alias.into(),
    };
    assert_code(
        set_single_column_alias(&fixture.pool, rename("MEMO")).await,
        Code::AlreadyExists,
    );
    let display_alias = "col_4242";
    let renamed = set_single_column_alias(&fixture.pool, rename(display_alias))
        .await
        .unwrap();
    let got = service
        .get_table_lifecycle_policy(authenticated(reader, get))
        .await
        .unwrap()
        .into_inner();
    let renamed_policy = TableLifecyclePolicy {
        owner_link_column: Some(display_alias.into()),
        ..policy
    };
    assert_eq!(got.policy.as_ref(), Some(&renamed_policy));
    assert_eq!(got.table_revision, renamed.row_version);

    let set = SetTableLifecyclePolicyRequest {
        policy: Some(renamed_policy.clone()),
        expected_row_version: renamed.row_version,
        ..set
    };
    for invalid_alias in ["Order link", "unknown", &physical_link] {
        let invalid = TableLifecyclePolicy {
            owner_link_column: Some(invalid_alias.into()),
            ..renamed_policy.clone()
        };
        assert_code(
            service
                .set_table_lifecycle_policy(authenticated(
                    admin,
                    SetTableLifecyclePolicyRequest {
                        policy: Some(invalid),
                        ..set.clone()
                    },
                ))
                .await,
            Code::InvalidArgument,
        );
    }
    let saved_again = service
        .set_table_lifecycle_policy(authenticated(admin, set))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved_again.policy, got.policy);
    assert_eq!(saved_again.table_revision, got.table_revision);

    set_single_column_alias(&fixture.pool, SingleColumnAliasChange {
        profile_name: fixture.profile.clone(), table_name: "order_lines".into(),
        old_column_name: "Paid".into(), new_column_name: "col_4243".into(),
    }).await.unwrap();
    let got = service.get_table_lifecycle_policy(authenticated(reader, GetTableLifecyclePolicyRequest {
        profile_name: fixture.profile.clone(), table_name: "order_lines".into(),
    })).await.unwrap().into_inner();
    assert_eq!(got.policy.unwrap().nonnegative_ledger_columns, ["col_4243"]);
}

fn assert_transition(
    response: &RowLifecycleActionResponse,
    prev_revision: i64,
    state: RowFreezeState,
    retired: bool,
) {
    assert!(response.row_revision > prev_revision, "{response:?}");
    assert_eq!(response.freeze_state(), state);
    if retired {
        response
            .retired_at
            .as_deref()
            .expect("retirement timestamp")
            .parse::<jiff::Timestamp>()
            .expect("valid RFC 3339 timestamp");
    } else {
        assert!(response.retired_at.is_none());
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn retirement_can_be_browsed_and_owned_rows_explain_their_restriction() {
    use common::proto::kompress::tables_data::{GetTableDataRequest, RetiredRecordsRequest};
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let id = f.post("orders", vec![("title", text("A"))]).await.unwrap();
    let child = f.post("lines", vec![("order", crate::common::link_cell(id))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let get = GetTableDataRequest { profile_name: f.profile.clone(), table_name: "lines".into(), id: child };
    let retired = service.retire_row(authenticated(writer, RowLifecycleActionRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id,
        expected_revision: f.revision("orders", id).await, reason: String::new(),
        ..Default::default()
    })).await.unwrap().into_inner();
    let info = service.get_record_status(authenticated(writer, get)).await.unwrap().into_inner();
    assert!(info.inherited && info.owner_retired && !info.manually_locked);
    assert_eq!(info.owner_id, Some(id));
    assert_eq!(info.owner_link_column.as_deref(), Some("order"));
    let mut list = RetiredRecordsRequest { profile_name: f.profile.clone(), table_name: "orders".into(), after_id: 0 };
    let page = service.list_retired_records(authenticated(writer, list.clone())).await.unwrap().into_inner();
    assert_eq!(page.rows[0].row_revision, retired.row_revision);
    assert!(!page.rows[0].owner_retired);
    let lines = RetiredRecordsRequest { table_name: "lines".into(), ..list.clone() };
    let inherited = service.list_retired_records(authenticated(writer, lines)).await.unwrap().into_inner();
    assert_eq!(inherited.rows.len(), 1);
    assert_eq!(inherited.rows[0].id, child);
    assert!(inherited.rows[0].owner_retired);
    assert_eq!(inherited.rows[0].retired_at, page.rows[0].retired_at);
    list.after_id = id;
    assert!(service.list_retired_records(authenticated(writer, list)).await.unwrap().into_inner().rows.is_empty());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn row_transitions_and_audit_obey_roles_limits_and_tenant_scope() {
    let fixture = Fixture::new().await;
    let table = "lifecycle_records";
    fixture.define(table, vec![column("name", "text")]).await;
    let id = fixture
        .post(table, vec![("name", text("main"))])
        .await
        .unwrap();
    let other_profile = create_test_profile(&fixture.pool).await;
    post_table_definition(
        &fixture.pool,
        PostTableDefinitionRequest {
            profile_name: other_profile.clone(),
            table_name: table.into(),
            columns: vec![column("name", "text")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let other_row = post_table_data(
        &fixture.pool,
        PostTableDataRequest {
            profile_name: other_profile.clone(),
            table_name: table.into(),
            data: common::cell_input::value_writes([("name".into(), text("other"))]),
        },
        &fixture.indexer,
    )
    .await
    .unwrap();
    assert_eq!(id, other_row.inserted_id);

    let admin = actor(&fixture, "lifecycle_admin", rbac::ADMIN).await;
    let writer = actor(&fixture, "lifecycle_writer", "accountant").await;
    let reader = actor(&fixture, "lifecycle_reader", rbac::GUEST).await;
    let table_object = rbac::table_object(&fixture.profile, table);
    grant(&fixture, rbac::GUEST, &table_object, rbac::action::READ).await;
    grant(&fixture, "accountant", &table_object, rbac::action::UPDATE).await;
    grant(
        &fixture,
        "accountant",
        &rbac::profile_object(&fixture.profile),
        rbac::action::READ,
    )
    .await;
    grant(
        &fixture,
        "accountant",
        &rbac::table_object(&other_profile, table),
        rbac::action::UPDATE,
    )
    .await;
    reload_permissions(&fixture).await;

    let service = TablesDataService {
        db_pool: fixture.pool.clone(),
        indexer_tx: fixture.indexer.clone(),
    };
    let revision = fixture.revision(table, id).await;
    let action = |expected_revision, reason: &str| RowLifecycleActionRequest {
        profile_name: fixture.profile.clone(),
        table_name: table.into(),
        id,
        expected_revision,
        reason: reason.into(),
        ..Default::default()
    };
    assert_code(
        service
            .freeze_row(authenticated(
                writer,
                RowLifecycleActionRequest {
                    id: 0,
                    ..action(revision, "invalid")
                },
            ))
            .await,
        Code::InvalidArgument,
    );
    assert_code(
        service
            .freeze_row(authenticated(reader, action(revision, "freeze")))
            .await,
        Code::PermissionDenied,
    );
    assert_code(
        service
            .retire_row(authenticated(reader, action(revision, "retire")))
            .await,
        Code::PermissionDenied,
    );
    assert_code(
        service
            .freeze_row(authenticated(admin, action(revision, "freeze")))
            .await,
        Code::PermissionDenied,
    );

    let frozen = service
        .freeze_row(authenticated(writer, action(revision, "freeze")))
        .await
        .unwrap()
        .into_inner();
    assert_transition(&frozen, revision, RowFreezeState::Frozen, false);
    assert_code(
        service
            .unfreeze_row(authenticated(writer, action(revision, "stale revision")))
            .await,
        Code::FailedPrecondition,
    );
    let unfrozen = service
        .unfreeze_row(authenticated(
            writer,
            action(frozen.row_revision, "  amend  "),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_transition(&unfrozen, frozen.row_revision, RowFreezeState::Open, false);
    let retired = service
        .retire_row(authenticated(
            writer,
            action(unfrozen.row_revision, "retire"),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_transition(
        &retired,
        unfrozen.row_revision,
        RowFreezeState::Frozen,
        true,
    );
    let restored = service
        .unretire_row(authenticated(
            writer,
            action(retired.row_revision, "restore"),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_transition(&restored, retired.row_revision, RowFreezeState::Open, false);
    service
        .freeze_row(authenticated(
            writer,
            RowLifecycleActionRequest {
                profile_name: other_profile.clone(),
                ..action(other_row.row_revision, "other profile")
            },
        ))
        .await
        .unwrap();

    let row_query = ListRowAuditEventsRequest {
        profile_name: fixture.profile.clone(),
        table_name: table.into(),
        id,
        limit: 0,
    };
    assert_code(
        service
            .list_row_audit_events(authenticated(
                reader,
                ListRowAuditEventsRequest {
                    profile_name: other_profile.clone(),
                    ..row_query.clone()
                },
            ))
            .await,
        Code::PermissionDenied,
    );
    assert_code(
        service
            .list_row_audit_events(authenticated(
                reader,
                ListRowAuditEventsRequest {
                    id: -1,
                    ..row_query.clone()
                },
            ))
            .await,
        Code::InvalidArgument,
    );
    let all = service
        .list_row_audit_events(authenticated(reader, row_query.clone()))
        .await
        .unwrap()
        .into_inner()
        .events;
    let expected = [
        (RowAuditEventKind::RowUnretired, restored, "restore"),
        (RowAuditEventKind::RowRetired, retired, "retire"),
        (RowAuditEventKind::RowUnfrozen, unfrozen, "amend"),
        (RowAuditEventKind::RowFrozen, frozen, "freeze"),
    ];
    assert_eq!(all.len(), expected.len());
    let writer_id = writer.to_string();
    for (event, (kind, outcome, reason)) in all.iter().zip(expected) {
        assert_eq!(event.event_kind(), kind);
        assert_eq!(event.row_id, Some(id));
        assert!(event.table_definition_id.is_some());
        assert_eq!(event.actor_id.as_deref(), Some(writer_id.as_str()));
        assert_eq!(event.row_revision, Some(outcome.row_revision));
        assert_eq!(event.reason, reason);
        assert!(event.occurred_at.parse::<jiff::Timestamp>().is_ok());
        let details: serde_json::Value = serde_json::from_str(&event.details_json).unwrap();
        assert!(details["resulting_freeze_state"].is_string());
    }
    let latest = service
        .list_row_audit_events(authenticated(
            reader,
            ListRowAuditEventsRequest {
                limit: 2,
                ..row_query
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .events;
    assert_eq!(latest, all[..2]);

    let schema_query = ListSchemaAuditEventsRequest {
        profile_name: fixture.profile.clone(),
        event_kind: RowAuditEventKind::Unspecified.into(),
        limit: 2,
    };
    assert_code(
        service
            .list_schema_audit_events(authenticated(reader, schema_query.clone()))
            .await,
        Code::PermissionDenied,
    );
    assert_code(
        service
            .list_schema_audit_events(authenticated(
                writer,
                ListSchemaAuditEventsRequest {
                    profile_name: other_profile.clone(),
                    ..schema_query.clone()
                },
            ))
            .await,
        Code::PermissionDenied,
    );
    assert_code(
        service
            .list_schema_audit_events(authenticated(
                admin,
                ListSchemaAuditEventsRequest {
                    event_kind: i32::MAX,
                    ..schema_query.clone()
                },
            ))
            .await,
        Code::InvalidArgument,
    );
    for profile_name in ["public", "global", "missing_profile"] {
        let code = if profile_name == "missing_profile" {
            Code::NotFound
        } else {
            Code::InvalidArgument
        };
        assert_code(
            service
                .list_schema_audit_events(authenticated(
                    admin,
                    ListSchemaAuditEventsRequest {
                        profile_name: profile_name.into(),
                        ..schema_query.clone()
                    },
                ))
                .await,
            code,
        );
    }
    let schema_latest = service
        .list_schema_audit_events(authenticated(writer, schema_query.clone()))
        .await
        .unwrap()
        .into_inner()
        .events;
    assert_eq!(schema_latest, latest);
    let frozen_only = ListSchemaAuditEventsRequest {
        event_kind: RowAuditEventKind::RowFrozen.into(),
        ..schema_query
    };
    let filtered = service
        .list_schema_audit_events(authenticated(writer, frozen_only.clone()))
        .await
        .unwrap()
        .into_inner()
        .events;
    assert_eq!(filtered, all[3..]);

    // Accounting audit events require journal read (or profile admin) access:
    // a role with only profile table-read cannot see them or filter for them.
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(&fixture.profile)
        .fetch_one(&*fixture.pool)
        .await
        .unwrap();
    {
        let mut conn = fixture.pool.acquire().await.unwrap();
        server::tables_data::audit_events::record_row_audit_event(
            &mut conn,
            server::tables_data::audit_events::RowAuditEventSpec {
                schema_id,
                table_definition_id: None,
                row_id: None,
                event_kind: server::tables_data::audit_events::RowAuditEventKind::PeriodClosed,
                actor_id: Some(admin),
                row_revision: None,
                version_number: None,
                reason: String::new(),
                details: serde_json::json!({ "period_id": 1 }),
            },
        )
        .await
        .unwrap();
    }
    let writer_visible = service
        .list_schema_audit_events(authenticated(
            writer,
            ListSchemaAuditEventsRequest {
                profile_name: fixture.profile.clone(),
                event_kind: RowAuditEventKind::Unspecified.into(),
                limit: 50,
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .events;
    assert!(
        writer_visible
            .iter()
            .all(|event| event.event_kind() != RowAuditEventKind::PeriodClosed)
    );
    assert_code(
        service
            .list_schema_audit_events(authenticated(
                writer,
                ListSchemaAuditEventsRequest {
                    profile_name: fixture.profile.clone(),
                    event_kind: RowAuditEventKind::PeriodClosed.into(),
                    limit: 50,
                },
            ))
            .await,
        Code::PermissionDenied,
    );
    let admin_accounting = service
        .list_schema_audit_events(authenticated(
            admin,
            ListSchemaAuditEventsRequest {
                profile_name: fixture.profile.clone(),
                event_kind: RowAuditEventKind::PeriodClosed.into(),
                limit: 50,
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .events;
    assert_eq!(admin_accounting.len(), 1);
    assert_eq!(
        admin_accounting[0].event_kind(),
        RowAuditEventKind::PeriodClosed
    );

    let other = service
        .list_schema_audit_events(authenticated(
            admin,
            ListSchemaAuditEventsRequest {
                profile_name: other_profile,
                ..frozen_only
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .events;
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].event_kind(), RowAuditEventKind::RowFrozen);
    assert_eq!(other[0].row_id, Some(id));
    assert_ne!(other[0].table_definition_id, all[3].table_definition_id);
    assert_eq!(other[0].reason, "other profile");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn manual_unlock_refuses_outdated_reviews() {
    use common::proto::kompress::table_definition::LinkMode;
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("customers", vec![column("city", "text")]).await;
    f.define("orders", vec![
        column("customer", "link(customers)"),
        projected("Delivery city", "customer", "city", LinkMode::Lookup),
    ]).await;
    let customer = f.post("customers", vec![("city", text("Bratislava"))]).await.unwrap();
    let id = f.post("orders", vec![("customer", link_cell(customer))]).await.unwrap();
    f.freeze("orders", id).await.unwrap();
    f.put("customers", customer, vec![("city", text("Prague"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let reader = actor(&f, "lookup_reader", rbac::GUEST).await;
    grant(&f, rbac::GUEST, &rbac::table_object(&f.profile, "orders"), rbac::action::READ).await;
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let revision = f.revision("orders", id).await;
    let mut request = RowLifecycleActionRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id,
        expected_revision: revision, ..Default::default()
    };
    assert_code(service.preview_unfreeze_row(authenticated(reader, request.clone())).await, Code::PermissionDenied);
    let preview = service.preview_unfreeze_row(authenticated(writer, request.clone())).await.unwrap().into_inner();
    let change = preview.records[0].changes.iter().find(|field| field.column == "Delivery city").unwrap();
    assert_eq!(change.before, Some(text("Bratislava")));
    assert_eq!(change.after, Some(text("Prague")));
    request.preview_token = preview.preview_token;
    assert_code(service.unfreeze_row(authenticated(reader, request.clone())).await, Code::PermissionDenied);
    f.put("customers", customer, vec![("city", text("Vienna"))]).await.unwrap();
    assert_code(service.unfreeze_row(authenticated(writer, request.clone())).await, Code::Aborted);
    assert_eq!(f.revision("orders", id).await, revision);
    assert_eq!(f.read("orders", id, "Delivery city").await, "Bratislava");
    request.preview_token.clear();
    let preview = service.preview_unfreeze_row(authenticated(writer, request.clone())).await.unwrap().into_inner();
    request.preview_token = preview.preview_token;
    service.unfreeze_row(authenticated(writer, request)).await.unwrap();
    assert_eq!(f.read("orders", id, "Delivery city").await, "Vienna");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn unlocking_an_owner_requires_permission_on_each_changed_child() {
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("products", vec![column("name", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)"), column("product", "link(products)"),
        projected("name", "product", "name", common::proto::kompress::table_definition::LinkMode::Lookup),
    ]).await;
    let product = f.post("products", vec![("name", text("first"))]).await.unwrap();
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let id = f.post("orders", vec![("title", text("first"))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(id)), ("product", link_cell(product))]).await.unwrap();
    f.freeze("orders", id).await.unwrap();
    f.put("products", product, vec![("name", text("second"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let editor = actor(&f, "restore_editor", "accountant").await;
    for permission in [rbac::action::READ, rbac::action::UPDATE] {
        grant(&f, "accountant", &rbac::table_object(&f.profile, "orders"), permission).await;
    }
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let request = RowLifecycleActionRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id,
        expected_revision: f.revision("orders", id).await, ..Default::default()
    };
    assert_code(service.preview_unfreeze_row(authenticated(editor, request.clone())).await, Code::PermissionDenied);
    let review = service.preview_unfreeze_row(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert_eq!(review.records.len(), 1);
    assert_eq!(review.records[0].id, line);
    assert_eq!(review.records[0].table_name, "lines");
    let confirmed = RowLifecycleActionRequest { preview_token: review.preview_token, ..request };
    assert_code(service.unfreeze_row(authenticated(editor, confirmed.clone())).await, Code::PermissionDenied);
    service.unfreeze_row(authenticated(writer, confirmed)).await.unwrap();
}

fn duplicate_confirmation(
    user: Uuid,
    args: common::proto::kompress::tables_data::RecordDuplicateRequest,
    key: Uuid,
) -> Request<common::proto::kompress::tables_data::RecordDuplicateRequest> {
    let mut request = authenticated(user, args);
    request.metadata_mut().insert("idempotency-key", key.to_string().parse().unwrap());
    request.metadata_mut().insert("operation-created-at", jiff::Timestamp::now().to_string().parse().unwrap());
    request
}

async fn duplicate_ids(f: &Fixture, table: &str) -> Vec<i64> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE NOT deleted ORDER BY id", f.relation(table),
    ))).fetch_all(&*f.pool).await.unwrap()
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_distinguishes_manual_steel_values_from_calculations_and_checks_resets() {
    use common::blueprint::ScriptEnforcement;
    use common::proto::kompress::{table_script::PostTableScriptRequest, tables_data::RecordDuplicateRequest};
    use server::catalog::shared::table_resolution::resolve_visible_table;
    use super::lifecycle_policy_test::integer;
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("base", "int"), column("discount", "int"), column("total", "int")]).await;
    f.define("lines", vec![column("order", "link(orders)"), column("base", "int"), column("discount", "int")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    for (table, target, script, mode) in [
        ("orders", "discount", r#"(steel_get_column "base")"#, ScriptEnforcement::Overridable),
        ("lines", "discount", r#"(steel_get_column "base")"#, ScriptEnforcement::Overridable),
        ("orders", "total", r#"(decimal-mul (steel_get_column "discount") 2)"#, ScriptEnforcement::Strict),
    ] {
        let target_table = resolve_visible_table(&*f.pool, &f.profile, table).await.unwrap();
        server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
            table_definition_id: target_table.table_definition_id,
            target_column: target.into(), script: script.into(), enforcement: mode.to_proto(),
            ..Default::default()
        }).await.unwrap();
    }
    let order = f.post("orders", vec![
        ("base", integer(10).into()), ("discount", manual_cell(integer(15))), ("total", integer(30).into()),
    ]).await.unwrap();
    f.post("lines", vec![
        ("order", link_cell(order).into()), ("base", integer(12).into()), ("discount", manual_cell(integer(9))),
    ]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let request = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(),
        id: order, expected_revision: f.revision("orders", order).await,
        data: common::cell_input::value_writes([("base".into(), integer(20))]), ..Default::default()
    };
    use common::proto::kompress::tables_data::RecordValueMode;
    for (value, reset, expected) in [(None, false, 15), (Some(17), false, 17), (Some(20), false, 20), (None, true, 20), (None, true, 15)] {
        let mut args = request.clone();
        if let Some(value) = value {
            args.data.insert("discount".into(), manual_cell(integer(value)));
        }
        if reset {
            args.data.insert("base".into(), integer(expected).into());
            args.data.insert("DISCOUNT".into(), automatic_cell());
        }
        let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
        let discount = preview.rows[0].changes.iter().find(|change| change.column == "discount");
        assert_eq!(discount.is_some(), reset || expected != 15);
        if let Some(change) = discount {
            assert_eq!(change.before, Some(integer(15)));
            assert_eq!(change.after, Some(integer(expected)));
            assert_eq!(change.mode_before(), RecordValueMode::Manual);
            assert_eq!(change.mode_after(), if reset { RecordValueMode::Calculated } else { RecordValueMode::Manual });
        }
        let total = preview.rows[0].changes.iter().find(|change| change.column == "total");
        assert_eq!(total.and_then(|change| change.after.clone()), (expected != 15).then_some(integer(expected * 2)));
        args.preview_token = preview.preview_token;
        if reset {
            let mut changed = args.clone();
            changed.data.remove("DISCOUNT");
            assert_code(service.duplicate_record(duplicate_confirmation(writer, changed, Uuid::new_v4())).await,
                Code::FailedPrecondition);
        }
        let copied = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap().into_inner();
        assert_eq!(f.read("orders", copied.new_id, "discount").await, expected.to_string());
        assert_eq!(f.read("orders", copied.new_id, "total").await, (expected * 2).to_string());
        let row = server::tables_data::get_table_data(&f.pool, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: f.profile.clone(), table_name: "orders".into(), id: copied.new_id,
        }).await.unwrap();
        assert_eq!(row.value_overrides.iter().any(|entry| entry.column == "discount"), !reset);
        if reset && expected == 15 {
            let pin = RecordDuplicateRequest {
                id: copied.new_id, expected_revision: f.revision("orders", copied.new_id).await,
                data: [("discount".into(), manual_cell(integer(15)))].into(), ..request.clone()
            };
            let preview = service.preview_record_duplicate(authenticated(writer, pin)).await.unwrap().into_inner();
            let change = preview.rows[0].changes.iter().find(|change| change.column == "discount").unwrap();
            assert_eq!(change.before, change.after);
            assert_eq!(change.mode_before(), RecordValueMode::Calculated);
            assert_eq!(change.mode_after(), RecordValueMode::Manual);
        }
        let child = *duplicate_ids(&f, "lines").await.last().unwrap();
        assert_eq!(f.read("lines", child, "order").await, copied.new_id.to_string());
        assert_eq!(f.read("lines", child, "discount").await, "9");
    }
    for data in [
        vec![("total", integer(88).into())], vec![("discount", integer(15).into())],
        vec![("discount", Default::default())], vec![("base", automatic_cell())],
        vec![("discount", automatic_cell()), ("DISCOUNT", automatic_cell())],
        vec![("missing", automatic_cell())],
    ] {
        let mut invalid = request.clone();
        invalid.data.extend(data.into_iter().map(|(name, value)| (name.to_owned(), value)));
        assert_code(service.preview_record_duplicate(authenticated(writer, invalid)).await, Code::InvalidArgument);
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_and_restore_editable_phone_extensions_by_identity() {
    use common::proto::kompress::tables_data::{RecordDuplicateRequest, RowRestoreRequest};
    use crate::common::link_cell;
    let f = Fixture::new().await;
    f.define("offices", vec![column("main", "phone")]).await;
    f.define("staff", vec![column("office", "link(offices)"), column("work", "phone")]).await;
    f.set_policy("staff", owned_by("office")).await.unwrap();
    let office = f.post("offices", vec![
        ("main", text("+421905123456")), ("main_ext", text("201")),
    ]).await.unwrap();
    let person = f.post("staff", vec![
        ("office", link_cell(office)), ("work", text("+421905123457")), ("work_ext", text("104")),
    ]).await.unwrap();
    f.snapshot("staff", person).await.unwrap();
    set_single_column_alias(&f.pool, SingleColumnAliasChange {
        profile_name: f.profile.clone(), table_name: "staff".into(),
        old_column_name: "work_ext".into(), new_column_name: "klapka".into(),
    }).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "offices".into(),
        id: office, expected_revision: f.revision("offices", office).await,
        data: common::cell_input::value_writes([("main_ext".to_owned(), text("202"))]), ..Default::default()
    };
    args.preview_token = service.preview_record_duplicate(authenticated(writer, args.clone()))
        .await.unwrap().into_inner().preview_token;
    let copy = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4()))
        .await.unwrap().into_inner();
    assert_eq!(f.read("offices", copy.new_id, "main_ext").await, "202");
    let child = duplicate_ids(&f, "staff").await[1];
    assert_eq!(f.read("staff", child, "klapka").await, "104");

    f.put("staff", person, vec![("klapka", text("205"))]).await.unwrap();
    let mut restore = RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: "staff".into(),
        id: person, version: 1, ..Default::default()
    };
    let review = service.preview_row_restore(authenticated(writer, restore.clone()))
        .await.unwrap().into_inner();
    assert!(review.changes.iter().any(|change| change.column == "klapka"
        && change.before == Some(text("205")) && change.after == Some(text("104"))));
    restore.preview_token = review.preview_token;
    service.restore_row_version(authenticated(writer, restore)).await.unwrap();
    assert_eq!(f.read("staff", person, "klapka").await, "104");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_preserves_both_instants_in_a_repeated_bratislava_hour() {
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use crate::common::{link_cell, temporal_cell};
    let f = Fixture::new().await;
    f.define("orders", vec![column("arrival", "instant"), column("departure", "instant")]).await;
    f.define("items", vec![column("order", "link(orders)"), column("scanned", "instant")]).await;
    f.set_policy("items", owned_by("order")).await.unwrap();
    let order = f.post("orders", vec![("arrival", temporal_cell("2026-10-25T00:30:00"))]).await.unwrap();
    let item = f.post("items", vec![
        ("order", link_cell(order)), ("scanned", temporal_cell("2026-10-25T01:30:00")),
    ]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    sqlx::query("UPDATE users SET timezone = 'Europe/Bratislava' WHERE id = $1")
        .bind(writer).execute(&f.pool).await.unwrap();
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(),
        id: order, expected_revision: f.revision("orders", order).await,
        data: common::cell_input::value_writes([("departure".to_owned(), temporal_cell("2026-10-25T03:30:00"))]),
        ..Default::default()
    };
    args.preview_token = service.preview_record_duplicate(authenticated(writer, args.clone()))
        .await.unwrap().into_inner().preview_token;
    let copy = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap().into_inner();
    let child = duplicate_ids(&f, "items").await[1];
    assert_eq!(f.read("orders", copy.new_id, "arrival").await, f.read("orders", order, "arrival").await);
    assert_eq!(f.read("items", child, "scanned").await, f.read("items", item, "scanned").await);
    let departure = f.read("orders", copy.new_id, "departure").await;
    assert_eq!(departure.parse::<jiff::Timestamp>().unwrap(), "2026-10-25T02:30:00Z".parse::<jiff::Timestamp>().unwrap());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_reviews_copied_terms_remaps_descendants_and_rejects_stale_previews() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("products", vec![column("name", "text")]).await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![
        column("order", "link(orders)"),
        column("product", "link(products)"),
        projected("name at sale", "product", "name", LinkMode::Copied),
        projected("current name", "product", "name", LinkMode::Lookup),
    ]).await;
    f.define("discounts", vec![column("line", "link(lines)"), column("note", "text")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("discounts", owned_by("line")).await.unwrap();
    let product = f.post("products", vec![("name", text("Laptop"))]).await.unwrap();
    let order = f.post("orders", vec![("title", text("Original"))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(order)), ("product", link_cell(product))]).await.unwrap();
    let discount = f.post("discounts", vec![("line", link_cell(line)), ("note", text("First"))]).await.unwrap();
    f.put("products", product, vec![("name", text("Workstation"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let limited = actor(&f, "duplicate_limited", "accountant").await;
    for permission in [rbac::action::READ, rbac::action::INSERT] {
        grant(&f, "accountant", &rbac::table_object(&f.profile, "orders"), permission).await;
    }
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(),
        id: order, expected_revision: f.revision("orders", order).await,
        data: common::cell_input::value_writes([("title".to_owned(), text("Repeat"))]),
        ..Default::default()
    };
    assert_code(service.preview_record_duplicate(authenticated(limited, args.clone())).await, Code::PermissionDenied);
    let review = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert_eq!(review.rows.len(), 3);
    assert_eq!(review.new_id, 0);
    assert!(review.can_refresh_copied);
    assert!(review.rows[1].changes.is_empty());
    assert_eq!(duplicate_ids(&f, "orders").await, [order]);

    f.put("discounts", discount, vec![("note", text("Changed"))]).await.unwrap();
    args.preview_token = review.preview_token;
    assert_code(service.duplicate_record(duplicate_confirmation(writer, args.clone(), Uuid::new_v4())).await,
        Code::FailedPrecondition);
    assert_eq!(duplicate_ids(&f, "orders").await, [order]);

    f.freeze("orders", order).await.unwrap();
    args.expected_revision = f.revision("orders", order).await;
    args.preview_token.clear();
    let review = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    args.preview_token = review.preview_token;
    let key = Uuid::new_v4();
    let repeated = service.duplicate_record(duplicate_confirmation(writer, args.clone(), key)).await.unwrap().into_inner();
    let retry = service.duplicate_record(duplicate_confirmation(writer, args.clone(), key)).await.unwrap().into_inner();
    assert_eq!(repeated.new_id, retry.new_id);
    assert_eq!(duplicate_ids(&f, "orders").await, [order, repeated.new_id]);
    assert_eq!(duplicate_ids(&f, "products").await, [product]);
    let new_line = duplicate_ids(&f, "lines").await[1];
    let new_discount = duplicate_ids(&f, "discounts").await[1];
    assert_eq!(f.read("orders", repeated.new_id, "title").await, "Repeat");
    assert_eq!(f.read("lines", new_line, "order").await, repeated.new_id.to_string());
    assert_eq!(f.read("lines", new_line, "product").await, product.to_string());
    assert_eq!(f.read("lines", new_line, "name at sale").await, "Laptop");
    assert_eq!(f.read("lines", new_line, "current name").await, "Workstation");
    assert_eq!(f.read("discounts", new_discount, "line").await, new_line.to_string());
    f.put("discounts", new_discount, vec![("note", text("Independent"))]).await.unwrap();
    assert_eq!(f.read("discounts", discount, "note").await, "Changed");

    args.refresh_copied = true;
    args.preview_token.clear();
    let review = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert_eq!(review.rows[1].changes.len(), 1);
    let change = &review.rows[1].changes[0];
    assert_eq!(change.column, "name at sale");
    assert_eq!(change.before, Some(text("Laptop")));
    assert_eq!(change.after, Some(text("Workstation")));
    args.preview_token = review.preview_token;
    service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap();
    let refreshed = duplicate_ids(&f, "lines").await[2];
    assert_eq!(f.read("lines", refreshed, "name at sale").await, "Workstation");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_previews_explicit_batch_replacements_and_resets() {
    use common::proto::kompress::{table_definition::LinkMode, tables_data::RecordDuplicateRequest};
    use crate::common::link_cell;
    let f = Fixture::new().await;
    f.define("cards", vec![column("batch", "text")]).await;
    let mut batch = projected("Sarza", "Karta", "batch", LinkMode::Copied);
    batch.linked_value.as_mut().unwrap().overridable = true;
    f.define("receipts", vec![
        column("Karta", "link(cards)"), batch, projected("readonly", "Karta", "batch", LinkMode::Lookup),
    ]).await;
    f.set_policy("receipts", owned_by("Karta")).await.unwrap();
    let card = f.post("cards", vec![("batch", text("ABC123"))]).await.unwrap();
    let id = f.post("receipts", vec![("Karta", link_cell(card).into()), ("Sarza", manual_cell(text("manual")))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let request = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "receipts".into(),
        id, expected_revision: f.revision("receipts", id).await, ..Default::default()
    };
    for (input, expected, manual) in [
        (manual_cell(text("replacement")), "replacement", true),
        (manual_cell(text("ABC123")), "ABC123", true),
        (manual_cell(text("")), "", true),
        (automatic_cell(), "ABC123", false),
    ] {
        let mut args = request.clone();
        args.data.insert("Sarza".into(), input);
        let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
        // Empty text is a value in a text column.
        let after = text(expected);
        assert!(preview.rows[0].changes.iter().any(|change| change.column == "Sarza"
            && change.before == Some(text("manual")) && change.after.as_ref() == Some(&after)));
        args.preview_token = preview.preview_token;
        let copy = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4()))
            .await.unwrap().into_inner();
        assert_eq!(f.read("receipts", copy.new_id, "Sarza").await, expected);
        let row = server::tables_data::get_table_data(&f.pool, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: f.profile.clone(), table_name: "receipts".into(), id: copy.new_id,
        }).await.unwrap();
        assert_eq!(row.value_overrides.iter().any(|entry| entry.column == "Sarza"), manual);
        assert_eq!(f.read("receipts", id, "Sarza").await, "manual");
    }
    for (name, value) in [("readonly", text("invalid")), ("Sarza", text("ABC123"))] {
        let mut invalid = request.clone();
        invalid.data.insert(name.into(), value.into());
        assert_code(service.preview_record_duplicate(authenticated(writer, invalid)).await, Code::InvalidArgument);
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_keeps_negotiated_prices_when_remapping_owners_and_refreshing_products() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use crate::common::{link_cell, money_cell};
    let f = Fixture::new().await;
    let mut price = column("price", "money");
    price.currency = "EUR".into();
    f.define("orders", vec![price.clone()]).await;
    f.define("products", vec![price]).await;
    let terms = |name, link| {
        let mut field = projected(name, link, "price", LinkMode::Copied);
        field.linked_value.as_mut().unwrap().overridable = true;
        field
    };
    f.define("lines", vec![
        column("order", "link(orders)"), column("product", "link(products)"),
        terms("purchase", "order"), terms("sale", "product"),
    ]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let eur = |amount: &str| money_cell(amount, "EUR");
    let order = f.post("orders", vec![("price", eur("150"))]).await.unwrap();
    let product = f.post("products", vec![("price", eur("180"))]).await.unwrap();
    f.post("lines", vec![("order", link_cell(order).into()), ("product", link_cell(product).into()),
        ("purchase", manual_cell(eur("130"))), ("sale", manual_cell(eur("160")))]).await.unwrap();
    f.put("products", product, vec![("price", eur("220"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    for refresh_copied in [false, true] {
        let mut args = RecordDuplicateRequest {
            profile_name: f.profile.clone(), table_name: "orders".into(),
            id: order, expected_revision: f.revision("orders", order).await,
            data: common::cell_input::value_writes([("price".into(), eur("200"))]), refresh_copied, ..Default::default()
        };
        let review = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
        let line = &review.rows[1];
        assert!(line.changes.is_empty());
        assert_eq!(line.underlying_copies.len(), if refresh_copied { 2 } else { 1 });
        let purchase = line.underlying_copies.iter().find(|c| c.column == "purchase").unwrap();
        assert_eq!(purchase.before, Some(eur("150.00")));
        assert_eq!(purchase.after, Some(eur("200.00")));
        assert_eq!(purchase.retained_manual, Some(eur("130.00")));
        args.preview_token = review.preview_token;
        let copy = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap().into_inner();
        let id = *duplicate_ids(&f, "lines").await.last().unwrap();
        assert_eq!(f.read("lines", id, "order").await, copy.new_id.to_string());
        assert_eq!(f.read("lines", id, "purchase").await, "130.00");
        assert_eq!(f.read("lines", id, "sale").await, "160.00");
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_reviews_a_strict_money_total_on_the_owned_line() {
    use common::proto::kompress::{table_definition::LinkMode, table_script::PostTableScriptRequest, tables_data::RecordDuplicateRequest};
    use super::lifecycle_policy_test::integer;
    use crate::common::{link_cell, money_cell};
    let f = Fixture::new().await;
    let money = |name| common::proto::kompress::table_definition::ColumnDefinition {
        currency: "EUR".into(), ..column(name, "money")
    };
    f.define("orders", vec![column("title", "text")]).await;
    f.define("products", vec![money("price")]).await;
    f.define("lines", vec![
        column("order", "link(orders)"), column("product", "link(products)"),
        projected("JNC", "product", "price", LinkMode::Copied),
        column("PocetMJ", "int"), money("NC"),
    ]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let lines = server::catalog::shared::table_resolution::resolve_visible_table(&*f.pool, &f.profile, "lines").await.unwrap();
    server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id: lines.table_definition_id, target_column: "NC".into(),
        script: r#"(money-mul (steel_get_column "JNC") (steel_get_column "PocetMJ"))"#.into(),
        enforcement: common::blueprint::ScriptEnforcement::Strict.to_proto(),
        ..Default::default()
    }).await.unwrap();
    let order = f.post("orders", vec![("title", text("Original"))]).await.unwrap();
    let product = f.post("products", vec![("price", money_cell("100", "EUR"))]).await.unwrap();
    f.post("lines", vec![
        ("order", link_cell(order)), ("product", link_cell(product)),
        ("PocetMJ", integer(5)), ("NC", money_cell("500", "EUR")),
    ]).await.unwrap();
    f.put("products", product, vec![("price", money_cell("120", "EUR"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id: order,
        expected_revision: f.revision("orders", order).await, refresh_copied: true, ..Default::default()
    };
    let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    let total = preview.rows[1].changes.iter().find(|change| change.column == "NC").unwrap();
    assert_eq!(total.before, Some(money_cell("500.00", "EUR")));
    assert_eq!(total.after, Some(money_cell("600.00", "EUR")));
    args.preview_token = preview.preview_token;
    service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap();
    assert_eq!(f.read("lines", duplicate_ids(&f, "lines").await[1], "NC").await, "600.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_refresh_rechecks_the_movement_when_the_balance_returns_to_the_same_value() {
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use super::lifecycle_policy_test::{copied, integer, ledger_goods};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    let (goods, moves, card) = ledger_goods(&f).await;
    let movement = |qty| vec![("goods", link_cell(card)), ("count", integer(qty))];
    f.post(&moves, movement(10)).await.unwrap();
    f.define("receipts", vec![copied("product", &goods.table_name)]).await;
    let receipt = f.post("receipts", vec![("product", link_cell(card))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "receipts".into(), id: receipt,
        expected_revision: f.revision("receipts", receipt).await, refresh_copied: true, ..Default::default()
    };
    let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert!(preview.can_refresh_copied);
    args.preview_token = preview.preview_token;
    f.post(&moves, movement(5)).await.unwrap();
    f.post(&moves, movement(-5)).await.unwrap();
    assert_eq!(f.read(&goods.table_name, card, "stock").await, "10");
    assert_code(service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await,
        Code::FailedPrecondition);
    assert_eq!(duplicate_ids(&f, "receipts").await, [receipt]);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_excludes_posting_branches_until_their_signed_movements_are_reviewed() {
    use common::proto::kompress::common::cell_value::Kind;
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use super::lifecycle_policy_test::{integer, ledger_goods};
    use crate::common::{link_cell, money_cell};

    let f = Fixture::new().await;
    let (goods, moves, card) = ledger_goods(&f).await;
    f.set_policy(&moves, owned_by("goods")).await.unwrap();
    f.define("notes", vec![column("receipt", &format!("link({moves})")), column("note", "text")]).await;
    f.set_policy("notes", owned_by("receipt")).await.unwrap();
    let receipt = f.post(&moves, vec![
        ("goods", link_cell(card)), ("count", integer(100)), ("amount", money_cell("-12.50", "EUR")),
    ]).await.unwrap();
    let empty = f.post(&moves, vec![("goods", link_cell(card)), ("count", integer(0))]).await.unwrap();
    let note = f.post("notes", vec![("receipt", link_cell(receipt)), ("note", text("Owned"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: goods.table_name.clone(),
        id: card, expected_revision: f.revision(&goods.table_name, card).await,
        ..Default::default()
    };
    let plain = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert_eq!(plain.rows.len(), 2);
    assert_eq!(plain.rows[1].id, empty);
    assert!(plain.rows.iter().all(|row| row.movements.is_empty()));
    assert_eq!(plain.omitted.len(), 1);
    assert_eq!(plain.omitted[0].table_name, moves);
    assert_eq!(plain.omitted[0].count, 1);
    args.preview_token = plain.preview_token;
    let mut opted = args.clone();
    opted.include_posting_children = true;
    assert_code(service.duplicate_record(duplicate_confirmation(writer, opted.clone(), Uuid::new_v4())).await,
        Code::FailedPrecondition);
    assert_eq!(duplicate_ids(&f, &goods.table_name).await, [card]);
    let plain = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap().into_inner();
    assert_eq!(duplicate_ids(&f, "notes").await, [note]);
    assert_eq!(duplicate_ids(&f, &moves).await.len(), 3);
    assert!(matches!(f.read(&goods.table_name, plain.new_id, "stock").await.as_str(), "" | "0"));

    opted.preview_token.clear();
    let review = service.preview_record_duplicate(authenticated(writer, opted.clone())).await.unwrap().into_inner();
    assert!(review.omitted.is_empty());
    assert_eq!(review.rows.len(), 4);
    let postings = &review.rows.iter().find(|row| row.table_name == moves && row.id == receipt).unwrap().movements;
    assert_eq!(postings.len(), 2);
    assert!(postings.iter().all(|entry| entry.target_id.is_none() && entry.table_name == goods.table_name));
    assert_eq!(postings[0].column, "stock");
    assert_eq!(postings[0].value.as_ref().unwrap().kind, Some(Kind::Decimal("100".into())));
    assert_eq!(postings[1].value, Some(money_cell("-12.50", "EUR")));
    assert_eq!(duplicate_ids(&f, "notes").await, [note]);
    opted.preview_token = review.preview_token;
    let key = Uuid::new_v4();
    let copy = service.duplicate_record(duplicate_confirmation(writer, opted.clone(), key)).await.unwrap().into_inner();
    let retry = service.duplicate_record(duplicate_confirmation(writer, opted, key)).await.unwrap().into_inner();
    assert_eq!(copy.new_id, retry.new_id);
    assert_eq!(f.read(&goods.table_name, copy.new_id, "stock").await, "100");
    assert_eq!(f.read(&goods.table_name, card, "stock").await, "100");
    assert_eq!(duplicate_ids(&f, "notes").await.len(), 2);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_rolls_back_the_new_root_when_a_child_needs_a_unique_value() {
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    let mut code = column("code", "text");
    code.required = true;
    code.unique = true;
    f.define("items", vec![column("order", "link(orders)"), code]).await;
    f.set_policy("items", owned_by("order")).await.unwrap();
    let order = f.post("orders", vec![("title", text("Original"))]).await.unwrap();
    let item = f.post("items", vec![("order", link_cell(order)), ("code", text("X"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(),
        id: order, expected_revision: f.revision("orders", order).await,
        ..Default::default()
    };
    service.preview_record_duplicate(authenticated(writer, args)).await.unwrap_err();
    assert_eq!(duplicate_ids(&f, "orders").await, [order]);
    assert_eq!(duplicate_ids(&f, "items").await, [item]);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_preview_is_revision_bound_and_restoration_preserves_both_generations() {
    use common::proto::kompress::tables_data::{GetTableDataVersionRequest, RowRestoreRequest};

    let f = Fixture::new().await;
    let table = "restorable";
    f.define(table, vec![column("old_name", "text")]).await;
    let id = f.post(table, vec![("old_name", text("first"))]).await.unwrap();
    f.snapshot(table, id).await.unwrap();
    set_single_column_alias(&f.pool, SingleColumnAliasChange {
        profile_name: f.profile.clone(),
        table_name: table.into(),
        old_column_name: "old_name".into(),
        new_column_name: "name".into(),
    }).await.unwrap();
    f.put(table, id, vec![("name", text("second"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let reader = actor(&f, "restore_reader", rbac::GUEST).await;
    grant(&f, rbac::GUEST, &rbac::table_object(&f.profile, table), rbac::action::READ).await;
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let history = |version| authenticated(writer, GetTableDataVersionRequest {
        profile_name: f.profile.clone(), table_name: table.into(), id, version,
    });
    let old = service.get_row_history(history(1)).await.unwrap().into_inner();
    assert!(old.schema_captured);
    let name = old.fields.iter().find(|field| field.name == "old_name").unwrap();
    assert_eq!(name.current_name.as_deref(), Some("name"));
    let restore = |token| authenticated(writer, RowRestoreRequest {
        item_decisions: Vec::new(), keep_current: Vec::new(),
        profile_name: f.profile.clone(), table_name: table.into(), id, version: 1, preview_token: token, include_owned: false,
    });
    assert_code(service.preview_row_restore(authenticated(
        reader, restore(String::new()).into_inner(),
    )).await, Code::PermissionDenied);
    let review = service.preview_row_restore(restore(String::new())).await.unwrap().into_inner();
    assert_code(service.restore_row_version(authenticated(
        reader, restore(review.preview_token.clone()).into_inner(),
    )).await, Code::PermissionDenied);
    assert_eq!(review.changes.len(), 1);
    assert_eq!(review.changes[0].before, Some(text("second")));
    assert_eq!(review.changes[0].after, Some(text("first")));
    assert_eq!(f.read(table, id, "name").await, "second");

    f.put(table, id, vec![("name", text("intervening"))]).await.unwrap();
    assert_code(service.restore_row_version(restore(review.preview_token)).await, Code::FailedPrecondition);
    let fresh = service.preview_row_restore(restore(String::new())).await.unwrap().into_inner();
    let result = service.restore_row_version(restore(fresh.preview_token.clone())).await.unwrap().into_inner();
    assert_eq!(result.current_version, 3);
    assert_eq!(f.read(table, id, "name").await, "first");
    let previous = service.get_row_history(history(2)).await.unwrap().into_inner();
    assert_eq!(previous.versions.len(), 2);
    assert!(previous.fields.iter().any(|field| field.value == Some(text("intervening"))));
    assert_eq!(old.fields, service.get_row_history(history(1)).await.unwrap().into_inner().fields);
    assert_code(service.restore_row_version(restore(fresh.preview_token)).await, Code::FailedPrecondition);
    f.freeze(table, id).await.unwrap();
    assert_code(service.preview_row_restore(restore(String::new())).await, Code::FailedPrecondition);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restoring_a_parent_requires_explicit_review_of_a_removed_lookup() {
    use common::proto::kompress::table_definition::{
        GetProfileDetailsRequest, LinkMode, PutTableDefinitionRequest,
    };
    use common::proto::kompress::tables_data::{RowRestoreConflictKind, RowRestoreRequest};
    use server::table_definition::{get_profile_details, put_table_definition};
    use crate::common::{link_cell, superadmin_request};

    let f = Fixture::new().await;
    f.define("partners", vec![column("city", "text")]).await;
    f.define("orders", vec![
        column("title", "text"), column("partner", "link(partners)"),
        projected("address", "partner", "city", LinkMode::Lookup),
    ]).await;
    let partner = f.post("partners", vec![("city", text("Bratislava"))]).await.unwrap();
    let id = f.post("orders", vec![("partner", link_cell(partner)), ("title", text("June"))]).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.put("orders", id, vec![("title", text("July"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let details = get_profile_details(&f.pool, superadmin_request(GetProfileDetailsRequest {
        profile_name: f.profile.clone(),
    })).await.unwrap().into_inner();
    let table = details.tables.iter().find(|table| table.name == "orders").unwrap();
    let removed = table.column_behaviors["address"].column_id;
    put_table_definition(&f.pool, PutTableDefinitionRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), new_table_name: "orders".into(),
        expected_row_version: table.row_version, remove_column_ids: vec![removed], ..Default::default()
    }).await.unwrap();

    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let restore = |keep_current, preview_token| authenticated(writer, RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id,
        version: 1, include_owned: false, keep_current, preview_token, item_decisions: Vec::new(),
    });
    let blocked = service.preview_row_restore(restore(vec![], String::new())).await.unwrap().into_inner();
    assert!(blocked.preview_token.is_empty());
    assert_eq!(blocked.conflicts.len(), 1);
    let conflict = &blocked.conflicts[0];
    assert_eq!(conflict.kind(), RowRestoreConflictKind::Removed);
    assert_eq!(conflict.saved.as_ref().unwrap().value, Some(text("Bratislava")));
    assert!(!conflict.resolved);
    let keep = conflict.keep.unwrap();
    assert_eq!(keep.column_id, removed);
    assert_code(service.preview_row_restore(restore(vec![keep, keep], String::new())).await, Code::FailedPrecondition);
    let review = service.preview_row_restore(restore(vec![keep], String::new())).await.unwrap().into_inner();
    assert!(review.conflicts[0].resolved);
    assert_eq!(review.changes[0].column, "title");
    assert!(!review.preview_token.is_empty());
    assert_code(service.restore_row_version(restore(vec![], review.preview_token.clone())).await, Code::FailedPrecondition);
    assert_eq!(f.read("orders", id, "title").await, "July");
    service.restore_row_version(restore(vec![keep], review.preview_token)).await.unwrap();
    assert_eq!(f.read("orders", id, "title").await, "June");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn movement_navigation_is_bound_to_the_selected_receipt_and_saved_stream() {
    use common::proto::kompress::tables_data::{GetTableDataVersionRequest, LedgerPositionRequest};
    use super::lifecycle_policy_test::{copied, integer, ledger_goods};
    use crate::common::link_cell;
    let f = Fixture::new().await;
    let (goods, moves, id) = ledger_goods(&f).await;
    f.define("receipts", vec![copied("product", &goods.table_name)]).await;
    let post = |n| vec![
        ("goods", link_cell(id)), ("count", integer(n)),
        ("amount", crate::common::money_cell(&format!("{n}.25"), "EUR")),
    ];
    f.post(&moves, post(3)).await.unwrap();
    let first = f.post("receipts", vec![("product", link_cell(id))]).await.unwrap();
    f.post(&moves, post(5)).await.unwrap();
    let second = f.post("receipts", vec![("product", link_cell(id))]).await.unwrap();
    f.snapshot("receipts", first).await.unwrap();
    let admin = actor(&f, "ledger_history_admin", rbac::ADMIN).await;
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let history = service.get_row_history(authenticated(admin, GetTableDataVersionRequest {
        profile_name: f.profile.clone(), table_name: goods.table_name.clone(), id, version: 0,
    })).await.unwrap().into_inner();
    let stock_key = &history.fields.iter().find(|field| field.name == "stock").unwrap().key;
    let mut entries = Vec::new();
    let cost_key = &history.fields.iter().find(|field| field.name == "cost").unwrap().key;
    for (receipt, version, balance, amount) in [(first, 1, 3, "3.25"), (second, 0, 8, "8.50")] {
        let request = LedgerPositionRequest {
            origin: Some(GetTableDataVersionRequest {
                profile_name: f.profile.clone(), table_name: "receipts".into(), id: receipt, version,
            }),
            path: vec!["PRODUCT".into()], copied: None, source_path_ids: Vec::new(),
        };
        let position = service.get_ledger_position(authenticated(admin, request.clone())).await.unwrap().into_inner();
        if version > 0 {
            let source = service.get_row_history(authenticated(admin, request.origin.clone().unwrap()))
                .await.unwrap().into_inner();
            let column_id = source.fields.iter().find(|field| field.name == "product").unwrap().key;
            let mut document = request.clone();
            document.path.clear();
            document.source_path_ids = vec![column_id];
            assert_eq!(service.get_ledger_position(authenticated(admin, document.clone())).await.unwrap().into_inner(), position);
            document.source_path_ids = vec![i64::MAX];
            assert_eq!(service.get_ledger_position(authenticated(admin, document)).await.unwrap().into_inner().row_id, 0);
        }
        assert_eq!(position.row_id, id);
        let loaded = service.get_table_data(authenticated(admin, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: f.profile.clone(), table_name: "receipts".into(), id: receipt,
        })).await.unwrap().into_inner();
        let saved = loaded.resolved_links["product"].saved.as_ref().unwrap();
        assert_eq!(saved.data["stock"], balance.to_string());
        assert_eq!(saved.data["cost"], amount);
        assert_eq!(position.pinned_values[stock_key].value, Some(integer(balance)));
        assert_eq!(position.pinned_values[stock_key].field_type(),
            common::proto::kompress::tables_data::RecordFieldKind::Integer);
        let cost = position.movements.iter().find(|m| m.column == "cost").unwrap();
        assert_eq!(position.pinned_values[cost_key].value, Some(crate::common::money_cell(amount, "EUR")));
        assert_eq!(cost.balance, Some(crate::common::money_cell(amount, "EUR")));
        let stock = position.movements.iter().find(|m| m.column == "stock").unwrap();
        assert_eq!(stock.balance, Some(crate::common::decimal_cell(balance)));
        entries.push(stock.entry_id.unwrap());
        assert!(position.movements.iter().any(|m| m.column == "weight" && m.entry_id.is_none()));
    }
    assert_ne!(entries[0], entries[1]);
}

pub(super) async fn formula(f: &Fixture, table: &str, target: &str, script: &str) {
    let table = server::catalog::shared::table_resolution::resolve_visible_table(&*f.pool, &f.profile, table).await.unwrap();
    server::table_script::post_table_script(&f.pool, common::proto::kompress::table_script::PostTableScriptRequest {
        table_definition_id: table.table_definition_id, target_column: target.into(), script: script.into(),
        enforcement: common::blueprint::ScriptEnforcement::Strict.to_proto(),
        ..Default::default()
    }).await.unwrap();
}

#[tokio::test]
#[serial_test::serial(db)]
async fn price_review_binds_the_line_offer_and_followed_posting() {
    review_price_change(false).await;
}

#[tokio::test]
#[serial_test::serial(db)]
async fn price_review_counts_hidden_records_and_binds_their_revisions() {
    review_price_change(true).await;
}

async fn review_price_change(hidden: bool) {
    use common::proto::kompress::table_definition::{ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection};
    use common::proto::kompress::tables_data::{PutTableDataConfirmedRequest, PutTableDataRequest};
    use crate::common::{link_cell, money_cell};

    let f = Fixture::new().await;
    let money = |name| ColumnDefinition { currency: "EUR".into(), ..column(name, "money") };
    f.define("products", vec![money("price")]).await;
    f.define("offers", vec![column("title", "text"), money("total"),
        ColumnDefinition { quantity_ledger: true, ..money("posted") }]).await;
    // A posting cannot depend on a LOOKUP. The same edit reaches the line
    // through its live price and the posting through an independent sum.
    let mut contribution = money("contribution");
    contribution.ledger_postings.push(LedgerPostingDefinition {
        link_column: "offer".into(), target_column: "posted".into(),
        direction: LedgerPostingDirection::Add.into(), ..Default::default()
    });
    f.define("lines", vec![column("offer", "link(offers)"), column("product", "link(products)"),
        money("amount"), contribution]).await;
    f.set_policy("lines", owned_by("offer")).await.unwrap();
    formula(&f, "lines", "amount", r#"(money-mul (steel_get_column "product" "price") 2)"#).await;
    formula(&f, "lines", "contribution", r#"(money-mul (steel_related_aggregate "sum" "products" "price" "products") 2)"#).await;
    formula(&f, "offers", "total", r#"(steel_related_aggregate "sum" "lines" "amount" "lines")"#).await;
    let product = f.post("products", vec![("price", money_cell("5.00", "EUR"))]).await.unwrap();
    let offer = f.post("offers", vec![("title", text("Draft"))]).await.unwrap();
    let line = f.post("lines", vec![("offer", link_cell(offer)), ("product", link_cell(product))]).await.unwrap();
    let writer = if hidden {
        let user = actor(&f, "product_editor", "accountant").await;
        for permission in [rbac::action::READ, rbac::action::UPDATE] {
            grant(&f, "accountant", &rbac::table_object(&f.profile, "products"), permission).await;
        }
        reload_permissions(&f).await;
        user
    } else {
        crate::common::data_writer(&f.pool, &f.profile).await
    };
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let update = PutTableDataRequest {
        profile_name: f.profile.clone(), table_name: "products".into(), id: product,
        data: common::cell_input::value_writes([("price".into(), money_cell("7.00", "EUR"))]),
        expected_revision: f.revision("products", product).await,
    };
    let refused = service.put_table_data(authenticated(writer, update.clone())).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(), common::grpc_error::REVIEW_REQUIRED_REASON);
    assert_eq!(f.read("products", product, "price").await, "5.00");
    assert_eq!(f.read("lines", line, "amount").await, "10.00");
    assert_eq!(f.read("offers", offer, "total").await, "10.00");
    let mut request = PutTableDataConfirmedRequest {
        update: Some(update), owner_move: Some(Default::default()), ..Default::default()
    };
    let preview = service.preview_owner_move(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(preview.owner.is_none());
    if hidden {
        assert_eq!(preview.hidden_records, 2);
        assert!(preview.records.is_empty());
    } else {
        assert_eq!(preview.hidden_records, 0);
        assert_eq!(preview.records.len(), 2);
        for (table, id, column) in [
            ("lines", line, "amount"), ("lines", line, "contribution"),
            ("offers", offer, "total"), ("offers", offer, "posted"),
        ] {
            let row = preview.records.iter().find(|row| row.table_name == table && row.id == id).unwrap();
            assert!(row.changes.iter().any(|change| change.column == column
                && change.before == Some(money_cell("10.00", "EUR")) && change.after == Some(money_cell("14.00", "EUR"))));
        }
    }
    assert_eq!(f.read("offers", offer, "total").await, "10.00");
    request.owner_move.as_mut().unwrap().preview_token = preview.preview_token;
    f.put("offers", offer, vec![("title", text("Changed"))]).await.unwrap();
    let stale = service.put_table_data_confirmed(authenticated(writer, request.clone())).await.unwrap_err();
    assert_eq!(stale.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(), common::grpc_error::ROW_STALE_REASON);
    request.owner_move = Some(Default::default());
    let preview = service.preview_owner_move(authenticated(writer, request.clone())).await.unwrap().into_inner();
    request.owner_move.as_mut().unwrap().preview_token = preview.preview_token;
    service.put_table_data_confirmed(authenticated(writer, request)).await.unwrap();
    assert_eq!(f.read("products", product, "price").await, "7.00");
    assert_eq!(f.read("lines", line, "amount").await, "14.00");
    assert_eq!(f.read("offers", offer, "total").await, "14.00");
    assert_eq!(f.read("offers", offer, "posted").await, "14.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn payment_sums_and_lookups_inside_an_invoice_save_without_review() {
    use super::lifecycle_policy_test::integer;
    use crate::common::link_cell;
    let f = Fixture::new().await;
    f.define("invoices", vec![column("title", "text"), column("amount", "int"), column("paid", "int"), column("due", "int")]).await;
    f.define("payments", vec![column("invoice", "link(invoices)"), column("paid", "int")]).await;
    f.define("lines", vec![column("invoice", "link(invoices)"), column("quantity", "int")]).await;
    f.define("details", vec![column("line", "link(lines)"), column("quantity", "int")]).await;
    f.define("reminders", vec![column("invoice", "link(invoices)"), column("due", "int"), column("title", "text")]).await;
    f.set_policy("details", owned_by("line")).await.unwrap();
    f.set_policy("lines", owned_by("invoice")).await.unwrap();
    formula(&f, "invoices", "paid", r#"(steel_related_aggregate "sum" "payments" "paid" "payments")"#).await;
    formula(&f, "invoices", "due", r#"(decimal-sub (steel_get_column "amount") (steel_get_column "paid"))"#).await;
    formula(&f, "details", "quantity", r#"(steel_get_column "line" "quantity")"#).await;
    formula(&f, "reminders", "due", r#"(steel_get_column "invoice" "due")"#).await;
    formula(&f, "reminders", "title", r#"(steel_get_column "invoice" "title")"#).await;
    let invoice = f.post("invoices", vec![("amount", integer(100)), ("title", text("Draft"))]).await.unwrap();
    let payment = f.post("payments", vec![("invoice", link_cell(invoice)), ("paid", integer(40))]).await.unwrap();
    let reminder = f.post("reminders", vec![("invoice", link_cell(invoice))]).await.unwrap();
    let line = f.post("lines", vec![("invoice", link_cell(invoice)), ("quantity", integer(2))]).await.unwrap();
    let detail = f.post("details", vec![("line", link_cell(line))]).await.unwrap();
    f.put("payments", payment, vec![("paid", integer(55))]).await.unwrap();
    assert_eq!(f.read("invoices", invoice, "paid").await, "55");
    assert_eq!(f.read("invoices", invoice, "due").await, "45");
    assert_eq!(f.read("reminders", reminder, "due").await, "45");
    f.put("invoices", invoice, vec![("title", text("Sent"))]).await.unwrap();
    assert_eq!(f.read("reminders", reminder, "title").await, "Sent");
    f.put("lines", line, vec![("quantity", integer(3))]).await.unwrap();
    assert_eq!(f.read("details", detail, "quantity").await, "3");

    let other = f.post("invoices", vec![("amount", integer(50))]).await.unwrap();
    let refused = f.put("lines", line, vec![("invoice", link_cell(other))]).await.unwrap_err();
    assert_eq!(refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(), common::grpc_error::REVIEW_REQUIRED_REASON);
    f.move_owned("lines", line, "invoice", "invoices", other).await;
    assert_eq!(f.read("lines", line, "invoice").await, other.to_string());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn owner_move_rechecks_destination_revision_and_copied_values_under_lock() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::{
        OwnerMoveReview, PutTableDataConfirmedRequest, PutTableDataRequest,
    };
    use crate::common::link_cell;
    let f = Fixture::new().await;
    f.define("cards", vec![column("product", "text")]).await;
    f.define("receipts", vec![
        column("card", "link(cards)"), projected("item", "card", "product", LinkMode::Copied),
    ]).await;
    f.set_policy("receipts", owned_by("card")).await.unwrap();
    let first = f.post("cards", vec![("product", text("A"))]).await.unwrap();
    let next = f.post("cards", vec![("product", text("B"))]).await.unwrap();
    let id = f.post("receipts", vec![("card", link_cell(first))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let revision = f.revision("receipts", id).await;
    let request = |product: &str| authenticated(writer, PutTableDataConfirmedRequest {
        update: Some(PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: "receipts".into(), id,
            data: common::cell_input::value_writes([("card".into(), link_cell(next))]), expected_revision: revision,
        }),
        expected_affected_profiles: Vec::new(),
        owner_move: Some(OwnerMoveReview {
            preview_token: String::new(),
            expected_values: [("item".into(), text(product))].into(),
        }),
    });
    let mut unreviewed = request("B").into_inner();
    unreviewed.owner_move = None;
    let ordinary = unreviewed.update.clone().unwrap();
    let refused = service.put_table_data(authenticated(writer, ordinary)).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(), common::grpc_error::REVIEW_REQUIRED_REASON);
    assert_code(service.put_table_data_confirmed(authenticated(writer, unreviewed)).await, Code::FailedPrecondition);
    assert_eq!(f.revision("receipts", id).await, revision);
    assert_eq!(f.read("receipts", id, "card").await, first.to_string());
    let preview = service.preview_owner_move(request("B")).await.unwrap().into_inner();
    assert_eq!(preview.owner, Some(OwnerMove { table_name: "cards".into(), old_id: first, new_id: next }));
    let mut stale = request("B");
    stale.get_mut().owner_move.as_mut().unwrap().preview_token = preview.preview_token;
    f.put("cards", next, vec![("product", text("C"))]).await.unwrap();
    f.put("cards", next, vec![("product", text("B"))]).await.unwrap();
    assert_code(service.put_table_data_confirmed(stale).await, Code::Aborted);
    f.put("cards", next, vec![("product", text("C"))]).await.unwrap();
    assert_code(service.preview_owner_move(request("B")).await, Code::Aborted);
    assert_eq!(f.read("receipts", id, "item").await, "A");
    let preview = service.preview_owner_move(request("C")).await.unwrap().into_inner();
    assert!(preview.changes.iter().any(|change| change.column == "item"
        && change.before == Some(text("A")) && change.after == Some(text("C"))));
    assert_eq!(f.read("receipts", id, "item").await, "A");
    assert_code(service.put_table_data_confirmed(request("C")).await, Code::Aborted);
    let mut changed = request("C");
    let review = changed.get_mut().owner_move.as_mut().unwrap();
    review.preview_token = preview.preview_token.clone();
    review.expected_values.clear();
    assert_code(service.put_table_data_confirmed(changed).await, Code::Aborted);
    assert_eq!(f.read("receipts", id, "card").await, first.to_string());
    let mut apply = request("C");
    apply.get_mut().owner_move.as_mut().unwrap().preview_token = preview.preview_token;
    service.put_table_data_confirmed(apply).await.unwrap();
    assert_eq!(f.read("receipts", id, "item").await, "C");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn owner_and_reference_moves_review_both_stock_balances_and_bind_the_actual_edit() {
    review_stock_change(true).await;
    review_stock_change(false).await;
}

async fn review_stock_change(owned: bool) {
    use common::proto::kompress::tables_data::{
        OwnerMoveReview, PutTableDataConfirmedRequest, PutTableDataRequest,
    };
    use super::lifecycle_policy_test::{integer, ledger_goods};
    use crate::common::link_cell;
    let f = Fixture::new().await;
    let (goods, receipts, first) = ledger_goods(&f).await;
    let cards = &goods.table_name;
    let next = f.post(cards, vec![("name", text("Desk"))]).await.unwrap();
    if owned {
        f.set_policy(&receipts, owned_by("goods")).await.unwrap();
    }
    let id = f.post(&receipts, vec![("goods", link_cell(first)), ("count", integer(100))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let expected_revision = f.revision(&receipts, id).await;
    let request = |count, token: &str| authenticated(writer, PutTableDataConfirmedRequest {
        update: Some(PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: receipts.clone(), id, expected_revision,
            data: common::cell_input::value_writes([("goods".into(), link_cell(next)), ("count".into(), integer(count))]),
        }),
        owner_move: Some(OwnerMoveReview {
            preview_token: token.into(),
            ..Default::default()
        }),
        expected_affected_profiles: Vec::new(),
    });
    let mut unreviewed = request(80, "");
    unreviewed.get_mut().owner_move = None;
    assert_code(service.put_table_data_confirmed(unreviewed).await, Code::FailedPrecondition);
    let preview = service.preview_owner_move(request(80, "")).await.unwrap().into_inner();
    assert_eq!(preview.owner, owned.then(|| OwnerMove { table_name: cards.clone(), old_id: first, new_id: next }));
    assert_eq!(preview.records.len(), 2);
    for (card, balance) in [(first, 0), (next, 80)] {
        let target = preview.records.iter().find(|row| row.id == card).unwrap();
        assert!(target.changes.iter().any(|change| change.column == "stock"
            && change.after == Some(integer(balance))));
    }
    assert_code(service.put_table_data_confirmed(request(81, &preview.preview_token)).await, Code::Aborted);
    assert_eq!(f.read(cards, first, "stock").await, "100");
    service.put_table_data_confirmed(request(80, &preview.preview_token)).await.unwrap();
    assert_eq!(f.read(cards, first, "stock").await, "0");
    assert_eq!(f.read(cards, next, "stock").await, "80");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn correcting_a_receipt_and_selected_sales_checks_only_the_final_balances() {
    use common::proto::kompress::table_definition::{
        ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection, LinkMode,
    };
    use common::proto::kompress::tables_data::{LedgerCorrectionRequest, LedgerSourcesRequest};
    use super::lifecycle_policy_test::{copied, integer, ledger_goods};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    let (goods, receipts, first) = ledger_goods(&f).await;
    let cards = &goods.table_name;
    let second = f.post(cards, vec![("name", text("Desk"))]).await.unwrap();
    f.set_policy(cards, server::table_definition::lifecycle_policy::TableLifecyclePolicy {
        nonnegative_ledger_columns: ["stock".into()].into_iter().collect(),
        ..Default::default()
    }).await.unwrap();
    f.set_policy(&receipts, owned_by("goods")).await.unwrap();
    f.define("outgoing", vec![
        copied("goods", cards),
        projected("product", "goods", "name", LinkMode::Copied),
        ColumnDefinition {
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "goods".into(), target_column: "stock".into(),
                direction: LedgerPostingDirection::Subtract.into(), date_column: String::new(),
            }],
            ..column("quantity", "int")
        },
    ]).await;
    let receipt = f.post(&receipts, vec![("goods", link_cell(first)), ("count", integer(100))]).await.unwrap();
    let sale = f.post("outgoing", vec![("goods", link_cell(first)), ("quantity", integer(30))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let sources = service.list_ledger_sources(authenticated(writer, LedgerSourcesRequest {
        profile_name: f.profile.clone(), table_name: cards.clone(), id: first, offset: 0,
    })).await.unwrap().into_inner();
    assert_eq!(sources.rows.len(), 2);
    let select = |name: &str| sources.rows.iter().filter_map(|row| row.source.clone())
        .find(|row| row.table_name == name).unwrap();
    let mut args = LedgerCorrectionRequest {
        profile_name: f.profile.clone(), table_name: cards.clone(), id: first, destination_id: second,
        selections: vec![select(&receipts)], preview_token: String::new(),
    };
    let blocked = service.preview_ledger_correction(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert!(blocked.preview_token.is_empty());
    assert!(blocked.balances.iter().any(|b| b.id == first && b.column == "stock" && b.blocked));
    assert_eq!(f.read(cards, first, "stock").await, "70");
    assert_eq!(f.read(&receipts, receipt, "goods").await, first.to_string());
    args.selections.push(select("outgoing"));
    let preview = service.preview_ledger_correction(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert!(!preview.preview_token.is_empty());
    assert!(preview.rows.iter().any(|row| row.table_name == "outgoing" && row.changes.iter()
        .any(|c| c.column == "product" && c.before == Some(text("Chair")) && c.after == Some(text("Desk")))));
    args.preview_token = preview.preview_token;
    let mut tampered = args.clone();
    tampered.selections.pop();
    assert_code(service.apply_ledger_correction(authenticated(writer, tampered)).await, Code::FailedPrecondition);
    f.put(cards, second, vec![("name", text("Table"))]).await.unwrap();
    assert_code(service.apply_ledger_correction(authenticated(writer, args.clone())).await, Code::FailedPrecondition);
    assert_eq!(f.read(cards, first, "stock").await, "70");
    assert_eq!(f.read("outgoing", sale, "product").await, "Chair");
    args.preview_token.clear();
    let preview = service.preview_ledger_correction(authenticated(writer, args.clone())).await.unwrap().into_inner();
    args.preview_token = preview.preview_token;
    service.apply_ledger_correction(authenticated(writer, args.clone())).await.unwrap();
    assert_eq!(f.read(cards, first, "stock").await, "0");
    assert_eq!(f.read(cards, second, "stock").await, "70");
    assert_eq!(f.read("outgoing", sale, "product").await, "Table");
    assert_eq!(f.read(&receipts, receipt, "goods").await, second.to_string());
    assert_code(service.apply_ledger_correction(authenticated(writer, args)).await, Code::FailedPrecondition);
    assert_eq!(f.read(cards, second, "stock").await, "70");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_manual_script_inputs_and_return_to_the_formula_on_a_later_restore() {
    use common::blueprint::ScriptEnforcement;
    use common::proto::kompress::{table_script::PostTableScriptRequest, tables_data::RowRestoreRequest};
    use server::catalog::shared::table_resolution::resolve_visible_table;
    use super::lifecycle_policy_test::integer;

    let f = Fixture::new().await;
    f.define("orders", vec![column("base", "int"), column("discount", "int")]).await;
    let target = resolve_visible_table(&*f.pool, &f.profile, "orders").await.unwrap();
    server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id: target.table_definition_id, target_column: "discount".into(),
        script: r#"(steel_get_column "base")"#.into(), enforcement: ScriptEnforcement::Overridable.to_proto(),
        ..Default::default()
    }).await.unwrap();
    let id = f.post("orders", vec![("base", integer(10).into()), ("discount", manual_cell(integer(15)))]).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.put("orders", id, vec![("discount", automatic_cell())]).await.unwrap();

    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    for (version, manual, value) in [(1, true, 15), (2, false, 10)] {
        let request = |preview_token| authenticated(writer, RowRestoreRequest {
            profile_name: f.profile.clone(), table_name: "orders".into(), id, version, preview_token,
            ..Default::default()
        });
        let preview = service.preview_row_restore(request(String::new())).await.unwrap().into_inner();
        let change = preview.changes.iter().find(|field| field.column == "discount").unwrap();
        assert_eq!(change.manual_before, Some(!manual));
        assert_eq!(change.manual_after, Some(manual));
        assert_eq!(change.after, Some(integer(value)));
        service.restore_row_version(request(preview.preview_token)).await.unwrap();
        assert_eq!(f.read("orders", id, "discount").await, value.to_string());
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_owned_rows_binds_the_whole_tree_and_supports_an_items_only_change() {
    use common::proto::kompress::tables_data::RowRestoreRequest;
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)"), column("label", "text")]).await;
    f.define("discounts", vec![column("line", "link(lines)"), column("reason", "text")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("discounts", owned_by("line")).await.unwrap();
    let id = f.post("orders", vec![("title", text("June"))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(id)), ("label", text("Lamp"))]).await.unwrap();
    let discount = f.post("discounts", vec![("line", link_cell(line)), ("reason", text("Summer"))]).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.put("orders", id, vec![("title", text("July"))]).await.unwrap();
    f.put("lines", line, vec![("label", text("Table"))]).await.unwrap();
    f.put("discounts", discount, vec![("reason", text("Sale"))]).await.unwrap();

    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let restore = |include_owned, preview_token| authenticated(writer, RowRestoreRequest {
        item_decisions: Vec::new(), keep_current: Vec::new(),
        profile_name: f.profile.clone(), table_name: "orders".into(), id, version: 1, include_owned, preview_token,
    });
    let parent = service.preview_row_restore(restore(false, String::new())).await.unwrap().into_inner();
    assert!(parent.items.is_empty());
    assert_code(service.restore_row_version(restore(true, parent.preview_token.clone())).await, Code::FailedPrecondition);
    service.restore_row_version(restore(false, parent.preview_token)).await.unwrap();
    assert_eq!(f.read("orders", id, "title").await, "June");
    assert_eq!(f.read("lines", line, "label").await, "Table");

    let revision = f.revision("orders", id).await;
    let tree = service.preview_row_restore(restore(true, String::new())).await.unwrap().into_inner();
    assert!(tree.changes.is_empty());
    assert_eq!(tree.items.len(), 2);
    assert_eq!(tree.items[0].changes[0].after, Some(text("Lamp")));
    assert_eq!(tree.items[1].changes[0].after, Some(text("Summer")));
    assert!(!tree.preview_token.is_empty());
    assert_eq!(f.revision("orders", id).await, revision);
    assert_eq!(f.read("discounts", discount, "reason").await, "Sale");
    f.put("discounts", discount, vec![("reason", text("Revised"))]).await.unwrap();
    assert_code(service.restore_row_version(restore(true, tree.preview_token)).await, Code::FailedPrecondition);
    assert_eq!(f.read("lines", line, "label").await, "Table");
    assert_eq!(f.read("discounts", discount, "reason").await, "Revised");

    let tree = service.preview_row_restore(restore(true, String::new())).await.unwrap().into_inner();
    let restored = service.restore_row_version(restore(true, tree.preview_token)).await.unwrap().into_inner();
    assert!(restored.row_revision > revision);
    assert_eq!(f.read("lines", line, "label").await, "Lamp");
    assert_eq!(f.read("discounts", discount, "reason").await, "Summer");
    let done = service.preview_row_restore(restore(true, String::new())).await.unwrap().into_inner();
    assert!(done.preview_token.is_empty());
    assert!(done.items.iter().all(|item| item.changes.is_empty()));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_recreates_a_deleted_child_using_the_current_register_name() {
    use common::proto::kompress::tables_data::{RowRestoreAction, RowRestoreDecision, RowRestoreRequest};
    use crate::common::{enable_profile_modules, link_cell};

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    enable_profile_modules(&f.pool, &f.profile, &["company_directory", "companies_sk"]).await;
    f.define("lines", vec![column("order", "link(orders)"), column("Firma", "link(company_directory)")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let id = f.post("orders", vec![("title", text("Order"))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(id)), ("Firma source", text("Slovakia (RPO)"))]).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.delete("lines", line).await.unwrap();

    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id,
        version: 1, include_owned: true, ..Default::default()
    };
    let first = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    request.item_decisions.push(RowRestoreDecision {
        key: first.items[0].decision_key.clone(), action: RowRestoreAction::Recreate.into(),
    });
    let preview = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    let source = preview.items[0].changes.iter().find(|change| change.column == "Firma source").unwrap();
    assert_eq!(source.after, Some(text("Slovakia (RPO)")));
    request.preview_token = preview.preview_token;
    service.restore_row_version(authenticated(writer, request)).await.unwrap();
    let restored = duplicate_ids(&f, "lines").await;
    assert_eq!(restored.len(), 1);
    assert_ne!(restored[0], line);
    assert_eq!(f.read("lines", restored[0], "Firma source").await, "Slovakia (RPO)");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_requires_explicit_review_for_each_membership_difference() {
    use common::proto::kompress::tables_data::{RowRestoreIssue, RowRestoreRequest};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)"), column("label", "text")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let id = f.post("orders", vec![("title", text("Original"))]).await.unwrap();
    let other = f.post("orders", vec![("title", text("Other"))]).await.unwrap();
    let line = || vec![("order", link_cell(id)), ("label", text("Old"))];
    let removed = f.post("lines", line()).await.unwrap();
    let moved = f.post("lines", line()).await.unwrap();
    let locked = f.post("lines", line()).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.put("orders", id, vec![("title", text("Current"))]).await.unwrap();
    f.put("lines", locked, vec![("label", text("Locked"))]).await.unwrap();
    f.freeze("lines", locked).await.unwrap();
    f.move_owned("lines", moved, "order", "orders", other).await;
    f.delete("lines", removed).await.unwrap();
    let extra = f.post("lines", line()).await.unwrap();

    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let restore = |include_owned, preview_token| authenticated(writer, RowRestoreRequest {
        item_decisions: Vec::new(), keep_current: Vec::new(),
        profile_name: f.profile.clone(), table_name: "orders".into(), id, version: 1, include_owned, preview_token,
    });
    let tree = service.preview_row_restore(restore(true, String::new())).await.unwrap().into_inner();
    assert!(tree.preview_token.is_empty());
    assert_eq!(tree.items.len(), 4);
    for (row, issue) in [
        (removed, RowRestoreIssue::Missing), (moved, RowRestoreIssue::Moved),
        (locked, RowRestoreIssue::Restricted), (extra, RowRestoreIssue::Extra),
    ] {
        assert!(tree.items.iter().any(|item| item.id == row && item.issue == issue as i32));
    }
    assert_code(service.restore_row_version(restore(true, "forged".into())).await, Code::FailedPrecondition);
    assert_eq!(f.read("orders", id, "title").await, "Current");
    let parent = service.preview_row_restore(restore(false, String::new())).await.unwrap().into_inner();
    service.restore_row_version(restore(false, parent.preview_token)).await.unwrap();
    assert_eq!(f.read("orders", id, "title").await, "Original");
    assert_eq!(f.read("lines", moved, "order").await, other.to_string());
    assert_eq!(f.read("lines", extra, "order").await, id.to_string());
    assert_eq!(f.read("lines", locked, "label").await, "Locked");

    use common::proto::kompress::tables_data::{RowRestoreAction, RowRestoreDecision};
    let unresolved = service.preview_row_restore(restore(true, String::new())).await.unwrap().into_inner();
    let mut request = restore(true, String::new()).into_inner();
    for item in &unresolved.items {
        let action = match item.issue() {
            RowRestoreIssue::Missing => RowRestoreAction::Recreate,
            RowRestoreIssue::Moved => RowRestoreAction::MoveBack,
            RowRestoreIssue::Extra => RowRestoreAction::DeleteExtra,
            RowRestoreIssue::Restricted => RowRestoreAction::Keep,
            _ => panic!("unexpected item issue"),
        };
        assert!(item.choices.contains(&(action as i32)));
        request.item_decisions.push(RowRestoreDecision { key: item.decision_key.clone(), action: action.into() });
    }
    let mut invalid = request.clone();
    invalid.item_decisions.push(invalid.item_decisions[0].clone());
    assert_code(service.preview_row_restore(authenticated(writer, invalid)).await, Code::FailedPrecondition);
    let review = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(!review.preview_token.is_empty());
    assert_eq!(f.read("lines", moved, "order").await, other.to_string());
    assert_eq!(f.read("lines", extra, "order").await, id.to_string());
    request.preview_token = review.preview_token;
    let mut changed = request.clone();
    changed.item_decisions.iter_mut().find(|item| item.action() == RowRestoreAction::DeleteExtra)
        .unwrap().action = RowRestoreAction::Keep.into();
    assert_code(service.restore_row_version(authenticated(writer, changed)).await, Code::FailedPrecondition);
    assert_eq!(f.read("lines", moved, "order").await, other.to_string());

    service.restore_row_version(authenticated(writer, request)).await.unwrap();
    let ids = duplicate_ids(&f, "lines").await;
    assert_eq!(ids.len(), 3);
    assert!(!ids.contains(&extra) && !ids.contains(&removed));
    let created = ids.into_iter().find(|&row| row != locked && row != moved).unwrap();
    assert_eq!(f.read("lines", created, "order").await, id.to_string());
    assert_eq!(f.read("lines", created, "label").await, "Old");
    assert_eq!(f.read("lines", moved, "order").await, id.to_string());
    assert_eq!(f.read("lines", locked, "label").await, "Locked");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_missing_line_rebuilds_its_branch_with_fresh_owners_and_historical_terms() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::{RowRestoreAction, RowRestoreDecision, RowRestoreRequest};
    use super::lifecycle_policy_test::{copied, integer};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)"), column("label", "text")]).await;
    f.define("products", vec![column("price", "int")]).await;
    let mut price = projected("price", "product", "price", LinkMode::Copied);
    price.linked_value.as_mut().unwrap().overridable = true;
    let mut label = projected("label", "line", "label", LinkMode::Copied);
    label.linked_value.as_mut().unwrap().overridable = true;
    f.define("discounts", vec![
        column("line", "link(lines)"), copied("product", "products"), price, label,
    ]).await;
    f.define("notes", vec![column("discount", "link(discounts)"), column("reason", "text")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("discounts", owned_by("line")).await.unwrap();
    f.set_policy("notes", owned_by("discount")).await.unwrap();
    let id = f.post("orders", vec![("title", text("Order"))]).await.unwrap();
    let product = f.post("products", vec![("price", integer(150))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(id)), ("label", text("Lamp"))]).await.unwrap();
    let discount = f.post("discounts", vec![
        ("line", link_cell(line).into()), ("product", link_cell(product).into()), ("price", manual_cell(integer(130))),
        ("label", manual_cell(text("Desk lamp"))),
    ]).await.unwrap();
    let note = f.post("notes", vec![("discount", link_cell(discount)), ("reason", text("Summer"))]).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.delete("notes", note).await.unwrap();
    f.delete("discounts", discount).await.unwrap();
    f.delete("lines", line).await.unwrap();
    f.put("products", product, vec![("price", integer(250))]).await.unwrap();

    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id,
        version: 1, include_owned: true, ..Default::default()
    };
    let first = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(first.preview_token.is_empty());
    assert_eq!(first.items.len(), 3);
    assert_eq!(first.items[0].recreate_parent_index, None);
    assert_eq!(first.items[1].recreate_parent_index, Some(0));
    assert_eq!(first.items[2].recreate_parent_index, Some(1));
    assert!(first.items[1..].iter().all(|item| item.decision_key.is_empty() && item.choices.is_empty()));
    request.item_decisions.push(RowRestoreDecision {
        key: first.items[0].decision_key.clone(), action: RowRestoreAction::Keep.into(),
    });
    let keep = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(keep.items.iter().all(|item| item.changes.is_empty()));
    request.item_decisions[0].action = RowRestoreAction::Recreate.into();
    let preview = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(!preview.preview_token.is_empty());
    let price = preview.items[1].changes.iter().find(|change| change.column == "price").unwrap();
    assert_eq!(price.after, Some(integer(130)));
    assert_eq!(price.copy_after.as_ref().unwrap().underlying_value, Some(integer(150)));
    assert!(!price.copy_after.as_ref().unwrap().from_recreated_owner);
    let label = preview.items[1].changes.iter().find(|change| change.column == "label").unwrap();
    assert_eq!(label.after, Some(text("Desk lamp")));
    let copy = label.copy_after.as_ref().unwrap();
    assert!(copy.from_recreated_owner && copy.overridden);
    assert_eq!(copy.underlying_value, Some(text("Lamp")));
    assert!(preview.items[2].changes.iter().any(|change| change.after == Some(text("Summer"))));
    // Both the preview and a failed confirmation consume real sequences.
    // The next successful attempt must bind children to that attempt's IDs.
    request.preview_token = "invalid".into();
    assert_code(service.restore_row_version(authenticated(writer, request.clone())).await, Code::FailedPrecondition);
    for table in ["lines", "discounts", "notes"] {
        assert!(duplicate_ids(&f, table).await.is_empty());
    }
    request.preview_token = preview.preview_token;
    service.restore_row_version(authenticated(writer, request)).await.unwrap();
    let new_line = duplicate_ids(&f, "lines").await;
    let new_discount = duplicate_ids(&f, "discounts").await;
    let new_note = duplicate_ids(&f, "notes").await;
    assert_eq!((new_line.len(), new_discount.len(), new_note.len()), (1, 1, 1));
    assert_ne!(line, new_line[0]);
    assert_ne!(discount, new_discount[0]);
    assert_ne!(note, new_note[0]);
    assert_eq!(f.read("lines", new_line[0], "order").await, id.to_string());
    assert_eq!(f.read("discounts", new_discount[0], "line").await, new_line[0].to_string());
    assert_eq!(f.read("discounts", new_discount[0], "label").await, "Desk lamp");
    assert_eq!(f.read("discounts", new_discount[0], "product").await, product.to_string());
    assert_eq!(f.read("discounts", new_discount[0], "price").await, "130");
    assert_eq!(f.read("notes", new_note[0], "discount").await, new_discount[0].to_string());
    assert_eq!(f.read("notes", new_note[0], "reason").await, "Summer");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_missing_line_never_duplicates_a_discount_moved_elsewhere() {
    use common::proto::kompress::tables_data::{RowRestoreAction, RowRestoreIssue, RowRestoreRequest};
    use crate::common::link_cell;
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)")]).await;
    f.define("discounts", vec![column("line", "link(lines)")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("discounts", owned_by("line")).await.unwrap();
    let id = f.post("orders", vec![("title", text("Order"))]).await.unwrap();
    let other = f.post("orders", vec![("title", text("Another order"))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(id))]).await.unwrap();
    let destination = f.post("lines", vec![("order", link_cell(other))]).await.unwrap();
    let discount = f.post("discounts", vec![("line", link_cell(line))]).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.move_owned("discounts", discount, "line", "lines", destination).await;
    f.delete("lines", line).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let preview = service.preview_row_restore(authenticated(writer, RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id, version: 1,
        include_owned: true, ..Default::default()
    })).await.unwrap().into_inner();
    assert_eq!(preview.items.len(), 1);
    assert_eq!(preview.items[0].issue(), RowRestoreIssue::Unavailable);
    assert_eq!(preview.items[0].choices, vec![RowRestoreAction::Keep as i32]);
    assert!(preview.preview_token.is_empty());
    assert_eq!(duplicate_ids(&f, "discounts").await, [discount]);
    assert_eq!(f.read("discounts", discount, "line").await, destination.to_string());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restoring_a_stock_card_cannot_replay_its_owned_receipt() {
    use common::proto::kompress::tables_data::{RowRestoreIssue, RowRestoreRequest};
    use super::lifecycle_policy_test::{integer, ledger_goods};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    let (goods, receipts, id) = ledger_goods(&f).await;
    f.set_policy(&receipts, owned_by("goods")).await.unwrap();
    let receipt = f.post(&receipts, vec![("goods", link_cell(id)), ("count", integer(100))]).await.unwrap();
    f.snapshot(&goods.table_name, id).await.unwrap();
    f.put(&receipts, receipt, vec![("count", integer(90))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let request = RowRestoreRequest {
        item_decisions: Vec::new(), keep_current: Vec::new(),
        profile_name: f.profile.clone(), table_name: goods.table_name.clone(), id,
        version: 1, include_owned: true, preview_token: String::new(),
    };
    let tree = service.preview_row_restore(authenticated(writer, request)).await.unwrap().into_inner();
    assert!(tree.preview_token.is_empty());
    assert_eq!(tree.items.len(), 1);
    assert_eq!(tree.items[0].issue, RowRestoreIssue::Ledger as i32);
    let mut receipt_request = RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: receipts.clone(), id: receipt, version: 1,
        ..Default::default()
    };
    let only_receipt = service.preview_row_restore(authenticated(writer, receipt_request.clone()))
        .await.unwrap().into_inner();
    assert!(only_receipt.preview_token.is_empty());
    let difference = only_receipt.conflicts.iter().find(|field|
        field.saved.as_ref().is_some_and(|saved| saved.name == "count")
    ).unwrap();
    assert_eq!(difference.kind(), common::proto::kompress::tables_data::RowRestoreConflictKind::LedgerInput);
    assert_eq!(difference.saved.as_ref().unwrap().value, Some(integer(100)));
    assert_eq!(difference.current.as_ref().unwrap().value, Some(integer(90)));
    receipt_request.keep_current = only_receipt.conflicts.iter().map(|field| field.keep.unwrap()).collect();
    let review = service.preview_row_restore(authenticated(writer, receipt_request)).await.unwrap().into_inner();
    assert!(review.conflicts.iter().all(|field| field.resolved));
    assert!(review.preview_token.is_empty());
    assert_eq!(f.read(&goods.table_name, id, "stock").await, "90");
    assert_eq!(f.read(&receipts, receipt, "count").await, "90");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_keeps_the_original_copied_price_beneath_a_manual_override() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::RowRestoreRequest;
    use super::lifecycle_policy_test::{copied, integer};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("products", vec![column("price", "int")]).await;
    let mut price = projected("price", "product", "price", LinkMode::Copied);
    price.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![column("order", "link(orders)"), copied("product", "products"), price]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let id = f.post("orders", vec![("title", text("Order"))]).await.unwrap();
    let product = f.post("products", vec![("price", integer(150))]).await.unwrap();
    let line = f.post("lines", vec![
        ("order", link_cell(id).into()), ("product", link_cell(product).into()), ("price", manual_cell(integer(130))),
    ]).await.unwrap();
    f.snapshot("orders", id).await.unwrap();
    f.put("products", product, vec![("price", integer(200))]).await.unwrap();
    let accepted = f.revision("products", product).await;
    f.refresh_link("lines", line, "product", product, accepted).await;
    assert_eq!(f.read("lines", line, "price").await, "130");
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let restore = |preview_token| authenticated(writer, RowRestoreRequest {
        item_decisions: Vec::new(), keep_current: Vec::new(),
        profile_name: f.profile.clone(), table_name: "orders".into(), id,
        version: 1, include_owned: true, preview_token,
    });
    let pins = service.preview_row_restore(restore(String::new())).await.unwrap().into_inner();
    let change = pins.items[0].changes.iter().find(|field| field.column == "price").unwrap();
    assert!(change.source_changed);
    assert_eq!(change.before, change.after);
    assert_eq!(change.after, Some(crate::common::integer_cell(130)));
    let old = change.copy_before.as_ref().unwrap();
    let restored = change.copy_after.as_ref().unwrap();
    assert!(old.overridden && restored.overridden);
    assert_eq!(old.underlying_value, Some(crate::common::integer_cell(200)));
    assert_eq!(restored.underlying_value, Some(crate::common::integer_cell(150)));
    assert_eq!(restored.id, product);
    assert!(old.version > restored.version);
    f.put("lines", line, vec![("price", manual_cell(integer(140)))]).await.unwrap();
    assert_code(service.restore_row_version(restore(pins.preview_token)).await, Code::FailedPrecondition);
    let review = service.preview_row_restore(restore(String::new())).await.unwrap().into_inner();
    assert_eq!(f.read("lines", line, "price").await, "140");
    service.restore_row_version(restore(review.preview_token)).await.unwrap();
    assert_eq!(f.read("lines", line, "price").await, "130");
    assert_eq!(f.read("lines", line, "product").await, product.to_string());
    f.put("lines", line, vec![("price", automatic_cell())]).await.unwrap();
    assert_eq!(f.read("lines", line, "price").await, "150");
    assert_eq!(f.read("products", product, "price").await, "200");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn keeping_copied_money_keeps_its_position_while_a_sibling_returns_to_history() {
    use common::proto::kompress::common::CurrencyFill;
    use common::proto::kompress::table_definition::{LinkMode, RowCurrencyDefinition};
    use common::proto::kompress::tables_data::{CopiedFieldsRequest, RowRestoreConflictKind, RowRestoreRequest};
    use super::lifecycle_policy_test::copied;
    use crate::common::{link_cell, money_cell};

    let f = Fixture::new().await;
    let mut price = column("price", "money");
    price.row_currency = Some(RowCurrencyDefinition {
        column: "currency".into(), fill: CurrencyFill::Manual.into(), ..Default::default()
    });
    f.define("products", vec![price, column("name", "text")]).await;
    let mut label = projected("label", "product", "name", LinkMode::Copied);
    label.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![
        copied("product", "products"),
        projected("cost", "product", "price", LinkMode::Copied),
        label, column("note", "text"),
    ]).await;
    let product = f.post("products", vec![
        ("currency", text("EUR")), ("price", money_cell("150.00", "EUR")), ("name", text("Original")),
    ]).await.unwrap();
    let line = f.post("lines", vec![("product", link_cell(product)), ("note", text("Saved"))]).await.unwrap();
    f.snapshot("lines", line).await.unwrap();
    f.put("products", product, vec![
        ("currency", text("USD")), ("price", money_cell("200.00", "USD")), ("name", text("New")),
    ]).await.unwrap();
    let accepted = f.revision("products", product).await;
    f.refresh_link("lines", line, "product", product, accepted).await;

    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: line, version: 1, ..Default::default()
    };
    let blocked = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(blocked.preview_token.is_empty());
    assert!(blocked.conflicts.iter().any(|field| field.kind() == RowRestoreConflictKind::CurrencyChanged));
    request.keep_current = blocked.conflicts.iter().map(|field| field.keep.unwrap()).collect();
    let preview = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(!preview.preview_token.is_empty());
    assert!(preview.conflicts.iter().all(|field| field.resolved));
    assert!(preview.changes.iter().any(|field| field.column == "label" && field.source_changed));
    assert!(!preview.changes.iter().any(|field| field.column == "cost" || field.column == "cost_currency"));
    assert_eq!(f.read("lines", line, "label").await, "New");
    request.preview_token = preview.preview_token;
    service.restore_row_version(authenticated(writer, request)).await.unwrap();

    let result = service.preview_copied_fields(authenticated(writer, CopiedFieldsRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: line,
        expected_revision: f.revision("lines", line).await, ..Default::default()
    })).await.unwrap().into_inner();
    let cost = result.fields.iter().find(|field| field.column == "cost").unwrap();
    let label = result.fields.iter().find(|field| field.column == "label").unwrap();
    assert_eq!(cost.source_version, accepted);
    assert_eq!(cost.copied, Some(money_cell("200.00", "USD")));
    assert_eq!(label.source_version, 1);
    assert_eq!(label.copied, Some(text("Original")));

    // Keeping a price from a different product must keep that product
    // and its other terms together. Unrelated inputs still restore.
    let other = f.post("products", vec![
        ("currency", text("USD")), ("price", money_cell("250.00", "USD")), ("name", text("Other")),
    ]).await.unwrap();
    f.replace_link("lines", line, "product", other, None).await;
    f.put("lines", line, vec![("label", manual_cell(text("Negotiated"))), ("note", text("Later").into())]).await.unwrap();
    let mut request = RowRestoreRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: line, version: 1, ..Default::default()
    };
    let blocked = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(blocked.preview_token.is_empty());
    for column in ["product", "cost", "label"] {
        assert!(blocked.conflicts.iter().any(|field| field.saved.as_ref().unwrap().name == column));
    }
    request.keep_current = blocked.conflicts.iter().map(|field| field.keep.unwrap()).collect();
    let preview = service.preview_row_restore(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(!preview.preview_token.is_empty());
    assert_eq!(preview.changes.len(), 1);
    assert_eq!(preview.changes[0].column, "note");
    request.preview_token = preview.preview_token;
    service.restore_row_version(authenticated(writer, request)).await.unwrap();
    assert_eq!(f.read("lines", line, "note").await, "Saved");
    let result = service.preview_copied_fields(authenticated(writer, CopiedFieldsRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: line,
        expected_revision: f.revision("lines", line).await, ..Default::default()
    })).await.unwrap().into_inner();
    let label = result.fields.iter().find(|field| field.column == "label").unwrap();
    assert_eq!(label.source_id, other);
    assert_eq!(label.copied, Some(text("Other")));
    assert_eq!(label.manual, Some(text("Negotiated")));
}

#[path = "copied_fields_grpc.rs"]
mod copied_fields_grpc;

#[tokio::test]
#[serial_test::serial(db)]
async fn copy_relinks_rows_review_across_invoice_branches_and_recalculates_both_rates() {
    use common::proto::kompress::table_definition::{AddTableColumnsRequest, ColumnDefinition, LinkMode};
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use crate::common::{link_cell, money_cell};

    let f = Fixture::new().await;
    let money = |name| ColumnDefinition { currency: "EUR".into(), ..column(name, "money") };
    f.define("invoices", vec![column("title", "text")]).await;
    f.define("products", vec![column("name", "text")]).await;
    // Create lines first so the normal ownership traversal visits them before rates.
    f.define("lines", vec![column("invoice", "link(invoices)"), column("product", "link(products)"), money("amount")]).await;
    f.define("rates", vec![column("invoice", "link(invoices)"), column("rate", "text"), money("taxable")]).await;
    server::table_definition::add_table_columns(&f.pool, AddTableColumnsRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(),
        columns: vec![
            ColumnDefinition { required: true, ..column("VAT row", "link(rates)") },
            projected("saved rate", "VAT row", "rate", LinkMode::Copied),
        ],
        ..Default::default()
    }).await.unwrap();
    server::table_definition::add_table_columns(&f.pool, AddTableColumnsRequest {
        profile_name: f.profile.clone(), table_name: "invoices".into(),
        columns: vec![column("main line", "link(lines)")], ..Default::default()
    }).await.unwrap();
    f.define("discounts", vec![
        column("line", "link(lines)"), ColumnDefinition { unique: true, ..column("VAT row", "link(rates)") },
    ]).await;
    f.set_policy("lines", owned_by("invoice")).await.unwrap();
    f.set_policy("rates", owned_by("invoice")).await.unwrap();
    f.set_policy("discounts", owned_by("line")).await.unwrap();
    formula(&f, "rates", "taxable", r#"(steel_related_aggregate "sum" "lines" "amount" "lines")"#).await;
    let invoice = f.post("invoices", vec![("title", text("FA-10"))]).await.unwrap();
    let product = f.post("products", vec![("name", text("Chair"))]).await.unwrap();
    let high = f.post("rates", vec![("invoice", link_cell(invoice)), ("rate", text("old"))]).await.unwrap();
    let low = f.post("rates", vec![("invoice", link_cell(invoice)), ("rate", text("5"))]).await.unwrap();
    let mut lines = Vec::new();
    for (rate, amount) in [(high, "10.00"), (low, "7.00"), (high, "20.00")] {
        lines.push(f.post("lines", vec![
            ("invoice", link_cell(invoice)), ("product", link_cell(product)),
            ("VAT row", link_cell(rate)), ("amount", money_cell(amount, "EUR")),
        ]).await.unwrap());
    }
    f.post("discounts", vec![("line", link_cell(lines[0])), ("VAT row", link_cell(low))]).await.unwrap();
    f.put("rates", high, vec![("rate", text("23"))]).await.unwrap();
    f.put("invoices", invoice, vec![("main line", link_cell(lines[0]))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "invoices".into(),
        id: invoice, expected_revision: f.revision("invoices", invoice).await,
        data: common::cell_input::value_writes([("title".into(), text("DB-3"))]), ..Default::default()
    };
    let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert!(preview.rows[0].changes.iter().any(|change| change.column == "main line"));
    assert!(preview.rows.iter().filter(|row| row.table_name == "rates")
        .all(|row| row.changes.iter().all(|change| change.column != "taxable")));
    args.preview_token = preview.preview_token;
    let copy = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap().into_inner();
    assert_eq!(f.read("invoices", copy.new_id, "main line").await, "");
    assert_eq!(f.read("invoices", invoice, "main line").await, lines[0].to_string());
    let rates = duplicate_ids(&f, "rates").await;
    let all = duplicate_ids(&f, "lines").await;
    assert_eq!((rates.len(), all.len()), (4, 6));
    for (i, index) in [0, 1, 0].into_iter().enumerate() {
        assert_eq!(f.read("lines", lines[i], "VAT row").await, rates[index].to_string());
        assert_eq!(f.read("lines", all[i+3], "invoice").await, copy.new_id.to_string());
        assert_eq!(f.read("lines", all[i+3], "VAT row").await, rates[index+2].to_string());
        assert_eq!(f.read("lines", all[i+3], "product").await, product.to_string());
    }
    assert_eq!(f.read("lines", lines[0], "saved rate").await, "old");
    assert_eq!(f.read("lines", all[3], "saved rate").await, "23");
    let discount = duplicate_ids(&f, "discounts").await[1];
    assert_eq!(f.read("discounts", discount, "line").await, all[3].to_string());
    assert_eq!(f.read("discounts", discount, "VAT row").await, rates[3].to_string());
    for (id, total) in rates.into_iter().zip(["30.00", "7.00", "30.00", "7.00"]) {
        assert_eq!(f.read("rates", id, "taxable").await, total);
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn copy_relinks_rows_previews_a_cleared_cycle_and_respects_the_draft() {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    server::table_definition::add_table_columns(&f.pool, AddTableColumnsRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(),
        columns: vec![column("favorite", "link(lines)")], ..Default::default()
    }).await.unwrap();
    let order = f.post("orders", vec![("title", text("Draft"))]).await.unwrap();
    let first = f.post("lines", vec![("order", link_cell(order))]).await.unwrap();
    let second = f.post("lines", vec![("order", link_cell(order))]).await.unwrap();
    f.put("orders", order, vec![("favorite", link_cell(first))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    for changed in [false, true] {
        let mut args = RecordDuplicateRequest {
            profile_name: f.profile.clone(), table_name: "orders".into(),
            id: order, expected_revision: f.revision("orders", order).await, ..Default::default()
        };
        if changed {
            args.data = common::cell_input::value_writes([("favorite".into(), link_cell(second))]);
        }
        let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
        assert_eq!(preview.rows[0].changes.iter().any(|change| change.column == "favorite"), !changed);
        args.preview_token = preview.preview_token;
        let copy = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap().into_inner();
        assert_eq!(f.read("orders", copy.new_id, "favorite").await, if changed { second.to_string() } else { String::new() });
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn copy_relinks_rows_rejects_a_required_link_to_an_omitted_posting() {
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use super::lifecycle_policy_test::{integer, ledger_goods};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    let (goods, moves, card) = ledger_goods(&f).await;
    f.set_policy(&moves, owned_by("goods")).await.unwrap();
    let mut receipt = column("receipt", &format!("link({moves})"));
    receipt.required = true;
    f.define("notes", vec![column("card", &format!("link({})", goods.table_name)), receipt]).await;
    f.set_policy("notes", owned_by("card")).await.unwrap();
    let posting = f.post(&moves, vec![("goods", link_cell(card)), ("count", integer(10))]).await.unwrap();
    f.post("notes", vec![("card", link_cell(card)), ("receipt", link_cell(posting))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: goods.table_name.clone(),
        id: card, expected_revision: f.revision(&goods.table_name, card).await, ..Default::default()
    };
    let error = service.preview_record_duplicate(authenticated(writer, args)).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("notes") && error.message().contains("receipt"), "{error}");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn copy_relinks_rows_review_posts_through_a_copied_link_to_a_new_row() {
    use common::proto::kompress::table_definition::{ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection, LinkMode};
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use super::lifecycle_policy_test::{copied, integer};
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("goods", vec![
        column("name", "text"), ColumnDefinition { quantity_ledger: true, ..column("stock", "int") },
    ]).await;
    f.define("cards", vec![column("goods", "link(goods)")]).await;
    let mut quantity = column("quantity", "int");
    quantity.ledger_postings.push(LedgerPostingDefinition {
        link_column: "goods".into(), target_column: "stock".into(),
        direction: LedgerPostingDirection::Add.into(), ..Default::default()
    });
    f.define("receipts", vec![
        copied("card", "cards"), projected("goods", "card", "goods", LinkMode::Copied), quantity,
    ]).await;
    f.set_policy("cards", owned_by("goods")).await.unwrap();
    f.set_policy("receipts", owned_by("card")).await.unwrap();
    let goods = f.post("goods", vec![("name", text("Chair"))]).await.unwrap();
    let card = f.post("cards", vec![("goods", link_cell(goods))]).await.unwrap();
    f.post("receipts", vec![("card", link_cell(card)), ("quantity", integer(4))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "goods".into(), include_posting_children: true,
        id: goods, expected_revision: f.revision("goods", goods).await, ..Default::default()
    };
    let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    let receipt = preview.rows.iter().find(|row| row.table_name == "receipts").unwrap();
    assert_eq!(receipt.movements.len(), 1);
    assert_eq!(receipt.movements[0].target_id, None);
    assert!(receipt.changes.iter().all(|change| change.column != "goods"));
    args.preview_token = preview.preview_token;
    let copy = service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap().into_inner();
    let new_receipt = duplicate_ids(&f, "receipts").await[1];
    assert_eq!(f.read("receipts", new_receipt, "goods").await, copy.new_id.to_string());
    assert_eq!(f.read("goods", copy.new_id, "stock").await, "4");
    assert_eq!(f.read("goods", goods, "stock").await, "4");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn copy_relinks_rows_review_clears_a_copied_link_to_a_deleted_sibling() {
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    use super::lifecycle_policy_test::copied;
    use crate::common::link_cell;

    let f = Fixture::new().await;
    f.define("invoices", vec![column("title", "text")]).await;
    f.define("rates", vec![column("invoice", "link(invoices)"), column("rate", "text")]).await;
    f.define("lines", vec![column("invoice", "link(invoices)"), copied("VAT row", "rates")]).await;
    f.set_policy("rates", owned_by("invoice")).await.unwrap();
    f.set_policy("lines", owned_by("invoice")).await.unwrap();
    let invoice = f.post("invoices", vec![("title", text("FA-10"))]).await.unwrap();
    let rate = f.post("rates", vec![("invoice", link_cell(invoice)), ("rate", text("23"))]).await.unwrap();
    let line = f.post("lines", vec![("invoice", link_cell(invoice)), ("VAT row", link_cell(rate))]).await.unwrap();
    f.snapshot("rates", rate).await.unwrap();
    f.delete("rates", rate).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut args = RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "invoices".into(),
        id: invoice, expected_revision: f.revision("invoices", invoice).await, ..Default::default()
    };
    let preview = service.preview_record_duplicate(authenticated(writer, args.clone())).await.unwrap().into_inner();
    assert!(preview.omitted.is_empty());
    let reviewed = preview.rows.iter().find(|row| row.table_name == "lines").unwrap();
    assert!(reviewed.changes.iter().any(|change| change.column == "VAT row"));
    args.preview_token = preview.preview_token;
    service.duplicate_record(duplicate_confirmation(writer, args, Uuid::new_v4())).await.unwrap();
    let new_line = duplicate_ids(&f, "lines").await[1];
    assert_eq!(f.read("lines", new_line, "VAT row").await, "");
    assert_eq!(f.read("lines", line, "VAT row").await, rate.to_string());
}
