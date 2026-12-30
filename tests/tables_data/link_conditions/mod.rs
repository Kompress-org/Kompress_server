use super::lifecycle_policy_test::{Fixture, column, projected, text};
use crate::common::{
    SingleColumnAliasChange, link_cell, set_single_column_alias, superadmin_request,
    unique_profile_name,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, CopyProfileRequest, ExportProfileBlueprintRequest, GetProfileDetailsRequest,
    ImportProfileBlueprintRequest, LinkCondition, LinkMode, PlanProfileBlueprintImportRequest,
    PostTableDefinitionRequest, PutTableDefinitionRequest,
};
use server::table_definition::{
    copy_profile, export_profile_blueprint, get_profile_details, import_profile_blueprint,
    plan_profile_blueprint_import, post_table_definition, put_table_definition,
};
use tonic::Code;
use uuid::Uuid;

fn address() -> ColumnDefinition {
    ColumnDefinition {
        link_conditions: vec![LinkCondition {
            linked_column: "Owner".into(),
            own_column: "Buyer".into(),
        }],
        ..column("Address", "link(addresses)")
    }
}

async fn definitions() -> Fixture {
    let f = Fixture::new().await;
    f.define("firms", vec![column("Label", "text")]).await;
    f.define(
        "addresses",
        vec![column("Owner", "link(firms)"), column("Street", "text")],
    )
    .await;
    f.define(
        "orders",
        vec![
            address(),
            column("Buyer", "link(firms)"),
            column("Note", "text"),
        ],
    )
    .await;
    f
}

async fn firms(f: &Fixture) -> (i64, i64) {
    let first = f.post("firms", vec![("Label", text("A"))]).await.unwrap();
    let second = f.post("firms", vec![("Label", text("B"))]).await.unwrap();
    (first, second)
}

async fn rows(f: &Fixture) -> (i64, i64, i64) {
    let (first, second) = firms(f).await;
    let address = f
        .post("addresses", vec![("Owner", link_cell(first))])
        .await
        .unwrap();
    (first, second, address)
}

#[tokio::test]
#[serial(db)]
async fn matching_address_saves_wrong_customer_names_both_fields_and_unrelated_edits_still_save() {
    let f = definitions().await;
    let (a, b, id) = rows(&f).await;
    let order = |buyer| vec![("Address", link_cell(id)), ("Buyer", link_cell(buyer))];
    let row = f.post("orders", order(a)).await.unwrap();
    let error = f.post("orders", order(b)).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(
        error.message().contains("Address") && error.message().contains("Buyer"),
        "{error}"
    );
    assert_eq!(
        f.put("orders", row, vec![("Buyer", link_cell(b))])
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    f.put("addresses", id, vec![("Owner", link_cell(b))])
        .await
        .unwrap();
    f.put("orders", row, vec![("Note", text("still valid"))])
        .await
        .unwrap();
    f.put("orders", row, vec![("Buyer", link_cell(b))])
        .await
        .unwrap();
}

#[tokio::test]
#[serial(db)]
async fn empty_buyer_or_address_saves_but_missing_owner_does_not_match() {
    let f = definitions().await;
    let (buyer, _, id) = rows(&f).await;
    f.post("orders", vec![("Buyer", link_cell(buyer))])
        .await
        .unwrap();
    f.post("orders", vec![("Address", link_cell(id))])
        .await
        .unwrap();
    f.post("orders", vec![("Note", text("draft"))])
        .await
        .unwrap();
    let empty = f
        .post("addresses", vec![("Street", text("unknown"))])
        .await
        .unwrap();
    assert_eq!(
        f.post(
            "orders",
            vec![("Address", link_cell(empty)), ("Buyer", link_cell(buyer))]
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
}

async fn rename(f: &Fixture, table: &str, old: &str, new: &str) {
    set_single_column_alias(
        &f.pool,
        SingleColumnAliasChange {
            profile_name: f.profile.clone(),
            table_name: table.into(),
            old_column_name: old.into(),
            new_column_name: new.into(),
        },
    )
    .await
    .unwrap();
}

async fn export(f: &Fixture, profile: &str) -> String {
    let json = export_profile_blueprint(
        &f.pool,
        ExportProfileBlueprintRequest {
            profile_name: profile.into(),
            table_names: vec!["orders".into(), "addresses".into(), "firms".into()],
        },
    )
    .await
    .unwrap()
    .blueprint_json;
    let file: serde_json::Value = serde_json::from_str(&json).unwrap();
    let orders = file["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "orders")
        .unwrap();
    assert_eq!(orders["columns"][0]["where"]["Company"], "Customer");
    json
}

async fn actor(f: &Fixture) -> Uuid {
    let _ = server::auth::rbac::init_rbac(&f.pool).await;
    sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&f.pool)
        .await
        .unwrap()
}

#[tokio::test]
#[serial(db)]
async fn later_buyer_and_renamed_columns_survive_copy_and_blueprint_round_trip() {
    let f = definitions().await;
    let user = actor(&f).await;
    rename(&f, "orders", "Buyer", "Customer").await;
    rename(&f, "addresses", "Owner", "Company").await;
    let copied = unique_profile_name();
    copy_profile(
        &f.pool,
        CopyProfileRequest {
            source_profile_name: f.profile.clone(),
            target_profile_name: copied.clone(),
            table_names: vec!["orders".into(), "addresses".into(), "firms".into()],
        },
    )
    .await
    .unwrap();
    let blueprint_json = export(&f, &copied).await;
    let target = unique_profile_name();
    let plan = plan_profile_blueprint_import(
        &f.pool,
        PlanProfileBlueprintImportRequest {
            target_profile_name: target.clone(),
            blueprint_json: blueprint_json.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    import_profile_blueprint(
        &f.pool,
        ImportProfileBlueprintRequest {
            target_profile_name: target.clone(),
            blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
            ..Default::default()
        },
        user,
    )
    .await
    .unwrap();
    export(&f, &target).await;
    for profile in [&f.profile, &copied, &target] {
        let details = get_profile_details(
            &f.pool,
            superadmin_request(GetProfileDetailsRequest {
                profile_name: profile.clone(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        let orders = details.tables.iter().find(|t| t.name == "orders").unwrap();
        let link = orders.columns.iter().find(|c| c.name == "Address").unwrap();
        assert_eq!(
            link.link_conditions,
            [LinkCondition {
                linked_column: "Company".into(),
                own_column: "Customer".into()
            }]
        );
    }
    let (buyer, other) = firms(&f).await;
    let id = f
        .post("addresses", vec![("Company", link_cell(buyer))])
        .await
        .unwrap();
    let err = f
        .post(
            "orders",
            vec![("Customer", link_cell(other)), ("Address", link_cell(id))],
        )
        .await
        .unwrap_err();
    assert!(err.message().contains("Customer"), "{err}");
}

#[tokio::test]
#[serial(db)]
async fn rejects_non_links_different_targets_projections_missing_and_self_references() {
    let f = definitions().await;
    let buyer = || column("Buyer", "link(firms)");
    let mut plain = address();
    plain.field_type = "text".into();
    let mut missing_owner = address();
    missing_owner.link_conditions[0].linked_column = "Missing".into();
    let mut itself = address();
    itself.link_conditions[0].own_column = "Address".into();
    for (link, own) in [
        (plain, buyer()),
        (address(), column("Buyer", "link(addresses)")),
        (address(), projected("Buyer", "Address", "Owner", LinkMode::Lookup)),
        (address(), column("Other", "link(firms)")),
        (missing_owner, buyer()),
        (itself, buyer()),
    ] {
        let err = post_table_definition(
            &f.pool,
            PostTableDefinitionRequest {
                profile_name: f.profile.clone(),
                table_name: "invalid_orders".into(),
                columns: vec![link, own],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{err}");
        assert!(
            err.message().contains("invalid_orders") && err.message().contains("Address"),
            "{err}"
        );
    }
}

#[tokio::test]
#[serial(db)]
async fn cannot_remove_either_side_until_the_link_goes() {
    let f = definitions().await;
    for (table, name, allowed) in [
        ("orders", "Buyer", false),
        ("addresses", "Owner", false),
        ("orders", "Address", true),
        ("orders", "Buyer", true),
    ] {
        let (id, revision): (i64, i64) = sqlx::query_as(
            "SELECT c.id, t.row_revision FROM table_definition_columns c
             JOIN table_definitions t ON t.id = c.table_definition_id
             JOIN schemas s ON s.id = t.schema_id
             WHERE s.name = $1 AND t.table_name = $2 AND c.display_name = $3",
        )
        .bind(&f.profile)
        .bind(table)
        .bind(name)
        .fetch_one(&f.pool)
        .await
        .unwrap();
        let result = put_table_definition(
            &f.pool,
            PutTableDefinitionRequest {
                profile_name: f.profile.clone(),
                table_name: table.into(),
                new_table_name: table.into(),
                expected_row_version: revision,
                remove_column_ids: vec![id],
                ..Default::default()
            },
        )
        .await;
        if allowed {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            assert!(
                error.message().contains("Address") && error.message().contains(name),
                "{error}"
            );
        }
    }
}

#[tokio::test]
#[serial(db)]
async fn import_names_the_second_row_when_its_address_does_not_match() {
    use common::proto::kompress::tables_data::{
        BeginTableDataImportRequest, CommitTableDataImportRequest, StageTableDataImportRequest,
        TableDataImportRow, tables_data_server::TablesData,
    };
    use server::tables_data::grpc::TablesDataService;
    fn request<T>(user: Uuid, value: T) -> tonic::Request<T> {
        let mut req = superadmin_request(value);
        req.extensions_mut()
            .get_mut::<server::auth::jwt::Claims>()
            .unwrap()
            .sub = user;
        req.extensions_mut()
            .get_mut::<server::auth::middleware::AuthenticatedUser>()
            .unwrap()
            .id = user;
        req
    }
    let f = definitions().await;
    let user = actor(&f).await;
    let (a, b, id) = rows(&f).await;
    let service = TablesDataService {
        db_pool: f.pool.clone(),
        indexer_tx: f.indexer.clone(),
    };
    let import_id = service
        .begin_table_data_import(request(
            user,
            BeginTableDataImportRequest {
                profile_name: f.profile.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .import_id;
    let revision = sqlx::query_scalar(
        "SELECT t.import_revision FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'orders'",
    )
    .bind(&f.profile)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    let rows = [a, b]
        .into_iter()
        .map(|buyer| TableDataImportRow {
            data: std::collections::HashMap::from([
                ("Buyer".into(), link_cell(buyer).into()),
                ("Address".into(), link_cell(id).into()),
            ]),
            ..Default::default()
        })
        .collect();
    service
        .stage_table_data_import(request(
            user,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: "orders".into(),
                rows,
                expected_table_revision: revision,
            },
        ))
        .await
        .unwrap();
    let err = service
        .commit_table_data_import(request(user, CommitTableDataImportRequest { import_id }))
        .await
        .unwrap_err();
    assert_eq!(
        err.metadata()
            .get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY)
            .unwrap(),
        "1"
    );
    assert!(err.message().contains("Address"), "{err}");
}

#[tokio::test]
#[serial(db)]
async fn adding_a_link_and_its_two_later_columns_checks_both_conditions() {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    let f = Fixture::new().await;
    f.define("firms", vec![column("Label", "text")]).await;
    f.define(
        "addresses",
        vec![
            column("Owner", "link(firms)"),
            column("Agent", "link(firms)"),
        ],
    )
    .await;
    f.define("orders", vec![column("Note", "text")]).await;
    let mut link = address();
    link.link_conditions.push(LinkCondition {
        linked_column: "Agent".into(),
        own_column: "Seller".into(),
    });
    server::table_definition::add_table_columns(
        &f.pool,
        AddTableColumnsRequest {
            profile_name: f.profile.clone(),
            table_name: "orders".into(),
            columns: vec![
                link,
                column("Buyer", "link(firms)"),
                column("Seller", "link(firms)"),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (a, b) = firms(&f).await;
    let id = f
        .post(
            "addresses",
            vec![("Owner", link_cell(a)), ("Agent", link_cell(b))],
        )
        .await
        .unwrap();
    let order = |seller| {
        vec![
            ("Address", link_cell(id)),
            ("Buyer", link_cell(a)),
            ("Seller", link_cell(seller)),
        ]
    };
    f.post("orders", order(b)).await.unwrap();
    let err = f.post("orders", order(a)).await.unwrap_err();
    assert!(err.message().contains("Seller"), "{err}");
}

#[tokio::test]
#[serial(db)]
async fn a_table_with_the_buyer_before_the_address_and_its_profile_can_be_deleted() {
    use common::proto::kompress::table_definition::{
        DeleteProfileRequest, DeleteTableRequest, GetTableDeletionPlanRequest,
    };
    let f = definitions().await;
    for table in ["invoices", "offers"] {
        f.define(table, vec![column("Buyer", "link(firms)"), address()]).await;
    }
    let plan = server::table_definition::get_table_deletion_plan(
        &f.pool,
        GetTableDeletionPlanRequest {
            profile_name: f.profile.clone(),
            table_name: "invoices".into(),
        },
    )
    .await
    .unwrap();
    server::table_definition::delete_table(
        &f.pool,
        DeleteTableRequest {
            expected_removed_navigations: plan.removed_navigations.clone(),
            profile_name: f.profile.clone(),
            table_name: "invoices".into(),
            expected_table_revision: plan.table_revision,
        },
        false,
    )
    .await
    .unwrap();
    server::table_definition::delete_profile(
        &f.pool,
        DeleteProfileRequest { profile_name: f.profile.clone() },
    )
    .await
    .unwrap();
}
