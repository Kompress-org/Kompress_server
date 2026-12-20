use super::{SalesCapability, model, rules};
use crate::capabilities::contracts::Capability;
use common::field_type::{FieldType, SalesField};
use common::proto::kompress::sales::{DocumentKind as Kind, SaleState as State};
use crate::catalog::shared::cell::Cell;
use common::proto::kompress::common::{CellValue as Value, cell_value as value};

#[test]
fn agreement_states_are_terminal_and_workflows_do_not_mix() {
    assert!(model::transition(Kind::Quote, State::Draft, State::Sent).is_ok());
    assert!(model::transition(Kind::Quote, State::Sent, State::Draft).is_ok());
    assert!(model::transition(Kind::Quote, State::Sent, State::Accepted).is_ok());
    assert!(model::transition(Kind::Order, State::Draft, State::Confirmed).is_ok());
    assert!(model::transition(Kind::Order, State::Confirmed, State::Cancelled).is_ok());
    for to in [
        State::Draft,
        State::Sent,
        State::Confirmed,
        State::Cancelled,
    ] {
        assert!(model::transition(Kind::Quote, State::Accepted, to).is_err());
    }
    for kind in [Kind::Quote, Kind::Order] {
        assert!(model::transition(kind, State::Cancelled, State::Draft).is_err());
        assert!(model::transition(kind, State::Unspecified, State::Draft).is_err());
    }
    assert!(model::transition(Kind::Quote, State::Draft, State::Accepted).is_err());
    assert!(model::transition(Kind::Order, State::Draft, State::Sent).is_err());
}

#[test]
fn display_labels_and_invalid_numeric_values_are_not_domain_states() {
    for input in ["Sent", "Prijaté", "accepted ", "1", ""] {
        assert!(model::state(input).is_err());
    }
    assert_eq!(model::state("accepted").unwrap(), State::Accepted);
    for kind in ["Quote", "quotes", "1", ""] {
        assert!(model::kind(kind).is_err());
    }
    assert_eq!(model::kind("order").unwrap(), Kind::Order);
    assert_eq!(model::stored_kind(Kind::Quote).unwrap(), "quote");
    assert!(model::stored_kind(Kind::Unspecified).is_err());
    for id in ["0", "-1", "1.5", "hello", "9223372036854775808"] {
        assert!(model::id(id).is_err());
    }
}

#[test]
fn line_ids_preserve_integer_precision_and_reject_empty_links() {
    assert_eq!(
        rules::parent_id(&Cell::Link { id: 9_007_199_254_740_993, version: None }).unwrap(),
        9_007_199_254_740_993
    );
    for id in [0, -1] {
        assert!(rules::parent_id(&Cell::Link { id, version: None }).is_err());
    }
    assert!(rules::parent_id(&Cell::Text("1".into())).is_err());
    assert!(rules::parent_id(&Cell::Integer(1)).is_err());
    assert!(rules::parent_id(&Cell::Empty).is_err());
}

#[test]
fn sales_setup_is_exposed_as_catalog_tables_with_typed_fields() {
    let tables = SalesCapability.tables();
    let names: Vec<_> = tables.iter().map(|table| table.name()).collect();
    assert_eq!(names, ["sales_rules", "sales_line_rules"]);
    assert_eq!(SalesCapability.column_types().len(), 3);
    assert_eq!(
        SalesCapability
            .intrinsic_options(&FieldType::Sales(SalesField::DocumentKind))
            .unwrap()
            .values,
        model::KINDS
    );
    assert_eq!(
        SalesCapability.storage_type(&FieldType::Sales(SalesField::ColumnRef)),
        Some(crate::column_types::storage::Storage::BigInt)
    );
    assert!(SalesCapability.migrations().is_some());
    assert!(SalesCapability.profile_migrations().is_none());
    assert!(SalesCapability.profile_blueprint().is_some());
}

#[sqlx::test(migrations = false)]
async fn ordinary_record_writes_enforce_agreement_and_deleting_setup_releases_data(
    pool: sqlx::PgPool,
) {
    exercise_sales_customer_and_total(pool, true).await;
}

#[sqlx::test(migrations = false)]
async fn manual_money_totals_support_setup_workflow_copy_and_import(pool: sqlx::PgPool) {
    exercise_sales_customer_and_total(pool, false).await;
}

async fn exercise_sales_customer_and_total(pool: sqlx::PgPool, calculated: bool) {
    use super::storage;
    use common::proto::kompress::{
        table_definition::{
            ColumnDefinition, ModuleScope, PostTableDefinitionRequest,
            SetModuleConfigurationRequest, module_scope,
        },
        tables_data::{DeleteTableDataRequest, PostTableDataRequest, PutTableDataRequest},
    };
    use std::collections::HashMap;
    crate::db::migrate(&pool).await.unwrap();
    sqlx::query("INSERT INTO schemas (name) VALUES ('sales_rules')")
        .execute(&pool)
        .await
        .unwrap();
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    let selection = |enabled| SetModuleConfigurationRequest {
        scope: Some(ModuleScope {
            target: Some(module_scope::Target::ProfileName("sales_rules".into())),
        }),
        enabled_modules: if enabled {
            vec!["sales".into()]
        } else {
            vec![]
        },
        ..Default::default()
    };
    crate::capabilities::runtime::configuration::set_configuration(&db, selection(true))
        .await
        .unwrap();
    for (name, columns) in [
        ("customers", vec![("Name", "text")]),
        (
            "quotes",
            vec![
                ("Approval", "text"),
                ("Price agreed", "text"),
                ("Customer", "link(customers)"),
                ("Total", "money"),
            ],
        ),
        (
            "items",
            vec![("Document", "link(quotes)"), ("Description", "text")],
        ),
    ] {
        crate::table_definition::post_table_definition(
            &db,
            PostTableDefinitionRequest {
                profile_name: "sales_rules".into(),
                table_name: name.into(),
                columns: columns
                    .into_iter()
                    .map(|(name, field_type)| ColumnDefinition {
                        name: name.into(),
                        field_type: field_type.into(),
                        required: name == "Customer",
                        currency: if field_type == "money" {
                            "EUR".into()
                        } else {
                            String::new()
                        },
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    let columns: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT c.table_definition_id, c.id, c.display_name FROM table_definition_columns c JOIN active_table_definitions t ON t.id = c.table_definition_id JOIN schemas s ON s.id = t.schema_id WHERE s.name = 'sales_rules'")
        .fetch_all(&pool).await.unwrap();
    let (document, state, _) = columns
        .iter()
        .find(|(_, _, name)| name == "Approval")
        .unwrap();
    let (_, parent, _) = columns
        .iter()
        .find(|(_, _, name)| name == "Document")
        .unwrap();
    let (_, customer_column, _) = columns
        .iter()
        .find(|(_, _, name)| name == "Customer")
        .unwrap();
    let (_, total_column, _) = columns.iter().find(|(_, _, name)| name == "Total").unwrap();
    let (_, text_total, _) = columns
        .iter()
        .find(|(_, _, name)| name == "Price agreed")
        .unwrap();
    let schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'sales_rules'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let text = |value: &str| Value {
        kind: Some(value::Kind::Text(value.into())),
    };
    let integer = |value| Cell::Integer(value).to_proto();
    let link = |id| Cell::Link { id, version: None }.to_proto();
    let money = |value| Cell::parse(value, &FieldType::Money, Some("EUR"), "Amount").unwrap().to_proto();
    let (sender, _receiver) = tokio::sync::mpsc::channel(64);
    let post = |table: &str, data: HashMap<String, Value>| PostTableDataRequest {
        profile_name: "sales_rules".into(),
        table_name: table.into(),
        data: common::cell_input::value_writes(data),
    };
    // Setup rows use the ordinary catalog write path, exactly like forms.
    let binding_row = |total: i64| {
        HashMap::from([
            ("Name".to_string(), text("Offers")),
            ("Document table".into(), integer(*document)),
            ("Workflow".into(), text("quote")),
            ("State column".into(), integer(*state)),
            ("Customer column".into(), integer(*customer_column)),
            ("Total column".into(), integer(total)),
        ])
    };
    assert!(
        crate::tables_data::post_table_data(
            &pool,
            post("sales_rules", binding_row(*text_total)),
            &sender
        )
        .await
        .unwrap_err()
        .message()
        .contains("money total column")
    );
    let binding = crate::tables_data::post_table_data(
        &pool,
        post("sales_rules", binding_row(*total_column)),
        &sender,
    )
    .await
    .unwrap();
    assert_eq!(
        crate::tables_data::post_table_data(
            &pool,
            post("sales_rules", binding_row(*total_column)),
            &sender
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::AlreadyExists
    );
    let line_binding = crate::tables_data::post_table_data(
        &pool,
        post(
            "sales_line_rules",
            HashMap::from([
                (
                    "Sales workflow".to_string(),
                    link(binding.inserted_id),
                ),
                ("Document link".into(), integer(*parent)),
            ]),
        ),
        &sender,
    )
    .await
    .unwrap();
    if calculated {
        for amount in ["200", "100"] {
            crate::table_script::post_table_script(
                &pool,
                common::proto::kompress::table_script::PostTableScriptRequest {
                    table_definition_id: *document,
                    target_column: "Total".into(),
                    script: format!("(money-new \"EUR\" (decimal \"{amount}\"))"),
                    description: String::new(),
                    enforcement: Default::default(),
                    display_equation: String::new(),
                },
            )
            .await
            .unwrap();
        }
    }
    let mut tx = pool.begin().await.unwrap();
    let (_, customer_physical, _) = storage::column(&mut tx, *customer_column).await.unwrap();
    let mut optional = crate::table_validation::config::default_field_validation(
        customer_physical.clone(),
        &FieldType::Link("customers".into()),
        true,
    );
    optional.required = false;
    assert!(
        crate::table_validation::repo::store_field_validation(
            &mut tx,
            *document,
            &customer_physical,
            optional,
            crate::table_validation::repo::RequiredSettingSource::User,
            None
        )
        .await
        .is_err()
    );
    let restrictions = SalesCapability
        .column_restrictions(&mut tx, *document)
        .await
        .unwrap();
    for id in [customer_column, total_column] {
        assert!(
            restrictions
                .iter()
                .find(|(column, _)| column == id)
                .unwrap()
                .1
                .remove_error
                .is_some()
        );
    }
    tx.rollback().await.unwrap();
    let version = sqlx::query_scalar("SELECT row_revision FROM active_table_definitions WHERE id = $1")
        .bind(document)
        .fetch_one(&pool)
        .await
        .unwrap();
    crate::table_definition::set_column_presentation(
        &db,
        common::proto::kompress::table_definition::SetColumnPresentationRequest {
            profile_name: "sales_rules".into(),
            table_name: "quotes".into(),
            expected_row_version: version,
            columns: columns
                .iter()
                .filter(|(table, _, _)| table == document)
                .map(
                    |(_, id, name)| common::proto::kompress::table_definition::ColumnPresentation {
                        column_id: *id,
                        alias: if id == customer_column {
                            "Buyer".into()
                        } else if id == total_column {
                            "Amount".into()
                        } else {
                            name.clone()
                        },
                    },
                )
                .collect(),
        },
    )
    .await
    .unwrap();
    let customer = crate::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: "sales_rules".into(),
            table_name: "customers".into(),
            data: common::cell_input::value_writes([("Name".into(), text("Customer A"))]),
        },
        &sender,
    )
    .await
    .unwrap();
    let mut invalid_inserts = vec![HashMap::from([("Amount".into(), money("100"))])];
    if calculated {
        invalid_inserts.push(HashMap::from([
            ("Buyer".into(), link(customer.inserted_id)),
            ("Amount".into(), money("101")),
        ]));
    }
    for data in invalid_inserts {
        assert!(
            crate::tables_data::post_table_data(
                &pool,
                PostTableDataRequest {
                    profile_name: "sales_rules".into(),
                    table_name: "quotes".into(),
                    data: common::cell_input::value_writes(data),
                },
                &sender
            )
            .await
            .is_err()
        );
    }
    let inserted = crate::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: "sales_rules".into(),
            table_name: "quotes".into(),
            data: common::cell_input::value_writes([
                ("Price agreed".into(), text("100")),
                ("Buyer".into(), link(customer.inserted_id)),
                (
                    "Amount".into(),
                    money(if calculated { "100" } else { "101" }),
                ),
            ]),
        },
        &sender,
    )
    .await
    .unwrap();
    let mut invalid_updates = vec![HashMap::from([(
        "Buyer".into(),
        Value {
            kind: Some(value::Kind::Empty(common::proto::kompress::common::Empty {})),
        },
    )])];
    if calculated {
        invalid_updates.push(HashMap::from([("Amount".into(), money("101"))]));
    }
    for data in invalid_updates {
        assert!(
            crate::tables_data::put_table_data(
                &pool,
                PutTableDataRequest {
                    profile_name: "sales_rules".into(),
                    table_name: "quotes".into(),
                    id: inserted.inserted_id,
                    expected_revision: inserted.row_revision,
                    data: common::cell_input::value_writes(data),
                },
                &sender
            )
            .await
            .is_err()
        );
    }
    let line = crate::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: "sales_rules".into(),
            table_name: "items".into(),
            data: common::cell_input::value_writes([
                ("Document".into(), link(inserted.inserted_id)),
                ("Description".into(), text("Agreed item")),
            ]),
        },
        &sender,
    )
    .await
    .unwrap();
    let change = |state: &str, revision| PutTableDataRequest {
        profile_name: "sales_rules".into(),
        table_name: "quotes".into(),
        id: inserted.inserted_id,
        expected_revision: revision,
        data: common::cell_input::value_writes([("Approval".into(), text(state))]),
    };
    assert!(
        crate::tables_data::put_table_data_confirmed_for_timezone(
            &pool,
            change("accepted", inserted.row_revision),
            &sender,
            "UTC",
            None,
            vec!["sales_rules".into()]
        )
        .await
        .is_err()
    );
    let sent = crate::tables_data::put_table_data_confirmed_for_timezone(
        &pool,
        change("sent", inserted.row_revision),
        &sender,
        "UTC",
        None,
        vec!["sales_rules".into()],
    )
    .await
    .unwrap();
    let edit_line = PutTableDataRequest {
        profile_name: "sales_rules".into(),
        table_name: "items".into(),
        id: line.inserted_id,
        expected_revision: line.row_revision,
        data: common::cell_input::value_writes([("Description".into(), text("Changed"))]),
    };
    assert!(
        crate::tables_data::put_table_data(&pool, edit_line.clone(), &sender)
            .await
            .is_err()
    );
    let accepted = crate::tables_data::put_table_data_confirmed_for_timezone(
        &pool,
        change("accepted", sent.row_revision),
        &sender,
        "UTC",
        None,
        vec!["sales_rules".into()],
    )
    .await
    .unwrap();
    // Saving a version rewrites the row, which the accepted quote's freeze forbids.
    let snapshot = crate::tables_data::save_row_version(
        &pool,
        common::proto::kompress::tables_data::SaveRowVersionRequest {
            profile_name: "sales_rules".into(),
            table_name: "quotes".into(),
            id: inserted.inserted_id,
            expected_revision: accepted.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap_err();
    assert_eq!(snapshot.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        snapshot.message(),
        "The row is frozen by sales:document_state and cannot be changed: sales_document_final"
    );
    let edit_binding = |data: HashMap<String, Value>, revision| PutTableDataRequest {
        profile_name: "sales_rules".into(),
        table_name: "sales_rules".into(),
        id: binding.inserted_id,
        expected_revision: revision,
        data: common::cell_input::value_writes(data),
    };
    assert_eq!(
        crate::tables_data::put_table_data_confirmed_for_timezone(
            &pool,
            edit_binding(
                HashMap::from([("Workflow".into(), text("order"))]),
                binding.row_revision
            ),
            &sender,
            "UTC",
            None,
            vec!["sales_rules".into()]
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::FailedPrecondition
    );
    let renamed = crate::tables_data::put_table_data_confirmed_for_timezone(
        &pool,
        edit_binding(
            HashMap::from([("Name".into(), text("Customer offers"))]),
            binding.row_revision,
        ),
        &sender,
        "UTC",
        None,
        vec!["sales_rules".into()],
    )
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let stored = storage::bindings(&mut tx, schema).await.unwrap().remove(0);
    assert_eq!(stored.kind, Kind::Quote);
    assert_eq!(stored.line_link_column_ids, [*parent]);
    let source = storage::ordinary(&mut tx, schema, *document).await.unwrap();
    let (_, physical_state, _) = storage::column(&mut tx, *state).await.unwrap();
    let preserved: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1",
        storage::quote(&physical_state),
        source.physical_relation()
    )))
    .bind(inserted.inserted_id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(preserved, "accepted");
    tx.commit().await.unwrap();
    let exported = crate::table_definition::export_profile_blueprint(
        &db,
        common::proto::kompress::table_definition::ExportProfileBlueprintRequest {
            profile_name: "sales_rules".into(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    let blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    assert_eq!(
        blueprint["profile"]["sales_rules"][0]["customer_column"],
        "Buyer"
    );
    assert_eq!(
        blueprint["profile"]["sales_rules"][0]["total_column"],
        "Amount"
    );
    let plan = crate::table_definition::plan_profile_blueprint_import(
        &db,
        common::proto::kompress::table_definition::PlanProfileBlueprintImportRequest {
            keep_existing_tables: vec![],
            target_profile_name: "sales_import".into(),
            blueprint_json: exported.blueprint_json.clone(),
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    crate::table_definition::import_profile_blueprint(
        &db,
        common::proto::kompress::table_definition::ImportProfileBlueprintRequest {
            keep_existing_tables: vec![],
            target_profile_name: "sales_import".into(),
            blueprint_json: exported.blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    crate::table_definition::copy_profile(
        &db,
        common::proto::kompress::table_definition::CopyProfileRequest {
            source_profile_name: "sales_rules".into(),
            target_profile_name: "sales_copy".into(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    for profile in ["sales_copy", "sales_import"] {
        let target: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(profile)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let copied = storage::bindings(&mut tx, target).await.unwrap().remove(0);
        assert_ne!(copied.customer_column_id, *customer_column);
        assert_ne!(copied.total_column_id, *total_column);
        assert_eq!(copied.line_link_column_ids.len(), 1);
        storage::business_columns(
            &mut tx,
            copied.table_id,
            copied.customer_column_id,
            copied.total_column_id,
        )
        .await
        .unwrap();
    }
    tx.rollback().await.unwrap();
    assert!(
        crate::tables_data::put_table_data_confirmed_for_timezone(
            &pool,
            change("draft", accepted.row_revision),
            &sender,
            "UTC",
            None,
            vec!["sales_rules".into()]
        )
        .await
        .is_err()
    );
    let edit_header = PutTableDataRequest {
        profile_name: "sales_rules".into(),
        table_name: "quotes".into(),
        id: inserted.inserted_id,
        expected_revision: accepted.row_revision,
        data: common::cell_input::value_writes([("Price agreed".into(), text("200"))]),
    };
    assert!(
        crate::tables_data::put_table_data_confirmed_for_timezone(
            &pool,
            edit_header.clone(),
            &sender,
            "UTC",
            None,
            vec!["sales_rules".into()]
        )
        .await
        .is_err()
    );
    let delete = |table: &str, record_id, expected_revision| DeleteTableDataRequest {
        profile_name: "sales_rules".into(),
        table_name: table.into(),
        record_id,
        expected_revision,
    };
    crate::tables_data::delete_table_data(
        &pool,
        delete(
            "sales_line_rules",
            line_binding.inserted_id,
            line_binding.row_revision,
        ),
        &sender,
        None,
    )
    .await
    .unwrap();
    crate::tables_data::delete_table_data(
        &pool,
        delete("sales_rules", binding.inserted_id, renamed.row_revision),
        &sender,
        None,
    )
    .await
    .unwrap();
    // Deleting the setup rows releases the documents; their data is unchanged.
    let mut tx = pool.begin().await.unwrap();
    let released: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} WHERE id = $1",
        source.physical_relation()
    )))
    .bind(inserted.inserted_id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    crate::tables_data::put_table_data_confirmed_for_timezone(
        &pool,
        PutTableDataRequest {
            expected_revision: released,
            ..edit_header
        },
        &sender,
        "UTC",
        None,
        vec!["sales_rules".into()],
    )
    .await
    .unwrap();
    crate::tables_data::put_table_data(&pool, edit_line, &sender)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(storage::bindings(&mut tx, schema).await.unwrap().is_empty());
    tx.rollback().await.unwrap();
    // Setup rows are retained records, so Sales stays enabled like other modules
    // whose registered tables hold data.
    assert_eq!(
        crate::capabilities::runtime::configuration::set_configuration(&db, selection(false))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
}
