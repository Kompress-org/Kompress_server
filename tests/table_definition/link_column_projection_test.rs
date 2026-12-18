use crate::common::{resolve_db_column_name, setup_isolated_db, test_profile_name};
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, GetProfileDetailsRequest, LinkedValueDefinition,
    MoneyRounding, PostTableDefinitionRequest, SetColumnRequiredRequest, LinkMode, CopyProfileRequest,
};
use common::proto::kompress::tables_data::{
    SaveRowVersionRequest, GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
    ResolvedTableLinkStatus,
};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rstest::{fixture, rstest};
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::{
    add_table_columns, get_profile_details, post_table_definition, set_column_required,
};
use server::tables_data::{
    save_row_version, get_table_data, post_table_data, put_table_data,
};
use std::collections::HashMap;
use tokio::sync::mpsc;

#[fixture]
async fn pool() -> DatabaseContext {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    pool
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: 0,
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
        required: false,
        unique: false,
        linked_value: None,
        row_currency: None,
        conversion: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
    }
}

fn copied_link(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition { link_mode: LinkMode::Copied as i32, ..column(name, field_type) }
}

fn linked_value(name: &str, link: &str, source: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
            ..Default::default()
        }),
        row_currency: None,
        conversion: None,
        ledger_postings: Vec::new(),
        ..Default::default()
    }
}

fn linked_value_as(name: &str, link: &str, source: &str, mode: LinkMode) -> ColumnDefinition {
    let mut column = linked_value(name, link, source);
    column.linked_value.as_mut().unwrap().mode = mode as i32;
    column
}

fn row_id(id: i64) -> Value {
    Value {
        kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id, version: None })),
    }
}

#[rstest]
#[tokio::test]
async fn link_projection_is_inferred_virtual_and_read_only(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let mut credit_limit = column("credit_limit", "money");
    credit_limit.rounding = MoneyRounding::HalfUp.into();
    credit_limit.currency = "USD".into();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            table_name: "customers".into(),
            columns: vec![column("name", "text"), credit_limit],
            indexes: Vec::new(),
            profile_name: profile.clone(),
            row_display_columns: vec!["name".into()],
            accounting_currency: String::new(),
            global: false,
        },
    )
    .await
    .unwrap();

    let customer_name = resolve_db_column_name(&pool, &profile, "customers", "name").await;
    let customer_credit_limit =
        resolve_db_column_name(&pool, &profile, "customers", "credit_limit").await;
    let insert_customer = format!(
        "INSERT INTO \"{}\".customers (\"{}\", \"{}\") VALUES ($1, $2::NUMERIC) RETURNING id",
        profile, customer_name, customer_credit_limit
    );
    let customer_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert_customer))
        .bind("Acme")
        .bind("123.45")
        .fetch_one(&pool)
        .await
        .unwrap();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            table_name: "orders".into(),
            columns: vec![
                column("customer", "link(customers)"),
                linked_value("customer_name", "customer", "name"),
                linked_value("customer_credit_limit", "customer", "credit_limit"),
                linked_value("credit_limit_lookup", "customer", "credit_limit"),
            ],
            indexes: Vec::new(),
            profile_name: profile.clone(),
            row_display_columns: vec!["customer_name".into()],
            accounting_currency: String::new(),
            global: false,
        },
    )
    .await
    .unwrap();

    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(1);
    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            data: HashMap::from([("customer".into(), row_id(customer_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let loaded = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            id: inserted.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        loaded.data.get("customer_name").map(String::as_str),
        Some("Acme")
    );
    assert_eq!(
        loaded.data.get("customer_credit_limit").map(String::as_str),
        Some("123.45")
    );
    assert_eq!(loaded.data["credit_limit_lookup"], "123.45");
    let money_metadata = sqlx::query_as::<_, (String, String, Option<String>)>(
        r#"SELECT output.field_type, output.rounding, output.currency
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definitions owner ON owner.id = output.table_definition_id
           JOIN schemas profile ON profile.id = owner.schema_id
           WHERE profile.name = $1 AND owner.table_name = 'orders'
             AND output.display_name = 'customer_credit_limit'"#,
    )
    .bind(&profile)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(money_metadata.0.eq_ignore_ascii_case("money"));
    assert_eq!(money_metadata.1, "half_up");
    assert_eq!(money_metadata.2.as_deref(), Some("USD"));

    for name in ["customer_name", "customer_credit_limit", "credit_limit_lookup"] {
        let physical = resolve_db_column_name(&pool, &profile, "orders", name).await;
        let stored: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = $1 AND table_name = 'orders' AND column_name = $2)",
        ).bind(&profile).bind(&physical).fetch_one(&*pool).await.unwrap();
        assert!(!stored, "{name} must be virtual");
    }
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner();
    let orders = details.tables.iter().find(|table| table.name == "orders").unwrap();
    let unique_error = server::table_definition::set_column_unique(
        &pool,
        common::proto::kompress::table_definition::SetColumnUniqueRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            column_id: orders.column_behaviors["customer_name"].column_id,
            unique: true,
            expected_row_version: orders.row_version,
        },
    ).await.unwrap_err();
    assert_eq!(unique_error.code(), tonic::Code::InvalidArgument);
    assert!(unique_error.message().contains("cannot be unique"));
    let index_error = server::table_definition::set_table_indexes(
        &pool,
        common::proto::kompress::table_definition::SetTableIndexesRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            indexes: vec!["customer_name".into()],
            expected_row_version: orders.row_version,
        },
    ).await.unwrap_err();
    assert_eq!(index_error.code(), tonic::Code::InvalidArgument);
    assert!(index_error.message().contains("cannot have a physical index"));

    let missing_target = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            data: HashMap::from([("customer".into(), row_id(i64::MAX))]),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(missing_target.code(), tonic::Code::InvalidArgument);
    assert!(missing_target.message().contains("points to a missing row"));

    let error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile,
            table_name: "orders".into(),
            data: HashMap::from([
                ("customer".into(), row_id(customer_id)),
                (
                    "customer_name".into(),
                    Value {
                        kind: Some(Kind::Text("spoofed".into())),
                    },
                ),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("read-only"));
}

#[tokio::test]
async fn linked_values_follow_saved_versions_and_refresh_only_the_selected_fk() {
    let pool = crate::common::setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = test_profile_name(&pool).await;
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(32);
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            columns: vec![column("name", "text"), column("address.v2", "text")],
            row_display_columns: vec!["name".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            columns: vec![
                copied_link("primary.link", "link(warehouses)"),
                copied_link("secondary.link", "link(warehouses)"),
                linked_value_as("primary_address", "primary.link", "address.v2", LinkMode::Copied),
                linked_value_as("primary_name", "primary.link", "name", LinkMode::Copied),
                linked_value_as("lookup_address", "primary.link", "address.v2", LinkMode::Copied),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let source = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            data: HashMap::from([
                ("name".into(), text("Main")),
                ("address.v2".into(), text("Old address")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let owner = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            data: HashMap::from([
                ("primary.link".into(), row_id(source.inserted_id)),
                ("secondary.link".into(), row_id(source.inserted_id)),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();

    let updated_source = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            id: source.inserted_id,
            expected_revision: source.row_revision,
            data: HashMap::from([("address.v2".into(), text("New address"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let load = GetTableDataRequest {
        profile_name: profile.clone(),
        table_name: "orders".into(),
        id: owner.inserted_id,
    };
    let saved = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(saved.data["primary_address"], "Old address");
    assert_eq!(saved.data["lookup_address"], "Old address");
    let lookup_physical = resolve_db_column_name(&pool, &profile, "orders", "lookup_address").await;
    let lookup_is_physical: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = $1 AND table_name = 'orders' AND column_name = $2)",
    ).bind(&profile).bind(&lookup_physical).fetch_one(&*pool).await.unwrap();
    assert!(!lookup_is_physical);
    let primary = &saved.resolved_links["primary.link"];
    assert_eq!(primary.status, ResolvedTableLinkStatus::Superseded as i32);
    assert_eq!(
        primary.saved.as_ref().unwrap().data["address.v2"],
        "Old address"
    );
    assert_eq!(
        primary.newer.as_ref().unwrap().data["address.v2"],
        "New address"
    );

    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            columns: vec![
                linked_value_as("secondary_address", "secondary.link", "address.v2", LinkMode::Copied),
                linked_value_as("late_lookup_address", "primary.link", "address.v2", LinkMode::Copied),
                copied_link("third.link", "link(warehouses)"),
                linked_value_as("third_address", "third.link", "address.v2", LinkMode::Copied),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let backfilled = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(backfilled.data["secondary_address"], "Old address");
    assert_eq!(backfilled.data["late_lookup_address"], "Old address");
    assert_eq!(backfilled.data["third_address"], "");
    let details = get_profile_details(
        &pool,
        crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: profile.clone(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let orders = details
        .tables
        .iter()
        .find(|table| table.name == "orders")
        .unwrap();
    let definition = orders
        .columns
        .iter()
        .find(|column| column.name == "secondary_address")
        .unwrap();
    assert_eq!(
        definition.linked_value.as_ref().unwrap().link_column,
        "secondary.link"
    );
    assert_eq!(
        definition.linked_value.as_ref().unwrap().source_column,
        "address.v2"
    );
    assert!(orders.column_behaviors["secondary_address"].read_only);
    let required = set_column_required(
        &pool,
        SetColumnRequiredRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            column_id: orders.column_behaviors["secondary_address"].column_id,
            required: true,
            expected_row_version: orders.row_version,
        },
    )
    .await
    .unwrap();
    assert!(required.required);
    assert!(orders.column_behaviors["secondary_address"].renameable);
    assert!(!orders.column_behaviors["secondary_address"].generated);
    let missing_required = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            data: HashMap::from([("primary.link".into(), row_id(source.inserted_id))]),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(missing_required.code(), tonic::Code::InvalidArgument);
    let required_insert = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            data: HashMap::from([("secondary.link".into(), row_id(source.inserted_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let clear_required = reviewed_link_update(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            id: required_insert.inserted_id,
            expected_revision: required_insert.row_revision,
            data: HashMap::from([(
                "secondary.link".into(),
                Value {
                    kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(clear_required.code(), tonic::Code::InvalidArgument);

    let mut revision = backfilled.data["row_revision"].parse::<i64>().unwrap();
    let unchanged = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            id: owner.inserted_id,
            expected_revision: revision,
            data: HashMap::from([("primary.link".into(), row_id(source.inserted_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    revision = unchanged.row_revision;
    assert_eq!(
        get_table_data(&pool, load.clone()).await.unwrap().data["primary_address"],
        "Old address"
    );

    let archived_again = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            id: source.inserted_id,
            expected_revision: updated_source.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            id: source.inserted_id,
            expected_revision: archived_again.row_revision,
            data: HashMap::from([
                ("address.v2".into(), text("Newest address")),
                ("name".into(), text("Renamed warehouse")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let request = PutTableDataRequest {
        profile_name: profile.clone(),
        table_name: "orders".into(),
        id: owner.inserted_id,
        expected_revision: revision,
        data: HashMap::from([("primary.link".into(), selection(source.inserted_id, 2))]),
    };
    assert_eq!(
        put_table_data(&pool, request.clone(), &indexer)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let after_stale = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(after_stale.data["primary_address"], "Old address");
    assert_eq!(
        after_stale.resolved_links["primary.link"]
            .newer
            .as_ref()
            .unwrap()
            .data["address.v2"],
        "Newest address"
    );

    let accepted = reviewed_link_update(
        &pool,
        PutTableDataRequest {
            data: HashMap::from([("primary.link".into(), selection(source.inserted_id, 3))]),
            ..request.clone()
        },
        &indexer,
    )
    .await
    .unwrap();
    let refreshed = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(refreshed.data["primary_address"], "Newest address");
    assert_eq!(refreshed.data["lookup_address"], "Newest address");
    assert_eq!(refreshed.data["primary_name"], "Renamed warehouse");
    assert_eq!(refreshed.data["secondary_address"], "Old address");
    assert_eq!(
        refreshed.resolved_links["primary.link"]
            .saved
            .as_ref()
            .unwrap()
            .version,
        3
    );
    assert_eq!(
        refreshed.resolved_links["secondary.link"]
            .saved
            .as_ref()
            .unwrap()
            .version,
        1
    );

    let spoofed = put_table_data(
        &pool,
        PutTableDataRequest {
            expected_revision: accepted.row_revision,
            data: HashMap::from([("primary_address".into(), text("spoofed"))]),
            ..request.clone()
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(spoofed.code(), tonic::Code::InvalidArgument);
    reviewed_link_update(
        &pool,
        PutTableDataRequest {
            expected_revision: accepted.row_revision,
            data: HashMap::from([(
                "primary.link".into(),
                Value {
                    kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})),
                },
            )]),
            ..request
        },
        &indexer,
    )
    .await
    .unwrap();
    let cleared = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(cleared.data["primary_address"], "");
    assert_eq!(cleared.data["lookup_address"], "");
    assert_eq!(cleared.data["primary_name"], "");
    assert_eq!(cleared.data["secondary_address"], "Old address");

    let other = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            data: HashMap::from([
                ("name".into(), text("Other warehouse")),
                ("address.v2".into(), text("Other address")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    reviewed_link_update(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            id: owner.inserted_id,
            expected_revision: cleared.data["row_revision"].parse().unwrap(),
            data: HashMap::from([("primary.link".into(), row_id(other.inserted_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let switched = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(switched.data["primary_address"], "Other address");
    assert_eq!(switched.data["lookup_address"], "Other address");
    assert_eq!(switched.data["primary_name"], "Other warehouse");
    assert_eq!(switched.data["secondary_address"], "Old address");

    for (table, old, new) in [
        ("orders", "primary_address", "Warehouse address"),
        ("orders", "primary.link", "Warehouse FK.v2"),
        ("warehouses", "address.v2", "Street.v3"),
    ] {
        crate::common::set_single_column_alias(
            &pool,
            crate::common::SingleColumnAliasChange {
                profile_name: profile.clone(),
                table_name: table.into(),
                old_column_name: old.into(),
                new_column_name: new.into(),
            },
        )
        .await
        .unwrap();
    }
    let renamed = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            id: owner.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(renamed.data["Warehouse address"], "Other address");
    assert!(!renamed.data.contains_key("primary_address"));
    assert_eq!(
        renamed.resolved_links["Warehouse FK.v2"]
            .saved
            .as_ref()
            .unwrap()
            .data["Street.v3"],
        "Other address"
    );
    let details = get_profile_details(
        &pool,
        crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: profile.clone(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let orders = details
        .tables
        .iter()
        .find(|table| table.name == "orders")
        .unwrap();
    let linked = orders
        .columns
        .iter()
        .find(|column| column.name == "Warehouse address")
        .unwrap()
        .linked_value
        .as_ref()
        .unwrap();
    assert_eq!(linked.link_column, "Warehouse FK.v2");
    assert_eq!(linked.source_column, "Street.v3");
    assert!(orders.column_behaviors["Warehouse address"].renameable);
    let structure = server::table_structure::get_table_structure(
        &pool,
        common::proto::kompress::table_structure::GetTableStructureRequest {
            profile_name: profile.clone(),
            table_names: vec!["orders".into()],
        },
    )
    .await
    .unwrap();
    let structure_column = structure.table_structures["orders"]
        .columns
        .iter()
        .find(|column| column.name == "Warehouse address")
        .unwrap();
    assert!(structure_column.read_only);
    assert!(structure_column.renameable);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "empty_orders".into(),
            columns: vec![
                copied_link("warehouse", "link(warehouses)"),
                linked_value_as("address", "warehouse", "Street.v3", LinkMode::Copied),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let details = get_profile_details(
        &pool,
        crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: profile.clone(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let empty = details
        .tables
        .iter()
        .find(|table| table.name == "empty_orders")
        .unwrap();
    server::table_definition::put_table_definition(
        &pool,
        common::proto::kompress::table_definition::PutTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "empty_orders".into(),
            new_table_name: "empty_orders".into(),
            expected_row_version: empty.row_version,
            remove_column_ids: vec![empty.column_behaviors["address"].column_id],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let remaining = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "empty_orders".into(),
            data: HashMap::from([("warehouse".into(), row_id(other.inserted_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let remaining = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "empty_orders".into(),
            id: remaining.inserted_id,
        },
    )
    .await
    .unwrap();
    assert!(remaining.resolved_links.contains_key("warehouse"));
    assert!(!remaining.data.contains_key("address"));

    let current = get_table_data(&pool, load.clone()).await.unwrap();
    save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(), table_name: "orders".into(), id: owner.inserted_id,
            expected_revision: current.data["row_revision"].parse().unwrap(),
        },
        uuid::Uuid::nil(),
    ).await.unwrap();
    let archived_owner = server::tables_data::get_table_data_version_for_timezone(
        &pool,
        common::proto::kompress::tables_data::GetTableDataVersionRequest {
            profile_name: profile.clone(), table_name: "orders".into(), id: owner.inserted_id, version: 1,
        },
        "UTC",
    ).await.unwrap();
    assert_eq!(archived_owner.data["lookup_address"], "Other address");
    let archived_lookup: bool = sqlx::query_scalar(
        "SELECT snapshot ? $2 FROM table_row_versions WHERE table_definition_id = $1 AND source_row_id = $3 AND version_number = 1",
    ).bind(orders.id).bind(&lookup_physical).bind(owner.inserted_id).fetch_one(&*pool).await.unwrap();
    assert!(!archived_lookup);
    server::table_definition::put_table_definition(
        &pool,
        common::proto::kompress::table_definition::PutTableDefinitionRequest {
            profile_name: profile.clone(), table_name: "orders".into(), new_table_name: "orders".into(),
            expected_row_version: orders.row_version,
            remove_column_ids: vec![orders.column_behaviors["lookup_address"].column_id],
            ..Default::default()
        },
    ).await.unwrap();
    let after_removal = get_table_data(&pool, load.clone()).await.unwrap();
    assert!(!after_removal.data.contains_key("lookup_address"));
    assert_eq!(after_removal.data["late_lookup_address"], "Other address");
    assert_eq!(after_removal.data["Warehouse address"], "Other address");
    assert!(after_removal.resolved_links.contains_key("Warehouse FK.v2"));
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

#[rstest]
#[tokio::test]
async fn linked_sources_support_scripts_companions_and_fk_versions(
    #[future] pool: DatabaseContext,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "partners".into(),
            columns: vec![column("name", "text")],
            row_display_columns: vec!["name".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let partner = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "partners".into(),
            data: HashMap::from([("name".into(), text("Original partner"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let stock = column("stock", "numeric");
    let flag = column("flag", "boolean");
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "projection_sources".into(),
            columns: vec![
                column("phone", "phone"),
                column("iban", "iban"),
                stock,
                flag,
                copied_link("partner", "link(partners)"),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let source = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "projection_sources".into(),
            data: HashMap::from([
                ("phone".into(), text("+421905123456")),
                ("phone_ext".into(), text("123")),
                ("iban".into(), text("DE89370400440532013000")),
                ("partner".into(), row_id(partner.inserted_id)),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let stock_physical = resolve_db_column_name(&pool, &profile, "projection_sources", "stock").await;
    let flag_physical = resolve_db_column_name(&pool, &profile, "projection_sources", "flag").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{profile}\".projection_sources SET \"{stock_physical}\" = 12, \"{flag_physical}\" = TRUE WHERE id = $1",
    ))).bind(source.inserted_id).execute(&pool).await.unwrap();
    let archived_partner = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: "partners".into(),
            id: partner.inserted_id,
            expected_revision: partner.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "partners".into(),
            id: partner.inserted_id,
            expected_revision: archived_partner.row_revision,
            data: HashMap::from([("name".into(), text("New partner"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "copies".into(),
            columns: vec![
                copied_link("source", "link(projection_sources)"),
                linked_value_as("phone", "source", "phone", LinkMode::Copied),
                linked_value_as("iban", "source", "iban", LinkMode::Copied),
                linked_value_as("stock", "source", "stock", LinkMode::Copied),
                linked_value_as("flag", "source", "flag", LinkMode::Copied),
                ColumnDefinition { link_mode: LinkMode::Copied as i32, ..linked_value_as("partner", "source", "partner", LinkMode::Copied) },
                linked_value_as("partner_name", "partner", "name", LinkMode::Copied),
                ColumnDefinition { link_mode: LinkMode::Copied as i32, ..linked_value_as("partner_lookup", "source", "partner", LinkMode::Copied) },
                linked_value_as("partner_lookup_name", "partner_lookup", "name", LinkMode::Copied),
                linked_value_as("copied_lookup_name", "partner_lookup", "name", LinkMode::Copied),
                linked_value_as("extension", "source", "phone_ext", LinkMode::Copied),
                column("calculated", "numeric"),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let details = get_profile_details(
        &pool,
        crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: profile.clone(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let copies = details
        .tables
        .iter()
        .find(|table| table.name == "copies")
        .unwrap();
    let replace_writer = server::table_script::post_table_script(
        &pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: copies.id,
            target_column: "stock".into(),
            script: "1".into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(replace_writer.code(), tonic::Code::InvalidArgument);
    server::table_script::post_table_script(
        &pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: copies.id,
            target_column: "calculated".into(),
            script: r#"(decimal-add (steel_get_column "stock") 1)"#.into(),
            description: "Read a system-copied value".into(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();
    let copy = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "copies".into(),
            data: HashMap::from([
                ("source".into(), row_id(source.inserted_id)),
                ("calculated".into(), crate::common::decimal_cell("13")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let read_copy = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "copies".into(),
            id: copy.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read_copy.data["phone_ext"], "123");
    assert_eq!(read_copy.data["extension"], "123");
    assert_eq!(read_copy.data["iban_country"], "DE");
    assert_eq!(read_copy.data["partner_name"], "Original partner");
    assert_eq!(read_copy.data["partner_lookup_name"], "Original partner");
    assert_eq!(read_copy.data["copied_lookup_name"], "Original partner");
    assert_eq!(read_copy.resolved_links["partner_lookup"].saved.as_ref().unwrap().version, 1);
    let virtual_storage: Vec<(String, Option<String>, bool, Option<bool>)> = sqlx::query_as(
        "SELECT output.physical_name, link.version_column_name,
                EXISTS (SELECT 1 FROM information_schema.columns c WHERE c.table_schema = $1 AND c.table_name = 'copies' AND c.column_name = output.physical_name),
                CASE WHEN link.version_column_name IS NOT NULL THEN EXISTS (SELECT 1 FROM information_schema.columns c WHERE c.table_schema = $1 AND c.table_name = 'copies' AND c.column_name = link.version_column_name) END
         FROM table_definition_link_projections projection
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         JOIN table_definitions definition ON definition.id = output.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         LEFT JOIN table_definition_links link ON link.column_id = output.id
         WHERE profile.name = $1 AND definition.table_name = 'copies'",
    ).bind(&profile).fetch_all(&*pool).await.unwrap();
    assert!(!virtual_storage.is_empty());
    assert!(virtual_storage.iter().all(|(_, _, stored, version_stored)| !*stored && *version_stored != Some(true)));
    assert_eq!(read_copy.data["stock"].parse::<f64>().unwrap(), 12.0);
    assert!(matches!(read_copy.data["flag"].as_str(), "true" | "t"));
    assert_eq!(read_copy.data["calculated"].parse::<f64>().unwrap(), 13.0);
    assert_eq!(
        read_copy.resolved_links["partner"]
            .saved
            .as_ref()
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        read_copy.resolved_links["partner"]
            .saved
            .as_ref()
            .unwrap()
            .data["name"],
        "Original partner"
    );
    assert_eq!(
        read_copy.resolved_links["partner"]
            .newer
            .as_ref()
            .unwrap()
            .data["name"],
        "New partner"
    );
    for name in [
        "stock",
        "flag",
        "partner",
        "phone",
        "phone_ext",
        "phone_country",
        "iban_country",
        "extension",
    ] {
        let error = put_table_data(
            &pool,
            PutTableDataRequest {
                profile_name: profile.clone(),
                table_name: "copies".into(),
                id: copy.inserted_id,
                expected_revision: copy.row_revision,
                data: HashMap::from([(name.into(), text("spoofed"))]),
            },
            &indexer,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "copies".into(),
            id: copy.inserted_id,
            expected_revision: copy.row_revision,
            data: HashMap::from([("calculated".into(), crate::common::decimal_cell("13"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "chained".into(),
            columns: vec![
                copied_link("copy", "link(copies)"),
                linked_value_as("phone", "copy", "phone", LinkMode::Copied),
                linked_value_as("stock", "copy", "stock", LinkMode::Copied),
                ColumnDefinition { link_mode: LinkMode::Copied as i32, ..linked_value_as("partner", "copy", "partner", LinkMode::Copied) },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let chained = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(), table_name: "chained".into(),
            data: HashMap::from([("copy".into(), row_id(copy.inserted_id))]),
        },
        &indexer,
    ).await.unwrap();
    let chained = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "chained".into(), id: chained.inserted_id,
    }).await.unwrap();
    assert_eq!(chained.data["phone_ext"], "123");
    assert_eq!(chained.data["stock"], read_copy.data["stock"]);
    assert_eq!(chained.data["partner"], partner.inserted_id.to_string());
    assert_eq!(chained.resolved_links["partner"].saved.as_ref().unwrap().data["name"], "Original partner");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            columns: vec![copied_link("source", "link(projection_sources)")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let backfilled = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            data: HashMap::from([("source".into(), row_id(source.inserted_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let current_source = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "projection_sources".into(),
            id: source.inserted_id,
        },
    )
    .await
    .unwrap();
    let archived_source = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: "projection_sources".into(),
            id: source.inserted_id,
            expected_revision: current_source.data["row_revision"].parse().unwrap(),
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "projection_sources".into(),
            id: source.inserted_id,
            expected_revision: archived_source.row_revision,
            data: HashMap::from([
                ("phone".into(), text("+421905654321")),
                ("phone_ext".into(), text("999")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            columns: vec![
                linked_value_as("phone", "source", "phone", LinkMode::Copied),
                linked_value_as("iban", "source", "iban", LinkMode::Copied),
                ColumnDefinition { link_mode: LinkMode::Copied as i32, ..linked_value_as("partner", "source", "partner", LinkMode::Copied) },
                linked_value_as("partner_name", "partner", "name", LinkMode::Copied),
                ColumnDefinition { link_mode: LinkMode::Copied as i32, ..linked_value_as("partner_lookup", "source", "partner", LinkMode::Copied) },
                linked_value_as("partner_lookup_name", "partner_lookup", "name", LinkMode::Copied),
                linked_value_as("copied_lookup_name", "partner_lookup", "name", LinkMode::Copied),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let saved = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            id: backfilled.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(saved.data["phone"], read_copy.data["phone"]);
    assert_eq!(saved.data["phone_ext"], "123");
    assert_eq!(saved.data["iban_country"], "DE");
    assert_eq!(saved.data["partner_name"], "Original partner");
    assert_eq!(saved.data["partner_lookup_name"], "Original partner");
    assert_eq!(saved.data["copied_lookup_name"], "Original partner");
    assert_eq!(
        saved.resolved_links["partner"]
            .saved
            .as_ref()
            .unwrap()
            .version,
        1
    );
    let cleared = reviewed_link_update(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            id: backfilled.inserted_id,
            expected_revision: saved.data["row_revision"].parse().unwrap(),
            data: HashMap::from([(
                "source".into(),
                Value {
                    kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    assert!(cleared.success);
    let cleared = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            id: backfilled.inserted_id,
        },
    )
    .await
    .unwrap();
    for name in [
        "phone",
        "phone_ext",
        "iban",
        "iban_country",
        "partner",
        "partner_name",
        "partner_lookup",
        "partner_lookup_name",
        "copied_lookup_name",
    ] {
        assert_eq!(cleared.data[name], "");
    }
}

async fn reviewed_link_update(
    pool: &DatabaseContext,
    update: PutTableDataRequest,
    indexer: &mpsc::Sender<IndexCommand>,
) -> Result<common::proto::kompress::tables_data::PutTableDataResponse, tonic::Status> {
    use common::proto::kompress::tables_data::{PutTableDataConfirmedRequest, tables_data_server::TablesData};
    use server::auth::jwt::Claims;
    use server::tables_data::grpc::TablesDataService;

    let sub = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&**pool).await.unwrap();
    let service = TablesDataService { db_pool: pool.clone(), indexer_tx: indexer.clone() };
    let request = |preview_token: String| {
        let mut req = tonic::Request::new(PutTableDataConfirmedRequest {
            update: Some(update.clone()),
            owner_move: Some(common::proto::kompress::tables_data::OwnerMoveReview {
                preview_token, ..Default::default()
            }),
            ..Default::default()
        });
        req.extensions_mut().insert(Claims { sub, exp: i64::MAX, iat: 0, epoch: 0 });
        req
    };
    let preview = service.preview_owner_move(request(String::new())).await?.into_inner();
    Ok(service.put_table_data_confirmed(request(preview.preview_token)).await?.into_inner())
}

fn selection(id: i64, version: i64) -> Value {
    Value {
        kind: Some(Kind::Link(common::proto::kompress::common::LinkValue {
            id,
            version: Some(version),
        })),
    }
}

#[rstest]
#[tokio::test]
async fn lookups_chain_adresar_table1_table2(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let table = |name: &str, columns: Vec<ColumnDefinition>| PostTableDefinitionRequest {
        table_name: name.into(),
        columns,
        profile_name: profile.clone(),
        ..Default::default()
    };
    post_table_definition(&pool, table("adresar", vec![column("name", "text")])).await.unwrap();
    post_table_definition(
        &pool,
        table(
            "table1",
            vec![
                column("customer", "link(adresar)"),
                linked_value("customer_name", "customer", "name"),
            ],
        ),
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        table(
            "table2",
            vec![
                column("order", "link(table1)"),
                linked_value("order_customer", "order", "customer"),
                linked_value("customer_name", "order_customer", "name"),
            ],
        ),
    )
    .await
    .unwrap();

    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(8);
    let insert = |name: &str, data: HashMap<String, Value>| PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: name.into(),
        data,
    };
    let acme = post_table_data(&pool, insert("adresar", HashMap::from([("name".into(), text("Acme"))])), &indexer)
        .await
        .unwrap();
    let order = post_table_data(&pool, insert("table1", HashMap::from([("customer".into(), row_id(acme.inserted_id))])), &indexer)
        .await
        .unwrap();
    let invoice = post_table_data(&pool, insert("table2", HashMap::from([("order".into(), row_id(order.inserted_id))])), &indexer)
        .await
        .unwrap();

    let load = |name: &str, id: i64| GetTableDataRequest {
        profile_name: profile.clone(),
        table_name: name.into(),
        id,
    };
    let table1 = get_table_data(&pool, load("table1", order.inserted_id)).await.unwrap();
    assert_eq!(table1.data["customer_name"], "Acme");
    let table2 = get_table_data(&pool, load("table2", invoice.inserted_id)).await.unwrap();
    assert_eq!(table2.data["customer_name"], "Acme");

    add_table_columns(
        &pool,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "table2".into(),
            columns: vec![linked_value("direct_name", "order", "customer_name")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let table2 = get_table_data(&pool, load("table2", invoice.inserted_id)).await.unwrap();
    assert_eq!(table2.data["direct_name"], "Acme");
}

#[rstest]
#[tokio::test]
async fn cross_table_lookups_keep_each_hops_saved_version(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let table = |name: &str, columns: Vec<ColumnDefinition>| PostTableDefinitionRequest {
        table_name: name.into(), columns, profile_name: profile.clone(), ..Default::default()
    };
    post_table_definition(&pool, table("directory", vec![column("street", "text")])).await.unwrap();
    post_table_definition(&pool, table("adresar", vec![
        copied_link("firma", "link(directory)"), linked_value_as("ulica", "firma", "street", LinkMode::Copied),
    ])).await.unwrap();
    post_table_definition(&pool, table("tovar", vec![
        copied_link("odberatel", "link(adresar)"), linked_value_as("ulica", "odberatel", "ulica", LinkMode::Copied),
    ])).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let insert = |name: &str, data: HashMap<String, Value>| PostTableDataRequest {
        profile_name: profile.clone(), table_name: name.into(), data,
    };
    let directory = post_table_data(&pool, insert("directory", HashMap::from([
        ("street".into(), text("Old street")),
    ])), &indexer).await.unwrap();
    let adresar = post_table_data(&pool, insert("adresar", HashMap::from([
        ("firma".into(), row_id(directory.inserted_id)),
    ])), &indexer).await.unwrap();
    let tovar = post_table_data(&pool, insert("tovar", HashMap::from([
        ("odberatel".into(), row_id(adresar.inserted_id)),
    ])), &indexer).await.unwrap();
    let load = |name: &str, id: i64| GetTableDataRequest {
        profile_name: profile.clone(), table_name: name.into(), id,
    };
    assert_eq!(get_table_data(&pool, load("tovar", tovar.inserted_id)).await.unwrap().data["ulica"], "Old street");

    // Change both a stored source and a source with its own virtual values.
    for name in ["directory", "adresar"] {
        add_table_columns(&pool, AddTableColumnsRequest {
            profile_name: profile.clone(), table_name: name.into(),
            columns: vec![column("extra", "text")], ..Default::default()
        }).await.unwrap();
        assert_eq!(get_table_data(&pool, load("adresar", adresar.inserted_id)).await.unwrap().data["ulica"], "Old street");
        assert_eq!(get_table_data(&pool, load("tovar", tovar.inserted_id)).await.unwrap().data["ulica"], "Old street");
    }

    let archived = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "directory".into(), id: directory.inserted_id,
        expected_revision: directory.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "directory".into(), id: directory.inserted_id,
        expected_revision: archived.row_revision,
        data: HashMap::from([("street".into(), text("New street"))]),
    }, &indexer).await.unwrap();
    assert_eq!(get_table_data(&pool, load("adresar", adresar.inserted_id)).await.unwrap().data["ulica"], "Old street");
    assert_eq!(get_table_data(&pool, load("tovar", tovar.inserted_id)).await.unwrap().data["ulica"], "Old street");

    let archived = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "adresar".into(), id: adresar.inserted_id,
        expected_revision: adresar.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    reviewed_link_update(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "adresar".into(), id: adresar.inserted_id,
        expected_revision: archived.row_revision,
        data: HashMap::from([("firma".into(), selection(directory.inserted_id, 2))]),
    }, &indexer).await.unwrap();
    assert_eq!(get_table_data(&pool, load("adresar", adresar.inserted_id)).await.unwrap().data["ulica"], "New street");
    let saved = get_table_data(&pool, load("tovar", tovar.inserted_id)).await.unwrap();
    assert_eq!(saved.data["ulica"], "Old street");
    assert_eq!(saved.resolved_links["odberatel"].saved.as_ref().unwrap().data["ulica"], "Old street");

    let archived = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "tovar".into(), id: tovar.inserted_id,
        expected_revision: tovar.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    reviewed_link_update(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "tovar".into(), id: tovar.inserted_id,
        expected_revision: archived.row_revision,
        data: HashMap::from([("odberatel".into(), selection(adresar.inserted_id, 2))]),
    }, &indexer).await.unwrap();
    assert_eq!(get_table_data(&pool, load("tovar", tovar.inserted_id)).await.unwrap().data["ulica"], "New street");
}

#[rstest]
#[tokio::test]
async fn cross_table_lookup_cycle_rolls_back_definition(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "first".into(),
        columns: vec![column("name", "text")], ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "second".into(),
        columns: vec![column("parent", "link(first)"), linked_value("name", "parent", "name")],
        ..Default::default()
    }).await.unwrap();
    let error = add_table_columns(&pool, AddTableColumnsRequest {
        profile_name: profile.clone(), table_name: "first".into(),
        columns: vec![column("back", "link(second)"), linked_value("loop", "back", "name")],
        ..Default::default()
    }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "Linked value dependency cycle");
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner();
    let first = details.tables.iter().find(|table| table.name == "first").unwrap();
    assert!(!first.columns.iter().any(|column| column.name == "back" || column.name == "loop"));
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(8);
    let first = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "first".into(),
        data: HashMap::from([("name".into(), text("Still readable"))]),
    }, &indexer).await.unwrap();
    let second = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "second".into(),
        data: HashMap::from([("parent".into(), row_id(first.inserted_id))]),
    }, &indexer).await.unwrap();
    let second = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "second".into(), id: second.inserted_id,
    }).await.unwrap();
    assert_eq!(second.data["name"], "Still readable");
}

#[rstest]
#[case(LinkMode::Lookup, "New name", ResolvedTableLinkStatus::Current)]
#[case(LinkMode::Copied, "Old name", ResolvedTableLinkStatus::Superseded)]
#[tokio::test]
async fn link_mode_controls_values_resolution_and_labels(
    #[future] pool: DatabaseContext,
    #[case] mode: LinkMode,
    #[case] expected: &str,
    #[case] status: ResolvedTableLinkStatus,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        columns: vec![column("name", "text")], row_display_columns: vec!["name".into()],
        ..Default::default()
    }).await.unwrap();
    let mut link = column("target", "link(targets)");
    link.link_mode = mode as i32;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        columns: vec![link, linked_value_as("target_name", "target", "name", mode)],
        row_display_columns: vec!["target".into()], ..Default::default()
    }).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let target = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        data: HashMap::from([("name".into(), text("Old name"))]),
    }, &indexer).await.unwrap();
    let owner = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        data: HashMap::from([("target".into(), row_id(target.inserted_id))]),
    }, &indexer).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "targets".into(), id: target.inserted_id,
        expected_revision: target.row_revision,
        data: HashMap::from([("name".into(), text("New name"))]),
    }, &indexer).await.unwrap();
    let owner = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "owners".into(), id: owner.inserted_id,
    }).await.unwrap();
    assert_eq!(owner.data["target_name"], expected);
    assert_eq!(owner.row_display_values, vec![expected]);
    let resolved = &owner.resolved_links["target"];
    assert_eq!(resolved.status, status as i32);
    let saved = resolved.saved.as_ref().unwrap();
    assert_eq!(saved.data["name"], expected);
    assert_eq!(saved.row_display_values, vec![expected]);
    match mode {
        LinkMode::Lookup => {
            assert_eq!(saved.version, 1);
            assert!(resolved.newer.is_none());
        }
        LinkMode::Copied => {
            assert_eq!(saved.version, 1);
            assert_eq!(resolved.newer.as_ref().unwrap().version, 2);
            assert_eq!(resolved.newer.as_ref().unwrap().data["name"], "New name");
        }
    }
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile,
    })).await.unwrap().into_inner();
    assert_eq!(details.tables.iter().find(|table| table.name == "owners").unwrap()
        .columns.iter().find(|column| column.name == "target").unwrap().link_mode, mode as i32);
}

#[rstest]
#[tokio::test]
async fn copied_link_freezes_lookup_values_and_nested_labels(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let table = |name: &str, columns: Vec<ColumnDefinition>, display: &str| PostTableDefinitionRequest {
        table_name: name.into(), columns, profile_name: profile.clone(),
        row_display_columns: vec![display.into()], ..Default::default()
    };
    post_table_definition(&pool, table("krajiny", vec![column("nazov", "text")], "nazov")).await.unwrap();
    let mut krajina = column("krajina", "link(krajiny)");
    krajina.link_mode = LinkMode::Lookup as i32;
    post_table_definition(&pool, table("adresar", vec![
        krajina, column("poznamka", "text"), linked_value("nazov_krajiny", "krajina", "nazov"),
    ], "krajina")).await.unwrap();
    post_table_definition(&pool, table("faktura", vec![
        copied_link("odberatel", "link(adresar)"), linked_value_as("nazov_krajiny", "odberatel", "nazov_krajiny", LinkMode::Copied),
    ], "odberatel")).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let insert = |name: &str, data: HashMap<String, Value>| PostTableDataRequest {
        profile_name: profile.clone(), table_name: name.into(), data,
    };
    let country = post_table_data(&pool, insert("krajiny", HashMap::from([
        ("nazov".into(), text("Old country")),
    ])), &indexer).await.unwrap();
    let address = post_table_data(&pool, insert("adresar", HashMap::from([
        ("krajina".into(), row_id(country.inserted_id)),
    ])), &indexer).await.unwrap();
    let invoice = post_table_data(&pool, insert("faktura", HashMap::from([
        ("odberatel".into(), row_id(address.inserted_id)),
    ])), &indexer).await.unwrap();
    let archived = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "krajiny".into(), id: country.inserted_id,
        expected_revision: country.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "krajiny".into(), id: country.inserted_id,
        expected_revision: archived.row_revision,
        data: HashMap::from([("nazov".into(), text("New country"))]),
    }, &indexer).await.unwrap();
    let load = |name: &str, id: i64| GetTableDataRequest {
        profile_name: profile.clone(), table_name: name.into(), id,
    };
    let live = get_table_data(&pool, load("adresar", address.inserted_id)).await.unwrap();
    assert_eq!(live.data["nazov_krajiny"], "New country");
    assert_eq!(live.row_display_values, vec!["New country"]);
    let saved = get_table_data(&pool, load("faktura", invoice.inserted_id)).await.unwrap();
    assert_eq!(saved.data["nazov_krajiny"], "Old country");
    assert_eq!(saved.row_display_values, vec!["Old country"]);
    assert_eq!(saved.resolved_links["odberatel"].saved.as_ref().unwrap().data["nazov_krajiny"], "Old country");
    assert_eq!(saved.resolved_links["odberatel"].saved.as_ref().unwrap().row_display_values, vec!["Old country"]);

    // Exercise the archived-address branch as well as the current physical row.
    let archived = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "adresar".into(), id: address.inserted_id,
        expected_revision: address.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "adresar".into(), id: address.inserted_id,
        expected_revision: archived.row_revision,
        data: HashMap::from([("poznamka".into(), text("Changed"))]),
    }, &indexer).await.unwrap();
    let saved = get_table_data(&pool, load("faktura", invoice.inserted_id)).await.unwrap();
    assert_eq!(saved.data["nazov_krajiny"], "Old country");
    assert_eq!(saved.row_display_values, vec!["Old country"]);
    let resolved = &saved.resolved_links["odberatel"];
    assert_eq!(resolved.saved.as_ref().unwrap().data["nazov_krajiny"], "Old country");
    assert_eq!(resolved.saved.as_ref().unwrap().row_display_values, vec!["Old country"]);
    assert_eq!(resolved.newer.as_ref().unwrap().data["nazov_krajiny"], "New country");
    assert_eq!(resolved.newer.as_ref().unwrap().row_display_values, vec!["New country"]);
}

#[rstest]
#[tokio::test]
async fn profile_copy_preserves_copied_mode(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let target = crate::common::unique_profile_name();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        columns: vec![column("name", "text")], ..Default::default()
    }).await.unwrap();
    let mut link = column("target", "link(targets)");
    link.link_mode = LinkMode::Copied as i32;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        columns: vec![link], ..Default::default()
    }).await.unwrap();
    server::table_definition::copy_profile(&pool, CopyProfileRequest {
        source_profile_name: profile, target_profile_name: target.clone(),
        table_names: vec!["targets".into(), "owners".into()],
    }).await.unwrap();
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: target.clone(),
    })).await.unwrap().into_inner();
    let owner = details.tables.iter().find(|table| table.name == "owners").unwrap();
    assert_eq!(owner.columns.iter().find(|column| column.name == "target").unwrap().link_mode, LinkMode::Copied as i32);
    let mode: i16 = sqlx::query_scalar("SELECT mode FROM table_definition_links WHERE source_table_id = $1")
        .bind(owner.id).fetch_one(&pool).await.unwrap();
    assert_eq!(i32::from(mode), LinkMode::Copied as i32);
}

#[rstest]
#[case("text", LinkMode::Copied as i32)]
#[case("text", 99)]
#[case("link(missing)", 99)]
#[tokio::test]
async fn invalid_link_modes_are_rejected(
    #[future] pool: DatabaseContext,
    #[case] field_type: &str,
    #[case] mode: i32,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let mut invalid = column("invalid", field_type);
    invalid.link_mode = mode;
    let error = post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "invalid_mode".into(),
        columns: vec![invalid], ..Default::default()
    }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[rstest]
#[case(LinkMode::Lookup)]
#[case(LinkMode::Copied)]
#[tokio::test]
async fn deletion_checks_lookup_references_at_any_version(
    #[future] pool: DatabaseContext,
    #[case] mode: LinkMode,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        columns: vec![column("name", "text")], ..Default::default()
    }).await.unwrap();
    let mut link = column("target", "link(targets)");
    link.link_mode = mode as i32;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        columns: vec![link], ..Default::default()
    }).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let target = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        data: HashMap::from([("name".into(), text("Target"))]),
    }, &indexer).await.unwrap();
    post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        data: HashMap::from([("target".into(), row_id(target.inserted_id))]),
    }, &indexer).await.unwrap();
    let delete = |revision| common::proto::kompress::tables_data::DeleteTableDataRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        record_id: target.inserted_id, expected_revision: revision,
    };
    assert_eq!(server::tables_data::delete_table_data(
        &pool, delete(target.row_revision), &indexer, None,
    ).await.unwrap_err().code(), tonic::Code::FailedPrecondition);
    let archived = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "targets".into(), id: target.inserted_id,
        expected_revision: target.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    let impact = server::tables_data::table_update_impact(&pool,
        common::proto::kompress::tables_data::TableUpdateImpactRequest {
            profile_name: profile.clone(), table_name: "targets".into(), id: target.inserted_id,
        },
    ).await.unwrap();
    assert!(!impact.affected_profiles.contains(&profile));
    let deleted = server::tables_data::delete_table_data(
        &pool, delete(archived.row_revision), &indexer, None,
    ).await;
    match mode {
        LinkMode::Lookup => {
            let error = deleted.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-row-has-lookup-references");
        }
        LinkMode::Copied => assert!(deleted.is_ok()),
    }
}

#[rstest]
#[case(LinkMode::Lookup, false)]
#[case(LinkMode::Lookup, true)]
#[case(LinkMode::Copied, false)]
#[case(LinkMode::Copied, true)]
#[tokio::test]
async fn script_inputs_require_copied_links(
    #[future] pool: DatabaseContext,
    #[case] mode: LinkMode,
    #[case] forward: bool,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        columns: vec![column("name", "text")], ..Default::default()
    }).await.unwrap();
    let mut link = column("target", "link(targets)");
    link.link_mode = mode as i32;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        columns: vec![link, linked_value_as("target_name", "target", "name", mode), column("result", "text")],
        ..Default::default()
    }).await.unwrap();
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile,
    })).await.unwrap().into_inner();
    let owner = details.tables.iter().find(|table| table.name == "owners").unwrap();
    let result = server::table_script::post_table_script(&pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: owner.id, target_column: "result".into(),
            script: if forward { r#"(steel_get_column "target" "name")"# } else {
                r#"(steel_get_column "target_name")"#
            }.into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    ).await;
    match mode {
        LinkMode::Lookup => {
            let error = result.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().contains("COPIED"));
        }
        LinkMode::Copied => assert!(result.is_ok(), "{result:?}"),
    }
}

#[rstest]
#[tokio::test]
async fn temporal_linked_values_stay_typed_under_database_display_settings(
    #[future] pool: DatabaseContext,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        columns: vec![column("day", "date"), column("moment", "instant(6)")], ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        columns: vec![
            column("target", "link(targets)"),
            linked_value("target_day", "target", "day"),
            linked_value("target_moment", "target", "moment"),
        ],
        ..Default::default()
    }).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let target = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "targets".into(),
        data: HashMap::from([
            ("day".into(), crate::common::temporal_cell("2024-02-29")),
            ("moment".into(), crate::common::temporal_cell("2026-03-29T01:30:00.123456")),
        ]),
    }, &indexer).await.unwrap();
    let owner = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "owners".into(),
        data: HashMap::from([("target".into(), row_id(target.inserted_id))]),
    }, &indexer).await.unwrap();

    let owner_table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas schema ON schema.id = definition.schema_id
         WHERE schema.name = $1 AND definition.table_name = 'owners'",
    ).bind(&profile).fetch_one(&*pool).await.unwrap();
    let day_column = resolve_db_column_name(&pool, &profile, "owners", "target_day").await;
    let moment_column = resolve_db_column_name(&pool, &profile, "owners", "target_moment").await;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL DateStyle TO 'SQL, DMY'").execute(&mut *tx).await.unwrap();
    sqlx::query("SET LOCAL TIME ZONE 'Pacific/Honolulu'").execute(&mut *tx).await.unwrap();
    let source = server::catalog::shared::table_source::load(&mut *tx, owner_table_id).await.unwrap().read_sql();
    let (day, moment): (jiff_sqlx::Date, jiff_sqlx::Timestamp) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"{day_column}\", \"{moment_column}\" FROM {source} owner WHERE id = $1"
    ))).bind(owner.inserted_id).fetch_one(&mut *tx).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(day.to_jiff(), "2024-02-29".parse::<jiff::civil::Date>().unwrap());
    let stored: jiff_sqlx::Timestamp = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT \"{}\" FROM \"{profile}\".\"targets\" WHERE id = $1",
        resolve_db_column_name(&pool, &profile, "targets", "moment").await,
    ))).bind(target.inserted_id).fetch_one(&*pool).await.unwrap();
    assert_eq!(moment.to_jiff(), stored.to_jiff());

    let read_target = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "targets".into(), id: target.inserted_id,
    }).await.unwrap();
    let read = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile, table_name: "owners".into(), id: owner.inserted_id,
    }).await.unwrap();
    assert_eq!(read.data["target_day"], "2024-02-29");
    assert_eq!(read.data["target_moment"], read_target.data["moment"]);
}

#[rstest]
#[tokio::test]
async fn linked_values_create_no_database_views_or_functions(#[future] pool: DatabaseContext) {
    use common::proto::kompress::table_definition::{DeleteTableRequest, GetTableDeletionPlanRequest, PutTableDefinitionRequest};
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    for (table, columns) in [
        ("targets", vec![column("name", "text")]),
        ("owners", vec![column("target", "link(targets)"), linked_value("name", "target", "name")]),
    ] {
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: table.into(), columns,
            ..Default::default()
        }).await.unwrap();
        assert_no_link_objects(&pool, &profile).await;
    }
    for (table, renamed) in [("targets", "renamed_targets"), ("owners", "renamed_owners")] {
        let revision = sqlx::query_scalar::<_, i64>(
            "SELECT definition.row_revision FROM table_definitions definition JOIN schemas owner ON owner.id = definition.schema_id
             WHERE owner.name = $1 AND definition.table_name = $2",
        ).bind(&profile).bind(table).fetch_one(&pool).await.unwrap();
        server::table_definition::put_table_definition(&pool, PutTableDefinitionRequest {
            profile_name: profile.clone(), table_name: table.into(), new_table_name: renamed.into(),
            expected_row_version: revision, ..Default::default()
        }).await.unwrap();
        let source = server::catalog::shared::schema_qualifier::qualify_table_name_for_data(&pool, &profile, renamed).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("SELECT * FROM {source} owner LIMIT 0"))).fetch_all(&pool).await.unwrap();
        assert_no_link_objects(&pool, &profile).await;
    }
    for table in ["renamed_owners", "renamed_targets"] {
        let plan = server::table_definition::get_table_deletion_plan(&pool, GetTableDeletionPlanRequest {
            profile_name: profile.clone(), table_name: table.into(),
        }).await.unwrap();
        server::table_definition::delete_table(&pool, DeleteTableRequest {
            profile_name: profile.clone(), table_name: table.into(), expected_table_revision: plan.table_revision,
        }, false).await.unwrap();
        assert_no_link_objects(&pool, &profile).await;
    }
}

async fn assert_no_link_objects(pool: &DatabaseContext, profile: &str) {
    let absent: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM pg_class relation JOIN pg_namespace schema ON schema.oid = relation.relnamespace
                            WHERE schema.nspname = $1 AND starts_with(relation.relname, '__linked_values_'))
            AND NOT EXISTS (SELECT 1 FROM pg_proc routine JOIN pg_namespace schema ON schema.oid = routine.pronamespace
                            WHERE schema.nspname = $1 AND starts_with(routine.proname, '__linked_values_'))",
    ).bind(profile).fetch_one(pool).await.unwrap();
    assert!(absent, "linked values must only exist in query-time sources");
}

#[rstest]
#[case(LinkMode::Lookup, false)]
#[case(LinkMode::Copied, false)]
#[case(LinkMode::Lookup, true)]
#[case(LinkMode::Copied, true)]
#[tokio::test]
async fn linked_row_money_keeps_its_currency_at_the_selected_version(
    #[future] pool: DatabaseContext,
    #[case] mode: LinkMode,
    #[case] source_currency: bool,
) {
    use common::proto::kompress::table_definition::{GeneratedColumnAlias, RowCurrencyDefinition};
    use common::proto::kompress::tables_data::{GetTableDataByPositionRequest, RowNavigationMode};
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let mut accounts = Vec::new();
    if source_currency {
        let mut amount = column("amount", "money");
        amount.row_currency = Some(RowCurrencyDefinition {
            fill: common::proto::kompress::common::CurrencyFill::Manual as i32, ..Default::default()
        });
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: "currencies".into(), columns: vec![amount],
            ..Default::default()
        }).await.unwrap();
        for currency in ["USD", "EUR"] {
            accounts.push(post_table_data(&pool, PostTableDataRequest {
                profile_name: profile.clone(), table_name: "currencies".into(),
                data: HashMap::from([("currency".into(), text(currency))]),
            }, &indexer).await.unwrap().inserted_id);
        }
    }
    let mut price = column("price", "money");
    price.row_currency = Some(if source_currency {
        RowCurrencyDefinition {
            column: "denomination".into(), fill: common::proto::kompress::common::CurrencyFill::LockedToSource as i32,
            source_link_column: "account".into(), source_column: "currency".into(),
        }
    } else { RowCurrencyDefinition {
        column: "denomination".into(), fill: common::proto::kompress::common::CurrencyFill::Manual as i32,
        ..Default::default()
    } });
    let mut product_columns = vec![price];
    if source_currency { product_columns.push(column("account", "link(currencies)")); }
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "products".into(),
        // A currency locked to its source is read through the link, so it has no column to show.
        columns: product_columns,
        row_display_columns: if source_currency { vec!["price".into()] } else { vec!["price".into(), "denomination".into()] },
        ..Default::default()
    }).await.unwrap();
    let mut product_link = column("product", "link(products)");
    product_link.link_mode = mode as i32;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "prices".into(),
        columns: vec![product_link, linked_value_as("amount", "product", "price", mode), column("note", "text")],
        generated_aliases: vec![GeneratedColumnAlias {
            generated_name: "amount_currency".into(), alias: "price currency".into(),
        }],
        row_display_columns: vec!["amount".into(), "price currency".into()],
        ..Default::default()
    }).await.unwrap();
    let product = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "products".into(),
        data: HashMap::from([
            ("price".into(), crate::common::money_cell("10.5", "USD")),
            if source_currency { ("account".into(), row_id(accounts[0])) }
            else { ("denomination".into(), text("USD")) },
        ]),
    }, &indexer).await.unwrap();
    let owner = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "prices".into(),
        data: HashMap::from([("product".into(), row_id(product.inserted_id))]),
    }, &indexer).await.unwrap();
    for changed in [false, true] {
        if changed {
            let archived = save_row_version(&pool, SaveRowVersionRequest {
                profile_name: profile.clone(), table_name: "products".into(), id: product.inserted_id,
                expected_revision: product.row_revision,
            }, uuid::Uuid::nil()).await.unwrap();
            put_table_data(&pool, PutTableDataRequest {
                profile_name: profile.clone(), table_name: "products".into(), id: product.inserted_id,
                expected_revision: archived.row_revision,
                data: HashMap::from([
                    ("price".into(), crate::common::money_cell("20.5", "EUR")),
                    if source_currency { ("account".into(), row_id(accounts[1])) }
                    else { ("denomination".into(), text("EUR")) },
                ]),
            }, &indexer).await.unwrap();
        }
        let (amount, currency) = if changed && mode == LinkMode::Lookup { ("20.50", "EUR") }
            else { ("10.50", "USD") };
        let record = get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.clone(), table_name: "prices".into(), id: owner.inserted_id,
        }).await.unwrap();
        let position = server::tables_data::get_table_data_by_position(&pool, GetTableDataByPositionRequest {
            profile_name: profile.clone(), table_name: "prices".into(), position: 1,
            record_id: 0, navigation_mode: RowNavigationMode::Position as i32,
        }).await.unwrap();
        for read in [record, position] {
            assert_eq!(read.data["amount"], amount);
            assert_eq!(read.data["price currency"], currency);
            assert_eq!(read.row_display_values, vec![amount, currency]);
            let target = read.resolved_links["product"].saved.as_ref().unwrap();
            assert_eq!(target.data["price"], amount);
            assert_eq!(target.data["denomination"], currency);
            let shown = if source_currency { vec![amount] } else { vec![amount, currency] };
            assert_eq!(target.row_display_values, shown);
        }
    }
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile, table_name: "prices".into(), id: owner.inserted_id,
        expected_revision: owner.row_revision,
        data: HashMap::from([("note".into(), text("Updated owner"))]),
    }, &indexer).await.unwrap();
}

#[rstest]
#[tokio::test]
async fn lookup_ledger_follows_postings_while_copied_paths_keep_their_own_movements(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let mut stock = column("stock", "numeric");
    stock.quantity_ledger = true;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "products".into(), columns: vec![column("name", "text"), stock],
        ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "balances".into(),
        columns: vec![column("product", "link(products)"), linked_value("balance", "product", "stock")],
        ..Default::default()
    }).await.unwrap();
    for (name, target, source) in [("direct_copy", "products", "stock"), ("nested_copy", "balances", "balance")] {
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: name.into(),
            columns: vec![copied_link("target", &format!("link({target})")), linked_value_as("value", "target", source, LinkMode::Copied)],
            ..Default::default()
        }).await.unwrap();
    }
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "delivery".into(),
        columns: vec![column("product", "link(products)"), column("quantity", "numeric"), column("processed", "numeric")],
        ..Default::default()
    }).await.unwrap();
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner();
    let delivery = details.tables.iter().find(|table| table.name == "delivery").unwrap();
    server::table_script::post_table_script(&pool, common::proto::kompress::table_script::PostTableScriptRequest {
        table_definition_id: delivery.id, target_column: "processed".into(),
        script: r#"(quantity-add "product" "stock" (steel_get_column "quantity"))"#.into(),
        description: String::new(),
        enforcement: Default::default(),
        display_equation: String::new(),
    }).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let product = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "products".into(), data: HashMap::from([("name".into(), text("Bolt"))]),
    }, &indexer).await.unwrap();
    let balance = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "balances".into(),
        data: HashMap::from([("product".into(), row_id(product.inserted_id))]),
    }, &indexer).await.unwrap();
    let mut copies = Vec::new();
    for amount in ["3", "7"] {
        post_table_data(&pool, PostTableDataRequest {
            profile_name: profile.clone(), table_name: "delivery".into(),
            data: HashMap::from([
                ("product".into(), row_id(product.inserted_id)),
                ("quantity".into(), crate::common::decimal_cell(amount)),
                ("processed".into(), crate::common::decimal_cell(amount)),
            ]),
        }, &indexer).await.unwrap();
        let target = get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.clone(), table_name: "products".into(), id: product.inserted_id,
        }).await.unwrap();
        let linked = get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.clone(), table_name: "balances".into(), id: balance.inserted_id,
        }).await.unwrap();
        assert_eq!(linked.data["balance"], target.data["stock"]);
        assert_eq!(target.row_version, 1);
        assert_eq!(linked.data["balance"].parse::<f64>().unwrap(), if amount == "3" { 3.0 } else { 10.0 });
        for (table, id, field) in [
            ("direct_copy", product.inserted_id, "stock"),
            ("nested_copy", balance.inserted_id, "balance"),
        ] {
            let copy = post_table_data(&pool, PostTableDataRequest {
                profile_name: profile.clone(), table_name: table.into(),
                data: HashMap::from([("target".into(), row_id(id))]),
            }, &indexer).await.unwrap();
            copies.push((table, copy.inserted_id, field, target.data["stock"].clone()));
        }
    }
    for (table, id, field, amount) in copies {
        let copy = get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.clone(), table_name: table.into(), id,
        }).await.unwrap();
        assert_eq!(copy.data["value"], amount);
        let saved = copy.resolved_links["target"].saved.as_ref().unwrap();
        assert_eq!(saved.version, 1);
        assert_eq!(saved.data[field], amount);
    }
    let table = details.tables.iter().find(|table| table.name == "direct_copy").unwrap();
    let pointers: Vec<i64> = sqlx::query_scalar(
        "SELECT (movement.value #>> '{}')::bigint FROM table_row_link_positions p
         CROSS JOIN LATERAL jsonb_each(p.positions) link
         CROSS JOIN LATERAL jsonb_each(link.value -> 'ledger_entry_ids') movement
         WHERE p.table_definition_id = $1 ORDER BY p.row_id",
    ).bind(table.id).fetch_all(&*pool).await.unwrap();
    assert_eq!(pointers.len(), 2);
    assert!(pointers[1] > pointers[0]);
}

#[rstest]
#[case("numeric", true, 0)]
#[case("money", true, 0)]
#[case("boolean", false, 1)]
#[case("enum_ledger(expected, received)", false, 0)]
#[tokio::test]
async fn ledger_kinds_allow_both_link_modes_and_refuse_unpinned_script_inputs(
    #[future] pool: DatabaseContext,
    #[case] field_type: &str,
    #[case] quantity_ledger: bool,
    #[case] boolean_ledger: i32,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let mut value = column("ledger_value", field_type);
    value.quantity_ledger = quantity_ledger;
    value.boolean_ledger = boolean_ledger;
    // The script below copies the ledger into `note`, which holds the same kind of value.
    let mut note = column("note", if field_type == "money" { "money" } else { "text" });
    if field_type == "money" { value.currency = "USD".into(); note.currency = "USD".into(); }
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "targets".into(), columns: vec![value, note],
        ..Default::default()
    }).await.unwrap();
    // A table's own ledger is read live, so its own scripts may use it.
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner();
    let targets = details.tables.iter().find(|table| table.name == "targets").unwrap();
    server::table_script::post_table_script(&pool, common::proto::kompress::table_script::PostTableScriptRequest {
        table_definition_id: targets.id, target_column: "note".into(),
        script: r#"(steel_get_column "ledger_value")"#.into(), description: String::new(),
        enforcement: Default::default(),
        display_equation: String::new(),
    }).await.unwrap();
    for mode in [LinkMode::Lookup, LinkMode::Copied] {
        let mut target = column("target", "link(targets)");
        target.link_mode = mode as i32;
        let definition = post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: if mode == LinkMode::Lookup { "lookup_owners" } else { "copied_owners" }.into(),
            columns: vec![target, linked_value_as("value", "target", "ledger_value", mode),
                if field_type == "money" {
                    ColumnDefinition { currency: "USD".into(), ..column("result", "money") }
                } else {
                    column("result", "text")
                }],
            ..Default::default()
        }).await;
        definition.unwrap();
        let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: profile.clone(),
        })).await.unwrap().into_inner();
        let name = if mode == LinkMode::Lookup { "lookup_owners" } else { "copied_owners" };
        let owner = details.tables.iter().find(|table| table.name == name).unwrap();
        for (direct, script) in [(true, r#"(steel_get_column "target" "ledger_value")"#), (false, r#"(steel_get_column "value")"#)] {
            let result = server::table_script::post_table_script(&pool, common::proto::kompress::table_script::PostTableScriptRequest {
                table_definition_id: owner.id, target_column: "result".into(), script: script.into(),
                description: String::new(),
                enforcement: Default::default(),
                display_equation: String::new(),
            }).await;
            if direct {
                assert_eq!(result.unwrap_err().metadata().get("kompress-message-key").unwrap(), "server-copied-ledger-column");
            } else if mode == LinkMode::Lookup {
                assert_eq!(result.unwrap_err().metadata().get("kompress-message-key").unwrap(), "server-input-requires-copied");
            } else {
                result.unwrap();
            }
        }
    }
}

#[rstest]
#[case::label_only("")]
#[case::unrelated_linked_value("street")]
#[case::linked_value_through_the_chain("country_name")]
#[tokio::test]
async fn copied_links_preserve_labels_and_values_across_lookup_chains(
    #[future] pool: DatabaseContext,
    #[case] invoice_value: &str,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let table = |name: &str, columns: Vec<ColumnDefinition>, display: &str| PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: name.into(), columns,
        row_display_columns: vec![display.into()], ..Default::default()
    };
    post_table_definition(&pool, table("countries", vec![column("name", "text")], "name")).await.unwrap();
    // The address shows its country in its label and reads its name live.
    post_table_definition(&pool, table("addresses", vec![
        column("country", "link(countries)"), column("street", "text"), column("note", "text"),
        linked_value("country_name", "country", "name"),
    ], "country")).await.unwrap();
    let mut invoice_columns = vec![copied_link("address", "link(addresses)")];
    if !invoice_value.is_empty() {
        invoice_columns.push(linked_value_as("shown_value", "address", invoice_value, LinkMode::Copied));
    }
    post_table_definition(&pool, table("invoices", invoice_columns, "address")).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let insert = |name: &str, data: HashMap<String, Value>| PostTableDataRequest {
        profile_name: profile.clone(), table_name: name.into(), data,
    };
    let country = post_table_data(&pool, insert("countries", HashMap::from([("name".into(), text("Oldland"))])), &indexer).await.unwrap();
    let address = post_table_data(&pool, insert("addresses", HashMap::from([
        ("country".into(), row_id(country.inserted_id)), ("street".into(), text("Main")),
    ])), &indexer).await.unwrap();
    // Advance the country while the address still carries version 1 in
    // its physical link. The invoice must capture the live version 2.
    let saved_country = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "countries".into(), id: country.inserted_id,
        expected_revision: country.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    let put = |name: &str, id: i64, revision: i64, column: &str, value: &str| PutTableDataRequest {
        profile_name: profile.clone(), table_name: name.into(), id, expected_revision: revision,
        data: HashMap::from([(column.into(), text(value))]),
    };

    let updated = put_table_data(&pool, put("countries", country.inserted_id, saved_country.row_revision, "name", "Midland"), &indexer)
        .await.unwrap();
    let invoice = post_table_data(&pool, insert("invoices", HashMap::from([("address".into(), row_id(address.inserted_id))])), &indexer).await.unwrap();
    put_table_data(&pool, put("addresses", address.inserted_id, address.row_revision, "note", "Back door"), &indexer)
        .await.unwrap();
    put_table_data(&pool, put("countries", country.inserted_id, updated.row_revision, "name", "Newland"), &indexer)
        .await.unwrap();
    let saved = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: invoice.inserted_id,
    }).await.unwrap();
    assert_eq!(saved.row_display_values, ["Midland"]);
    assert_eq!(saved.resolved_links["address"].saved.as_ref().unwrap().data["country_name"], "Midland");
    let historical_country = server::tables_data::get_table_data_version_for_timezone(
        &pool, common::proto::kompress::tables_data::GetTableDataVersionRequest {
            profile_name: profile.clone(), table_name: "countries".into(), id: country.inserted_id, version: 2,
        }, "UTC",
    ).await.unwrap();
    assert_eq!(historical_country.data["name"], "Midland");
    if invoice_value == "country_name" {
        assert_eq!(saved.data["shown_value"], "Midland");
    }
}

#[rstest]
#[tokio::test]
async fn a_historical_order_keeps_its_price_after_the_live_order_switches_product(
    #[future] pool: DatabaseContext,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "products".into(),
        columns: vec![column("price", "text")], ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        columns: vec![
            copied_link("product", "link(products)"),
            linked_value_as("price", "product", "price", LinkMode::Copied),
        ], ..Default::default()
    }).await.unwrap();
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(32);
    let insert = |table: &str, name: &str, value: Value| PostTableDataRequest {
        profile_name: profile.clone(), table_name: table.into(), data: HashMap::from([(name.into(), value)]),
    };
    let chair = post_table_data(&pool, insert("products", "price", text("150")), &indexer).await.unwrap();
    let desk = post_table_data(&pool, insert("products", "price", text("200")), &indexer).await.unwrap();
    let order = post_table_data(&pool, insert("orders", "product", row_id(chair.inserted_id)), &indexer).await.unwrap();
    let saved = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        id: order.inserted_id, expected_revision: order.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    reviewed_link_update(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        id: order.inserted_id, expected_revision: saved.row_revision,
        data: HashMap::from([("product".into(), row_id(desk.inserted_id))]),
    }, &indexer).await.unwrap();

    // Only the saved order still names the chair.
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "products".into(),
        id: chair.inserted_id, expected_revision: chair.row_revision,
        data: HashMap::from([("price".into(), text("300"))]),
    }, &indexer).await.unwrap();
    let old = server::tables_data::get_table_data_version_for_timezone(
        &pool, common::proto::kompress::tables_data::GetTableDataVersionRequest {
            profile_name: profile.clone(), table_name: "orders".into(),
            id: order.inserted_id, version: saved.saved_version,
        }, "UTC",
    ).await.unwrap();
    let current = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(), id: order.inserted_id,
    }).await.unwrap();
    assert_eq!(old.data["price"], "150");
    assert_eq!(old.resolved_links["product"].newer.as_ref().unwrap().data["price"], "300");
    assert_eq!(current.data["price"], "200");
}

#[rstest]
#[tokio::test]
async fn copied_linked_value_reads_the_saved_version_through_a_lookup_link(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "cards".into(),
        columns: vec![column("name", "text"), column("price", "text")],
        row_display_columns: vec!["name".into()], ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "items".into(),
        columns: vec![
            column("card", "link(cards)"), linked_value("card_name", "card", "name"),
            linked_value_as("pinned_price", "card", "price", LinkMode::Copied),
            column("result", "text"),
        ],
        ..Default::default()
    }).await.unwrap();
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner();
    let items = details.tables.iter().find(|table| table.name == "items").unwrap();
    let mode = |name: &str| items.columns.iter().find(|column| column.name == name).unwrap()
        .linked_value.as_ref().unwrap().mode;
    assert_eq!(mode("card_name"), LinkMode::Lookup as i32);
    assert_eq!(mode("pinned_price"), LinkMode::Copied as i32);

    // A COPIED link pins everything read through it, so a LOOKUP value there is refused.
    let error = post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "copied_items".into(),
        columns: vec![copied_link("card", "link(cards)"), linked_value("card_name", "card", "name")],
        ..Default::default()
    }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-copied-link-lookup-value");

    // Only the pinned value may feed a script.
    let script = |input: &str| server::table_script::post_table_script(&pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: items.id, target_column: "result".into(),
            script: format!(r#"(steel_get_column "{input}")"#), description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        });
    let error = script("card_name").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("COPIED"));
    script("pinned_price").await.unwrap();

    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    let card = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "cards".into(),
        data: HashMap::from([("name".into(), text("Old name")), ("price".into(), text("10"))]),
    }, &indexer).await.unwrap();
    let item = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "items".into(),
        data: HashMap::from([("card".into(), row_id(card.inserted_id)), ("result".into(), text("10"))]),
    }, &indexer).await.unwrap();
    let put = |revision: i64, column: &str, value: &str| PutTableDataRequest {
        profile_name: profile.clone(), table_name: "cards".into(), id: card.inserted_id,
        expected_revision: revision, data: HashMap::from([(column.into(), text(value))]),
    };

    let renamed = put_table_data(&pool, put(card.row_revision, "name", "New name"), &indexer).await.unwrap();
    let repriced = put_table_data(&pool, put(renamed.row_revision, "price", "20"), &indexer).await.unwrap();
    put_table_data(&pool, put(repriced.row_revision, "name", "Newest name"), &indexer).await.unwrap();
    let item = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "items".into(), id: item.inserted_id,
    }).await.unwrap();
    assert_eq!(item.data["card_name"], "Newest name");
    assert_eq!(item.data["pinned_price"], "10");
}

/// What a row stores for an overridable value, `None` when it reads the copy.
async fn stored_override(pool: &DatabaseContext, profile: &str, physical: &str, id: i64) -> Option<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT \"{physical}\"::TEXT FROM \"{profile}\".lines WHERE id = $1")))
        .bind(id).fetch_one(&**pool).await.unwrap()
}

fn overridable_value(name: &str, link: &str, source: &str) -> ColumnDefinition {
    let mut column = linked_value_as(name, link, source, LinkMode::Copied);
    column.linked_value.as_mut().unwrap().overridable = true;
    column
}

#[rstest]
#[tokio::test]
async fn only_a_copied_linked_value_can_be_overridable(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "cards".into(),
        columns: vec![column("name", "text"), column("price", "numeric")],
        row_display_columns: vec!["name".into()], ..Default::default()
    }).await.unwrap();
    let mut lookup = linked_value_as("price", "card", "price", LinkMode::Lookup);
    lookup.linked_value.as_mut().unwrap().overridable = true;
    let error = post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "lines".into(),
        columns: vec![column("card", "link(cards)"), lookup], ..Default::default()
    }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[rstest]
#[tokio::test]
async fn an_overridable_copied_value_keeps_its_override_when_its_link_moves(
    #[future] pool: DatabaseContext,
) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(100);
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "cards".into(),
        columns: vec![column("name", "text"), column("price", "numeric")],
        row_display_columns: vec!["name".into()], ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "lines".into(),
        columns: vec![
            copied_link("card", "link(cards)"),
            overridable_value("price", "card", "price"),
            column("total", "numeric"),
        ],
        row_display_columns: vec!["card".into()], ..Default::default()
    }).await.unwrap();

    // The override is a nullable column of its own, which forms may edit.
    let price_physical = resolve_db_column_name(&pool, &profile, "lines", "price").await;
    let stored: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = $1 AND table_name = 'lines' AND column_name = $2)",
    ).bind(&profile).bind(&price_physical).fetch_one(&*pool).await.unwrap();
    assert!(stored);
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner();
    let lines = details.tables.iter().find(|table| table.name == "lines").unwrap();
    let price = lines.columns.iter().find(|column| column.name == "price").unwrap();
    assert!(price.linked_value.as_ref().unwrap().overridable);
    assert!(!lines.column_behaviors["price"].read_only);
    server::table_script::post_table_script(
        &pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: lines.id,
            target_column: "total".into(),
            script: r#"(decimal-mul (steel_get_column "price") (decimal "2"))"#.into(),
            description: "Doubles the price".into(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    ).await.unwrap();

    let insert = |table: &str, data: HashMap<String, Value>| PostTableDataRequest {
        profile_name: profile.clone(), table_name: table.into(), data,
    };
    let load = |id: i64| GetTableDataRequest {
        profile_name: profile.clone(), table_name: "lines".into(), id,
    };
    let card = post_table_data(&pool, insert("cards", HashMap::from([
        ("name".into(), text("A")), ("price".into(), crate::common::decimal_cell("10")),
    ])), &indexer).await.unwrap();
    let other_card = post_table_data(&pool, insert("cards", HashMap::from([
        ("name".into(), text("B")), ("price".into(), crate::common::decimal_cell("7")),
    ])), &indexer).await.unwrap();

    // Left out, or written as the copy itself, the value reads the copy.
    let copied = post_table_data(&pool, insert("lines", HashMap::from([
        ("card".into(), row_id(card.inserted_id)),
    ])), &indexer).await.unwrap();
    let matching = post_table_data(&pool, insert("lines", HashMap::from([
        ("card".into(), row_id(card.inserted_id)), ("price".into(), crate::common::decimal_cell("10")),
    ])), &indexer).await.unwrap();
    for line in [&copied, &matching] {
        assert!(line.script_overrides.is_empty());
        assert_eq!(stored_override(&pool, &profile, &price_physical, line.inserted_id).await, None);
        let loaded = get_table_data(&pool, load(line.inserted_id)).await.unwrap();
        assert_eq!(loaded.data["price"], "10");
        assert_eq!(loaded.data["total"], "20");
    }

    // An override is stored, warned about and read by the script.
    let overridden = post_table_data(&pool, insert("lines", HashMap::from([
        ("card".into(), row_id(card.inserted_id)), ("price".into(), crate::common::decimal_cell("23")),
    ])), &indexer).await.unwrap();
    assert_eq!(stored_override(&pool, &profile, &price_physical, overridden.inserted_id).await.as_deref(), Some("23"));
    let warning = |warnings: &[common::proto::kompress::tables_data::ScriptOverrideWarning], expected: &str| {
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].column, "price");
        assert_eq!(warnings[0].expected_value, expected);
        assert_eq!(warnings[0].actual_value, "23");
        assert!(warnings[0].overridden_at.is_empty());
        assert_eq!(warnings[0].source(), common::proto::kompress::tables_data::OverrideSource::CopiedLinkedValue);
    };
    warning(&overridden.script_overrides, "10");
    let loaded = get_table_data(&pool, load(overridden.inserted_id)).await.unwrap();
    assert_eq!(loaded.data["price"], "23");
    assert_eq!(loaded.data["total"], "46");
    warning(&loaded.script_overrides, "10");

    // Editing the source leaves both the copies and the override alone.
    let archived = save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "cards".into(), id: card.inserted_id,
        expected_revision: card.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "cards".into(), id: card.inserted_id,
        expected_revision: archived.row_revision,
        data: HashMap::from([("price".into(), crate::common::decimal_cell("12"))]),
    }, &indexer).await.unwrap();
    assert_eq!(get_table_data(&pool, load(copied.inserted_id)).await.unwrap().data["price"], "10");
    let loaded = get_table_data(&pool, load(overridden.inserted_id)).await.unwrap();
    assert_eq!(loaded.data["price"], "23");
    warning(&loaded.script_overrides, "10");

    // Accepting a newer version of the same row keeps the override and
    // updates what it departs from; an unoverridden value takes the new copy.
    let accepted = reviewed_link_update(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id,
        expected_revision: overridden.row_revision,
        data: HashMap::from([("card".into(), selection(card.inserted_id, 2))]),
    }, &indexer).await.unwrap();
    warning(&accepted.script_overrides, "12");
    let loaded = get_table_data(&pool, load(overridden.inserted_id)).await.unwrap();
    assert_eq!(loaded.data["price"], "23");
    assert_eq!(loaded.data["total"], "46");
    reviewed_link_update(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "lines".into(), id: copied.inserted_id,
        expected_revision: copied.row_revision,
        data: HashMap::from([("card".into(), selection(card.inserted_id, 2))]),
    }, &indexer).await.unwrap();
    let loaded = get_table_data(&pool, load(copied.inserted_id)).await.unwrap();
    assert_eq!(loaded.data["price"], "12");
    assert_eq!(loaded.data["total"], "24");
    assert!(loaded.script_overrides.is_empty());
    assert_eq!(stored_override(&pool, &profile, &price_physical, copied.inserted_id).await, None);

    // Each override is kept in the row's saved versions.
    let mut revision = accepted.row_revision;
    for price in ["5", "0"] {
        let updated = put_table_data(&pool, PutTableDataRequest {
            profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id,
            expected_revision: revision,
            data: HashMap::from([("price".into(), crate::common::decimal_cell(price))]),
        }, &indexer).await.unwrap();
        revision = save_row_version(&pool, SaveRowVersionRequest {
            profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id,
            expected_revision: updated.row_revision,
        }, uuid::Uuid::nil()).await.unwrap().row_revision;
    }
    let updated = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id,
        expected_revision: revision,
        data: HashMap::from([("price".into(), crate::common::decimal_cell("23"))]),
    }, &indexer).await.unwrap();
    warning(&updated.script_overrides, "12");
    let history = sqlx::query_scalar::<_, Option<String>>(
        "SELECT snapshot->>$2 FROM table_row_versions WHERE table_definition_id = $1 AND source_row_id = $3 ORDER BY version_number",
    ).bind(lines.id).bind(&price_physical).bind(overridden.inserted_id).fetch_all(&*pool).await.unwrap();
    assert_eq!(history, vec![Some("5".to_string()), Some("0".to_string())]);
    for (version, price) in [(1, "5"), (2, "0")] {
        let saved = server::tables_data::get_table_data_version_for_timezone(
            &pool,
            common::proto::kompress::tables_data::GetTableDataVersionRequest {
                profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id, version,
            },
            "UTC",
        ).await.unwrap();
        assert_eq!(saved.data["price"], price);
    }
    let loaded = get_table_data(&pool, load(overridden.inserted_id)).await.unwrap();
    assert_eq!(loaded.data["price"], "23");
    assert_eq!(loaded.data["total"], "46");

    // Writing the value empty resets it to the copy.
    let reset = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id,
        expected_revision: updated.row_revision,
        data: HashMap::from([(
            "price".into(),
            Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) },
        )]),
    }, &indexer).await.unwrap();
    assert!(reset.script_overrides.is_empty());
    assert_eq!(stored_override(&pool, &profile, &price_physical, overridden.inserted_id).await, None);
    let loaded = get_table_data(&pool, load(overridden.inserted_id)).await.unwrap();
    assert_eq!(loaded.data["price"], "12");
    assert_eq!(loaded.data["total"], "24");

    // A change of linked row refreshes the underlying copy and keeps the negotiated price.
    let overridden_again = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id,
        expected_revision: reset.row_revision,
        data: HashMap::from([("price".into(), crate::common::decimal_cell("30"))]),
    }, &indexer).await.unwrap();
    assert_eq!(stored_override(&pool, &profile, &price_physical, overridden.inserted_id).await.as_deref(), Some("30"));
    let moved = reviewed_link_update(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "lines".into(), id: overridden.inserted_id,
        expected_revision: overridden_again.row_revision,
        data: HashMap::from([("card".into(), row_id(other_card.inserted_id))]),
    }, &indexer).await.unwrap();
    assert_eq!(moved.script_overrides.len(), 1);
    assert_eq!(moved.script_overrides[0].expected_value, "7");
    assert_eq!(stored_override(&pool, &profile, &price_physical, overridden.inserted_id).await.as_deref(), Some("30"));
    let loaded = get_table_data(&pool, load(overridden.inserted_id)).await.unwrap();
    assert_eq!(loaded.data["price"], "30");
    assert_eq!(loaded.data["total"], "60");
}

#[rstest]
#[tokio::test]
async fn an_overridable_linked_value_survives_a_blueprint_round_trip(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let target = crate::common::unique_profile_name();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "cards".into(),
        columns: vec![column("name", "text"), column("price", "numeric")],
        row_display_columns: vec!["name".into()], ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "lines".into(),
        columns: vec![copied_link("card", "link(cards)"), overridable_value("price", "card", "price")],
        row_display_columns: vec!["card".into()], ..Default::default()
    }).await.unwrap();
    let blueprint_json = server::table_definition::export_profile_blueprint(
        &pool,
        common::proto::kompress::table_definition::ExportProfileBlueprintRequest {
            profile_name: profile.clone(), table_names: Vec::new(),
        },
    ).await.unwrap().blueprint_json;
    let blueprint: serde_json::Value = serde_json::from_str(&blueprint_json).unwrap();
    let lines = blueprint["tables"].as_array().unwrap().iter()
        .find(|table| table["name"] == "lines").unwrap();
    let price = lines["columns"].as_array().unwrap().iter()
        .find(|column| column["name"] == "price").unwrap();
    assert_eq!(price["linked_value"]["overridable"], true);

    let actor: uuid::Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&*pool).await.unwrap();
    let plan = server::table_definition::plan_profile_blueprint_import(
        &pool,
        common::proto::kompress::table_definition::PlanProfileBlueprintImportRequest {
            target_profile_name: target.clone(), blueprint_json: blueprint_json.clone(),
            keep_existing_tables: Vec::new(),
        },
    ).await.unwrap();
    assert!(plan.can_import, "preflight conflicts: {:?}", plan.actions);
    server::table_definition::import_profile_blueprint(
        &pool,
        common::proto::kompress::table_definition::ImportProfileBlueprintRequest {
            target_profile_name: target.clone(), blueprint_json,
            expected_plan_sha256: plan.plan_sha256, keep_existing_tables: Vec::new(),
        },
        actor,
    ).await.unwrap();
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: target.clone(),
    })).await.unwrap().into_inner();
    let lines = details.tables.iter().find(|table| table.name == "lines").unwrap();
    let price = lines.columns.iter().find(|column| column.name == "price").unwrap();
    let linked = price.linked_value.as_ref().unwrap();
    assert!(linked.overridable);
    assert_eq!(linked.mode, LinkMode::Copied as i32);
    let physical = resolve_db_column_name(&pool, &target, "lines", "price").await;
    let stored: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = $1 AND table_name = 'lines' AND column_name = $2)",
    ).bind(&target).bind(&physical).fetch_one(&*pool).await.unwrap();
    assert!(stored);
}
