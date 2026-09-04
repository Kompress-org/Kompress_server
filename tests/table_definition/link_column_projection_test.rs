use crate::common::{resolve_db_column_name, setup_test_db, test_profile_name};
use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, GetProfileDetailsRequest, LinkedValueDefinition,
    MoneyRounding, PostTableDefinitionRequest, SetColumnRequiredRequest,
};
use common::proto::komp_ac::tables_data::{
    ArchiveTableDataRequest, GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
    ResolvedTableLinkStatus,
};
use prost_types::{Value, value::Kind};
use rstest::{fixture, rstest};
use server::search::IndexCommand;
use server::table_definition::{add_table_columns, get_profile_details, post_table_definition, set_column_required};
use server::tables_data::{
    archive_table_data, get_table_data, post_table_data, put_table_data,
    put_table_data_confirmed_for_timezone,
};
use sqlx::PgPool;
use std::collections::HashMap;
use tokio::sync::mpsc;

#[fixture]
async fn pool() -> PgPool {
    setup_test_db().await
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
        required: false,
        linked_value: None,
    }
}

fn linked_value(name: &str, link: &str, source: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
        }),
        ..Default::default()
    }
}

fn row_id(id: i64) -> Value {
    Value { kind: Some(Kind::StringValue(id.to_string())) }
}

#[rstest]
#[tokio::test]
async fn link_projection_is_inferred_stored_and_read_only(#[future] pool: PgPool) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let mut credit_limit = column("credit_limit", "money");
    credit_limit.rounding = MoneyRounding::HalfUp.into();
    credit_limit.currency = "USD".into();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            table_name: "customers".into(),
            columns: vec![column("name", "text"), credit_limit],
            indexes: Vec::new(),
            profile_name: profile.clone(),
            row_display_columns: vec!["name".into()],
            accounting_currency: "EUR".into(),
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
    assert_eq!(loaded.data.get("customer_name").map(String::as_str), Some("Acme"));
    assert_eq!(
        loaded.data.get("customer_credit_limit").map(String::as_str),
        Some("123.45")
    );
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
                ("customer_name".into(), Value { kind: Some(Kind::StringValue("spoofed".into())) }),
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
    let profile = test_profile_name(&pool).await;
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(32);
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "warehouses".into(),
        columns: vec![column("name", "text"), column("address.v2", "text")],
        row_display_columns: vec!["name".into()],
        ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "orders".into(),
        columns: vec![
            column("primary.link", "link(warehouses)"),
            column("secondary.link", "link(warehouses)"),
            linked_value("primary_address", "primary.link", "address.v2"),
            linked_value("primary_name", "primary.link", "name"),
        ],
        ..Default::default()
    }).await.unwrap();
    let source = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: "warehouses".into(),
        data: HashMap::from([
            ("name".into(), text("Main")),
            ("address.v2".into(), text("Old address")),
        ]),
    }, &indexer).await.unwrap();
    let owner = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: "orders".into(),
        data: HashMap::from([
            ("primary.link".into(), row_id(source.inserted_id)),
            ("secondary.link".into(), row_id(source.inserted_id)),
        ]),
    }, &indexer).await.unwrap();

    let confirmed = put_table_data_confirmed_for_timezone(&pool, PutTableDataRequest {
        profile_name: profile.clone(),
        table_name: "warehouses".into(),
        id: source.inserted_id,
        expected_revision: source.row_revision,
        data: HashMap::from([("address.v2".into(), text("Must archive first"))]),
    }, &indexer, "UTC", None, vec![profile.clone()]).await.unwrap_err();
    assert_eq!(confirmed.code(), tonic::Code::FailedPrecondition);
    assert!(confirmed.message().contains("archive"));

    let archived = archive_table_data(&pool, ArchiveTableDataRequest {
        profile_name: profile.clone(),
        table_name: "warehouses".into(),
        id: source.inserted_id,
        expected_revision: source.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    let updated_source = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(),
        table_name: "warehouses".into(),
        id: source.inserted_id,
        expected_revision: archived.row_revision,
        data: HashMap::from([("address.v2".into(), text("New address"))]),
    }, &indexer).await.unwrap();
    let load = GetTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(), id: owner.inserted_id,
    };
    let saved = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(saved.data["primary_address"], "Old address");
    let primary = &saved.resolved_links["primary.link"];
    assert_eq!(primary.status, ResolvedTableLinkStatus::Superseded as i32);
    assert_eq!(primary.saved.as_ref().unwrap().data["address.v2"], "Old address");
    assert_eq!(primary.newer.as_ref().unwrap().data["address.v2"], "New address");

    add_table_columns(&pool, AddTableColumnsRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        columns: vec![
            linked_value("secondary_address", "secondary.link", "address.v2"),
            column("third.link", "link(warehouses)"),
            linked_value("third_address", "third.link", "address.v2"),
        ],
        ..Default::default()
    }).await.unwrap();
    let backfilled = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(backfilled.data["secondary_address"], "Old address");
    assert_eq!(backfilled.data["third_address"], "");
    let details = get_profile_details(&pool, crate::common::superadmin_request(
        GetProfileDetailsRequest { profile_name: profile.clone() },
    )).await.unwrap().into_inner();
    let orders = details.tables.iter().find(|table| table.name == "orders").unwrap();
    let definition = orders.columns.iter().find(|column| column.name == "secondary_address").unwrap();
    assert_eq!(definition.linked_value.as_ref().unwrap().link_column, "secondary.link");
    assert_eq!(definition.linked_value.as_ref().unwrap().source_column, "address.v2");
    assert!(orders.column_behaviors["secondary_address"].read_only);
    let required = set_column_required(&pool, SetColumnRequiredRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        column_id: orders.column_behaviors["secondary_address"].column_id,
        required: true, expected_row_version: orders.row_version,
    }).await.unwrap();
    assert!(required.required);
    assert!(orders.column_behaviors["secondary_address"].renameable);
    assert!(!orders.column_behaviors["secondary_address"].generated);
    let missing_required = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        data: HashMap::from([("primary.link".into(), row_id(source.inserted_id))]),
    }, &indexer).await.unwrap_err();
    assert_eq!(missing_required.code(), tonic::Code::InvalidArgument);
    let required_insert = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        data: HashMap::from([("secondary.link".into(), row_id(source.inserted_id))]),
    }, &indexer).await.unwrap();
    let clear_required = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(), id: required_insert.inserted_id,
        expected_revision: required_insert.row_revision,
        data: HashMap::from([("secondary.link".into(), Value { kind: Some(Kind::NullValue(0)) })]),
    }, &indexer).await.unwrap_err();
    assert_eq!(clear_required.code(), tonic::Code::InvalidArgument);

    let mut revision = backfilled.data["row_revision"].parse::<i64>().unwrap();
    let unchanged = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(), id: owner.inserted_id,
        expected_revision: revision,
        data: HashMap::from([("primary.link".into(), row_id(source.inserted_id))]),
    }, &indexer).await.unwrap();
    revision = unchanged.row_revision;
    assert_eq!(get_table_data(&pool, load.clone()).await.unwrap().data["primary_address"], "Old address");

    let archived_again = archive_table_data(&pool, ArchiveTableDataRequest {
        profile_name: profile.clone(), table_name: "warehouses".into(), id: source.inserted_id,
        expected_revision: updated_source.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "warehouses".into(), id: source.inserted_id,
        expected_revision: archived_again.row_revision,
        data: HashMap::from([
            ("address.v2".into(), text("Newest address")),
            ("name".into(), text("Renamed warehouse")),
        ]),
    }, &indexer).await.unwrap();
    let request = PutTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(), id: owner.inserted_id,
        expected_revision: revision,
        data: HashMap::from([("primary.link".into(), selection(source.inserted_id, 2))]),
    };
    assert_eq!(put_table_data(&pool, request.clone(), &indexer).await.unwrap_err().code(), tonic::Code::FailedPrecondition);
    let after_stale = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(after_stale.data["primary_address"], "Old address");
    assert_eq!(after_stale.resolved_links["primary.link"].newer.as_ref().unwrap().data["address.v2"], "Newest address");

    let accepted = put_table_data(&pool, PutTableDataRequest {
        data: HashMap::from([("primary.link".into(), selection(source.inserted_id, 3))]),
        ..request.clone()
    }, &indexer).await.unwrap();
    let refreshed = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(refreshed.data["primary_address"], "Newest address");
    assert_eq!(refreshed.data["primary_name"], "Renamed warehouse");
    assert_eq!(refreshed.data["secondary_address"], "Old address");
    assert_eq!(refreshed.resolved_links["primary.link"].saved.as_ref().unwrap().version, 3);
    assert_eq!(refreshed.resolved_links["secondary.link"].saved.as_ref().unwrap().version, 1);

    let spoofed = put_table_data(&pool, PutTableDataRequest {
        expected_revision: accepted.row_revision,
        data: HashMap::from([("primary_address".into(), text("spoofed"))]),
        ..request.clone()
    }, &indexer).await.unwrap_err();
    assert_eq!(spoofed.code(), tonic::Code::InvalidArgument);
    put_table_data(&pool, PutTableDataRequest {
        expected_revision: accepted.row_revision,
        data: HashMap::from([("primary.link".into(), Value { kind: Some(Kind::NullValue(0)) })]),
        ..request
    }, &indexer).await.unwrap();
    let cleared = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(cleared.data["primary_address"], "");
    assert_eq!(cleared.data["primary_name"], "");
    assert_eq!(cleared.data["secondary_address"], "Old address");

    let other = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "warehouses".into(),
        data: HashMap::from([
            ("name".into(), text("Other warehouse")),
            ("address.v2".into(), text("Other address")),
        ]),
    }, &indexer).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(), id: owner.inserted_id,
        expected_revision: cleared.data["row_revision"].parse().unwrap(),
        data: HashMap::from([("primary.link".into(), row_id(other.inserted_id))]),
    }, &indexer).await.unwrap();
    let switched = get_table_data(&pool, load).await.unwrap();
    assert_eq!(switched.data["primary_address"], "Other address");
    assert_eq!(switched.data["primary_name"], "Other warehouse");
    assert_eq!(switched.data["secondary_address"], "Old address");

    for (table, old, new) in [
        ("orders", "primary_address", "Warehouse address"),
        ("orders", "primary.link", "Warehouse FK.v2"),
        ("warehouses", "address.v2", "Street.v3"),
    ] {
        crate::common::set_single_column_alias(&pool, crate::common::SingleColumnAliasChange {
            profile_name: profile.clone(), table_name: table.into(),
            old_column_name: old.into(), new_column_name: new.into(),
        }).await.unwrap();
    }
    let renamed = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "orders".into(), id: owner.inserted_id,
    }).await.unwrap();
    assert_eq!(renamed.data["Warehouse address"], "Other address");
    assert!(!renamed.data.contains_key("primary_address"));
    assert_eq!(renamed.resolved_links["Warehouse FK.v2"].saved.as_ref().unwrap().data["Street.v3"], "Other address");
    let details = get_profile_details(&pool, crate::common::superadmin_request(
        GetProfileDetailsRequest { profile_name: profile.clone() },
    )).await.unwrap().into_inner();
    let orders = details.tables.iter().find(|table| table.name == "orders").unwrap();
    let linked = orders.columns.iter().find(|column| column.name == "Warehouse address").unwrap().linked_value.as_ref().unwrap();
    assert_eq!(linked.link_column, "Warehouse FK.v2");
    assert_eq!(linked.source_column, "Street.v3");
    assert!(orders.column_behaviors["Warehouse address"].renameable);
    let structure = server::table_structure::get_table_structure(&pool,
        common::proto::komp_ac::table_structure::GetTableStructureRequest {
            profile_name: profile.clone(), table_names: vec!["orders".into()],
        },
    ).await.unwrap();
    let structure_column = structure.table_structures["orders"].columns.iter().find(|column| column.name == "Warehouse address").unwrap();
    assert!(structure_column.read_only);
    assert!(structure_column.renameable);

    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "empty_orders".into(),
        columns: vec![column("warehouse", "link(warehouses)"), linked_value("address", "warehouse", "Street.v3")],
        ..Default::default()
    }).await.unwrap();
    let details = get_profile_details(&pool, crate::common::superadmin_request(
        GetProfileDetailsRequest { profile_name: profile.clone() },
    )).await.unwrap().into_inner();
    let empty = details.tables.iter().find(|table| table.name == "empty_orders").unwrap();
    server::table_definition::put_table_definition(&pool,
        common::proto::komp_ac::table_definition::PutTableDefinitionRequest {
            profile_name: profile.clone(), table_name: "empty_orders".into(),
            expected_row_version: empty.row_version,
            remove_column_ids: vec![empty.column_behaviors["address"].column_id],
            ..Default::default()
        },
    ).await.unwrap();
    let remaining = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "empty_orders".into(),
        data: HashMap::from([("warehouse".into(), row_id(other.inserted_id))]),
    }, &indexer).await.unwrap();
    let remaining = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "empty_orders".into(), id: remaining.inserted_id,
    }).await.unwrap();
    assert!(remaining.resolved_links.contains_key("warehouse"));
    assert!(!remaining.data.contains_key("address"));
}

fn text(value: &str) -> Value {
    Value { kind: Some(Kind::StringValue(value.into())) }
}

fn selection(id: i64, version: i64) -> Value {
    Value { kind: Some(Kind::StructValue(prost_types::Struct {
        fields: [("id".into(), row_id(id)), ("version".into(), row_id(version))].into(),
    })) }
}
