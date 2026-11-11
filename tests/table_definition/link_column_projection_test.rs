use crate::common::{resolve_db_column_name, setup_isolated_db, test_profile_name};
use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, GetProfileDetailsRequest, LinkedValueDefinition,
    MoneyRounding, PostTableDefinitionRequest, SetColumnRequiredRequest,
};
use common::proto::komp_ac::tables_data::{
    ArchiveTableDataRequest, GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
    ResolvedTableLinkStatus,
};
use common::proto::komp_ac::common::{CellValue as Value, cell_value::Kind};
use rstest::{fixture, rstest};
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::{
    add_table_columns, get_profile_details, post_table_definition, set_column_required,
};
use server::tables_data::{
    archive_table_data, get_table_data, post_table_data, put_table_data,
    put_table_data_confirmed_for_timezone,
};
use std::collections::HashMap;
use tokio::sync::mpsc;

#[fixture]
async fn pool() -> DatabaseContext {
    setup_isolated_db().await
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
        sourced_value: None,
        linked_value: None,
        row_currency: None,
        conversion: None,
        ledger_postings: Vec::new(),
    }
}

fn linked_value(name: &str, link: &str, source: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
        }),
        row_currency: None,
        conversion: None,
        ledger_postings: Vec::new(),
        ..Default::default()
    }
}

fn row_id(id: i64) -> Value {
    Value {
        kind: Some(Kind::Link(common::proto::komp_ac::common::LinkValue { id, version: None })),
    }
}

#[rstest]
#[tokio::test]
async fn link_projection_is_inferred_stored_and_read_only(#[future] pool: DatabaseContext) {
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
                column("primary.link", "link(warehouses)"),
                column("secondary.link", "link(warehouses)"),
                linked_value("primary_address", "primary.link", "address.v2"),
                linked_value("primary_name", "primary.link", "name"),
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

    let confirmed = put_table_data_confirmed_for_timezone(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            id: source.inserted_id,
            expected_revision: source.row_revision,
            data: HashMap::from([("address.v2".into(), text("Must archive first"))]),
        },
        &indexer,
        "UTC",
        None,
        vec![profile.clone()],
    )
    .await
    .unwrap_err();
    assert_eq!(confirmed.code(), tonic::Code::FailedPrecondition);
    assert!(confirmed.message().contains("archive"));

    let archived = archive_table_data(
        &pool,
        ArchiveTableDataRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            id: source.inserted_id,
            expected_revision: source.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    let updated_source = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "warehouses".into(),
            id: source.inserted_id,
            expected_revision: archived.row_revision,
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
                linked_value("secondary_address", "secondary.link", "address.v2"),
                column("third.link", "link(warehouses)"),
                linked_value("third_address", "third.link", "address.v2"),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let backfilled = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(backfilled.data["secondary_address"], "Old address");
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
    let clear_required = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            id: required_insert.inserted_id,
            expected_revision: required_insert.row_revision,
            data: HashMap::from([(
                "secondary.link".into(),
                Value {
                    kind: Some(Kind::Empty(common::proto::komp_ac::common::Empty {})),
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

    let archived_again = archive_table_data(
        &pool,
        ArchiveTableDataRequest {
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

    let accepted = put_table_data(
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
    put_table_data(
        &pool,
        PutTableDataRequest {
            expected_revision: accepted.row_revision,
            data: HashMap::from([(
                "primary.link".into(),
                Value {
                    kind: Some(Kind::Empty(common::proto::komp_ac::common::Empty {})),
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
    put_table_data(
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
    let switched = get_table_data(&pool, load).await.unwrap();
    assert_eq!(switched.data["primary_address"], "Other address");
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
        common::proto::komp_ac::table_structure::GetTableStructureRequest {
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
                column("warehouse", "link(warehouses)"),
                linked_value("address", "warehouse", "Street.v3"),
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
        common::proto::komp_ac::table_definition::PutTableDefinitionRequest {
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
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

#[rstest]
#[tokio::test]
async fn linked_sources_support_scripts_chains_companions_ledgers_and_fk_versions(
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
    let mut stock = column("stock", "numeric");
    stock.quantity_ledger = true;
    let mut flag = column("flag", "boolean");
    flag.boolean_ledger = 1;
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
                column("partner", "link(partners)"),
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
    let archived_partner = archive_table_data(
        &pool,
        ArchiveTableDataRequest {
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
                column("source", "link(projection_sources)"),
                linked_value("phone", "source", "phone"),
                linked_value("iban", "source", "iban"),
                linked_value("stock", "source", "stock"),
                linked_value("flag", "source", "flag"),
                linked_value("partner", "source", "partner"),
                linked_value("partner_name", "partner", "name"),
                linked_value("extension", "source", "phone_ext"),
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
        common::proto::komp_ac::table_script::PostTableScriptRequest {
            table_definition_id: copies.id,
            target_column: "stock".into(),
            script: "1".into(),
            description: String::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(replace_writer.code(), tonic::Code::InvalidArgument);
    server::table_script::post_table_script(
        &pool,
        common::proto::komp_ac::table_script::PostTableScriptRequest {
            table_definition_id: copies.id,
            target_column: "calculated".into(),
            script: r#"(decimal-add (steel_get_column "copies" "stock") 1)"#.into(),
            description: "Read a system-copied value".into(),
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
                column("copy", "link(copies)"),
                linked_value("phone", "copy", "phone"),
                linked_value("stock", "copy", "stock"),
                linked_value("partner", "copy", "partner"),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let chained = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "chained".into(),
            data: HashMap::from([("copy".into(), row_id(copy.inserted_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let chained = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "chained".into(),
            id: chained.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(chained.data["phone_ext"], "123");
    assert_eq!(chained.data["stock"], read_copy.data["stock"]);
    assert_eq!(
        chained.resolved_links["partner"]
            .saved
            .as_ref()
            .unwrap()
            .version,
        1
    );

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            columns: vec![column("source", "link(projection_sources)")],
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
    let archived_source = archive_table_data(
        &pool,
        ArchiveTableDataRequest {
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
                linked_value("phone", "source", "phone"),
                linked_value("iban", "source", "iban"),
                linked_value("partner", "source", "partner"),
                linked_value("partner_name", "partner", "name"),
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
    assert_eq!(
        saved.resolved_links["partner"]
            .saved
            .as_ref()
            .unwrap()
            .version,
        1
    );
    let cleared = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "backfilled".into(),
            id: backfilled.inserted_id,
            expected_revision: saved.data["row_revision"].parse().unwrap(),
            data: HashMap::from([(
                "source".into(),
                Value {
                    kind: Some(Kind::Empty(common::proto::komp_ac::common::Empty {})),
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
    ] {
        assert_eq!(cleared.data[name], "");
    }
}

fn selection(id: i64, version: i64) -> Value {
    Value {
        kind: Some(Kind::Link(common::proto::komp_ac::common::LinkValue {
            id,
            version: Some(version),
        })),
    }
}

#[tokio::test]
async fn sourced_values_validate_definitions_resolve_aliases_and_copy_snapshots() {
    use common::proto::komp_ac::table_definition::{
        ManualValueSource, SourcedValueDefinition, TableValueSource, ValueSourceDefinition,
        ValueSourceKind, GeneratedColumnAlias, OptionValueAlias, SetColumnOptionAliasesRequest,
        value_source_definition::Source,
    };
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(32);
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "Price_list".into(),
        columns: vec![column("Unit price", "numeric"), column("Label", "text")],
        ..Default::default()
    }).await.unwrap();
    crate::common::set_single_column_alias(&pool, crate::common::SingleColumnAliasChange {
        profile_name: profile.clone(), table_name: "Price_list".into(),
        old_column_name: "Unit price".into(), new_column_name: "Current price".into(),
    }).await.unwrap();
    let table_source = |table: &str, column: &str| ValueSourceDefinition {
        source: Some(Source::Table(TableValueSource { table: table.into(), column: column.into() })),
    };
    let manual = || ValueSourceDefinition { source: Some(Source::Manual(ManualValueSource {})) };
    for sources in [
        vec![], vec![manual(), manual()],
        vec![table_source("Price_list", "Current price"), table_source("price_list", "Label")],
        vec![table_source("missing", "Current price")],
        vec![table_source("Price_list", "missing")],
        vec![table_source("Price_list", "Label")],
    ] {
        let mut amount = column("Amount", "numeric");
        amount.sourced_value = Some(SourcedValueDefinition { sources });
        assert!(post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: "Bad_sourced_definition".into(),
            columns: vec![amount], ..Default::default()
        }).await.is_err());
    }
    let mut amount = column("Amount", "numeric");
    amount.sourced_value = Some(SourcedValueDefinition {
        sources: vec![table_source("PRICE_LIST", "CURRENT PRICE"), manual()],
    });
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "Sourced_rows".into(), columns: vec![amount],
        generated_aliases: vec![
            GeneratedColumnAlias { generated_name: "Amount source".into(), alias: "Origin".into() },
            GeneratedColumnAlias { generated_name: "Amount from PRICE_LIST".into(), alias: "Price row".into() },
        ], ..Default::default()
    }).await.unwrap();
    let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner();
    let table = details.tables.iter().find(|table| table.name == "Sourced_rows").unwrap();
    assert_eq!(table.column_behaviors["Amount"].sourced_by, "Origin");
    let selector = &table.column_behaviors["Origin"];
    assert!(selector.generated);
    assert!(!selector.read_only);
    assert_eq!(selector.value_source_options.len(), 2);
    let option = &selector.value_source_options[0];
    assert_eq!(option.kind, ValueSourceKind::Table as i32);
    assert_eq!(option.value, "Price_list");
    assert_eq!(option.column, "Current price");
    assert_eq!(option.link_column, "Price row");
    assert!(table.column_behaviors["Price row"].hidden_from_forms);
    assert!(table.column_behaviors["Price row"].generated);
    server::table_definition::set_column_option_aliases(&pool, SetColumnOptionAliasesRequest {
        profile_name: profile.clone(), table_name: "Sourced_rows".into(), column_id: selector.column_id,
        aliases: vec![
            OptionValueAlias { value: "Price_list".into(), alias: "Catalog price".into() },
            OptionValueAlias { value: "Manual entry".into(), alias: "Manual entry".into() },
        ],
        expected_row_version: table.row_version,
    }).await.unwrap();
    let source = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "Price_list".into(),
        data: HashMap::from([("Current price".into(), Value { kind: Some(Kind::Decimal("12.3400".into())) })]),
    }, &indexer).await.unwrap();
    let inserted = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "Sourced_rows".into(),
        data: HashMap::from([("Origin".into(), text("Catalog price")), ("Price row".into(), row_id(source.inserted_id))]),
    }, &indexer).await.unwrap();
    let load = GetTableDataRequest { profile_name: profile.clone(), table_name: "Sourced_rows".into(), id: inserted.inserted_id };
    assert_eq!(get_table_data(&pool, load.clone()).await.unwrap().data["Amount"], "12.3400");
    for data in [
        HashMap::from([("Origin".into(), text("Catalog price")), ("Price row".into(), row_id(i64::MAX))]),
        HashMap::from([("Origin".into(), text("Catalog price")), ("Amount".into(), Value { kind: Some(Kind::Decimal("1".into())) })]),
        HashMap::from([("Price row".into(), row_id(source.inserted_id))]),
    ] {
        assert!(post_table_data(&pool, PostTableDataRequest {
            profile_name: profile.clone(), table_name: "Sourced_rows".into(), data,
        }, &indexer).await.is_err());
    }
    let physical_price = resolve_db_column_name(&pool, &profile, "Price_list", "Current price").await;
    let update_price = format!("UPDATE \"{}\".\"Price_list\" SET \"{}\" = 99.50 WHERE id = $1", profile, physical_price);
    sqlx::query(sqlx::AssertSqlSafe(update_price)).bind(source.inserted_id).execute(&pool).await.unwrap();
    let unchanged = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "Sourced_rows".into(), id: inserted.inserted_id,
        expected_revision: inserted.row_revision,
        data: HashMap::from([("Origin".into(), text("Catalog price")), ("Price row".into(), row_id(source.inserted_id))]),
    }, &indexer).await.unwrap();
    assert_eq!(get_table_data(&pool, load.clone()).await.unwrap().data["Amount"], "12.3400");
    let switched = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "Sourced_rows".into(), id: inserted.inserted_id,
        expected_revision: unchanged.row_revision,
        data: HashMap::from([("Origin".into(), text("Manual entry")), ("Amount".into(), Value { kind: Some(Kind::Decimal("42.50".into())) })]),
    }, &indexer).await.unwrap();
    let loaded = get_table_data(&pool, load.clone()).await.unwrap();
    assert_eq!(loaded.data["Amount"], "42.50");
    assert_eq!(loaded.data["Price row"], "");
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "Sourced_rows".into(), id: inserted.inserted_id,
        expected_revision: switched.row_revision,
        data: HashMap::from([("Origin".into(), text("Catalog price"))]),
    }, &indexer).await.unwrap();
    assert_eq!(get_table_data(&pool, load).await.unwrap().data["Amount"], "");
    let copied_profile = crate::common::unique_profile_name();
    server::table_definition::copy_profile(&pool, common::proto::komp_ac::table_definition::CopyProfileRequest {
        source_profile_name: profile.clone(), target_profile_name: copied_profile.clone(),
        table_names: vec!["Price_list".into(), "Sourced_rows".into()],
    }).await.unwrap();
    let exported = server::table_definition::export_profile_blueprint(&pool,
        common::proto::komp_ac::table_definition::ExportProfileBlueprintRequest {
            profile_name: profile.clone(), table_names: vec!["Price_list".into(), "Sourced_rows".into()],
        },
    ).await.unwrap();
    let blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    let exported_table = blueprint["tables"].as_array().unwrap().iter().find(|table| table["name"] == "Sourced_rows").unwrap();
    assert_eq!(exported_table["value_sources"].as_array().unwrap().len(), 2);
    let imported_profile = crate::common::unique_profile_name();
    let plan = server::table_definition::plan_profile_blueprint_import(&pool,
        common::proto::komp_ac::table_definition::PlanProfileBlueprintImportRequest {
            target_profile_name: imported_profile.clone(), blueprint_json: exported.blueprint_json.clone(),
        },
    ).await.unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'").fetch_one(&pool).await.unwrap();
    server::table_definition::import_profile_blueprint(&pool,
        common::proto::komp_ac::table_definition::ImportProfileBlueprintRequest {
            target_profile_name: imported_profile.clone(), blueprint_json: exported.blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        }, actor,
    ).await.unwrap();
    for destination in [copied_profile, imported_profile] {
        let details = get_profile_details(&pool, crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: destination.clone(),
        })).await.unwrap().into_inner();
        let table = details.tables.iter().find(|table| table.name == "Sourced_rows").unwrap();
        assert_eq!(table.column_behaviors["Amount"].sourced_by, "Origin");
        let options = &table.column_behaviors["Origin"].value_source_options;
        assert_eq!(options[0].value, "Catalog price");
        assert_eq!(options[0].table, "Price_list");
        assert_eq!(options[0].link_column, "Price row");
        assert_eq!(options[1].value, "Manual entry");
        let source = post_table_data(&pool, PostTableDataRequest {
            profile_name: destination.clone(), table_name: "Price_list".into(),
            data: HashMap::from([("Current price".into(), Value { kind: Some(Kind::Decimal("7.00".into())) })]),
        }, &indexer).await.unwrap();
        let inserted = post_table_data(&pool, PostTableDataRequest {
            profile_name: destination.clone(), table_name: "Sourced_rows".into(),
            data: HashMap::from([("Origin".into(), text("Catalog price")), ("Price row".into(), row_id(source.inserted_id))]),
        }, &indexer).await.unwrap();
        let row = get_table_data(&pool, GetTableDataRequest {
            profile_name: destination, table_name: "Sourced_rows".into(), id: inserted.inserted_id,
        }).await.unwrap();
        assert_eq!(row.data["Amount"], "7.00");
    }
}

#[tokio::test]
async fn sourced_values_preserve_money_scale_and_native_temporal_values() {
    use common::proto::komp_ac::table_definition::{
        SourcedValueDefinition, TableValueSource, ValueSourceDefinition,
        value_source_definition::Source,
    };
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(32);
    let mut amount = column("Amount", "money");
    amount.currency = "EUR".into();
    let columns = vec![amount, column("Day", "date"), column("Moment", "instant(6)")];
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "typed_sources".into(),
        columns: columns.clone(), ..Default::default()
    }).await.unwrap();
    let target_columns = columns.into_iter().map(|mut column| {
        column.sourced_value = Some(SourcedValueDefinition {
            sources: vec![ValueSourceDefinition {
                source: Some(Source::Table(TableValueSource {
                    table: "typed_sources".into(), column: column.name.clone(),
                })),
            }],
        });
        column
    }).collect();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "typed_copies".into(),
        columns: target_columns, ..Default::default()
    }).await.unwrap();
    let source = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "typed_sources".into(),
        data: HashMap::from([
            ("Amount".into(), Value { kind: Some(Kind::Money(common::proto::komp_ac::common::Money {
                amount: "10.5000".into(), currency: "EUR".into(),
            })) }),
            ("Day".into(), Value { kind: Some(Kind::Temporal("2026-11-07".into())) }),
            ("Moment".into(), Value { kind: Some(Kind::Temporal("2026-11-07T10:23:45.123456Z".into())) }),
        ]),
    }, &indexer).await.unwrap();
    let mut data = HashMap::new();
    for name in ["Amount", "Day", "Moment"] {
        data.insert(format!("{name} source"), text("typed_sources"));
        data.insert(format!("{name} from typed_sources"), row_id(source.inserted_id));
    }
    let copied = server::tables_data::post_table_data_for_timezone(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "typed_copies".into(), data,
    }, &indexer, "Pacific/Honolulu", None).await.unwrap();
    let loaded = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "typed_copies".into(), id: copied.inserted_id,
    }).await.unwrap();
    assert_eq!(loaded.data["Amount"], "10.5000");
    assert_eq!(loaded.data["Day"], "2026-11-07");
    let money_column = resolve_db_column_name(&pool, &profile, "typed_copies", "Amount").await;
    let moment_column = resolve_db_column_name(&pool, &profile, "typed_copies", "Moment").await;
    let native = format!(
        "SELECT scale(\"{}\"), \"{}\" FROM \"{}\".typed_copies WHERE id = $1",
        money_column, moment_column, profile,
    );
    let (scale, moment): (i32, jiff_sqlx::Timestamp) = sqlx::query_as(sqlx::AssertSqlSafe(native))
        .bind(copied.inserted_id).fetch_one(&pool).await.unwrap();
    assert_eq!(scale, 4);
    assert_eq!(moment.to_jiff().to_string(), "2026-11-07T10:23:45.123456Z");
}
