use crate::common::{
    SingleColumnAliasChange, set_single_column_alias, setup_isolated_db, superadmin_request,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use server::db::DatabaseContext;
use server::table_definition::get_profile_details;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use tonic::Code;

fn unique_profile_name(prefix: &str) -> String {
    format!("{}_{}", prefix, jiff::Timestamp::now().as_nanosecond())
}

async fn create_empty_profile(pool: &DatabaseContext, profile_name: &str) {
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(profile_name)
        .execute(pool)
        .await
        .expect("failed to create empty test profile");
}

async fn create_table(pool: &DatabaseContext, profile_name: &str, table_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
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
                    name: "name".to_string(),
                    field_type: "text".to_string(),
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
                    name: "computed".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
            indexes: vec!["name".to_string()],
            row_display_columns: vec!["name".to_string()],
        },
    )
    .await
    .expect("failed to create test table");

    sqlx::query_scalar!(
        r#"
        SELECT td.id
        FROM table_definitions td
        JOIN schemas s ON td.schema_id = s.id
        WHERE s.name = $1 AND td.table_name = $2
        "#,
        profile_name,
        table_name
    )
    .fetch_one(pool)
    .await
    .expect("failed to fetch created table id")
}

#[tokio::test]
#[parallel(db)]
async fn creating_an_ordinary_profile_table_does_not_enable_accounting() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("managed_accounting");

    create_table(&pool, &profile_name, "customers").await;

    let response = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("ordinary and profile system tables must be visible in profile details")
    .into_inner();

    let table_names = response
        .tables
        .iter()
        .map(|table| table.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(table_names, vec!["customers", "quantity_ledger"]);
    let managed_tables = response
        .tables
        .iter()
        .filter(|table| table.name != "customers")
        .collect::<Vec<_>>();
    assert_eq!(managed_tables.len(), 1);
    assert!(managed_tables.iter().all(|table| {
        table.table_kind
            != common::proto::kompress::table_definition::ManagedTableKind::Dynamic as i32
            && table
                .column_behaviors
                .values()
                .all(|behavior| behavior.read_only)
    }));

    let physical_tables = sqlx::query_as::<_, (String, String)>(
        r#"SELECT relation.relname, relation.relkind::TEXT
           FROM pg_class relation
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE namespace.nspname = $1
             AND relation.relname IN ('ledger_accounts', 'custom_rates',
                 'journal_books', 'journal_lines', 'quantity_ledger')
           ORDER BY relation.relname"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("managed accounting relations must be inspectable");
    assert!(physical_tables.is_empty());
}

#[tokio::test]
#[parallel(db)]
#[ignore = "passes in isolation but conflicts with process-global RBAC initialization"]
async fn accounting_companions_report_provenance_without_losing_renameability() {
    let pool = setup_isolated_db().await;
    server::auth::rbac::init_rbac(&pool)
        .await
        .expect("RBAC must initialize for profile details");
    let profile_name = unique_profile_name("accounting_column_behavior");
    crate::common::enable_profile_modules(&pool, &profile_name, &["accounting", "exchange_rates"])
        .await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".to_string(),
            profile_name: profile_name.clone(),
            table_name: "entries".to_string(),
            columns: vec![ColumnDefinition {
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
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                currency: "EUR".to_string(),
            }],
            unique_groups: Vec::new(),
            indexes: Vec::new(),
            row_display_columns: vec!["name".to_string()],
        },
    )
    .await
    .expect("accounting table must be created");
    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile_name.clone(),
            table_name: "entries".to_string(),
            old_column_name: "debit".to_string(),
            new_column_name: "charge".to_string(),
        },
    )
    .await
    .expect("accounting debit alias must be renameable");

    let response = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest { profile_name }),
    )
    .await
    .expect("accounting column behavior must be readable")
    .into_inner();
    let table = response
        .tables
        .iter()
        .find(|table| table.name == "entries")
        .expect("accounting table must be present");
    for name in ["name", "tax_point_date", "charge", "credit", "account"] {
        let behavior = &table.column_behaviors[name];
        assert!(behavior.generated);
        assert!(!behavior.read_only);
        assert!(behavior.renameable);
        assert_eq!(behavior.generated_from, "accounting");
    }
}

#[tokio::test]
#[parallel(db)]
async fn managed_accounting_table_names_are_reserved() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("managed_accounting_shape");

    for (table_name, expected_code) in [
        ("ledger_accounts", Code::InvalidArgument),
        ("custom_rates", Code::FailedPrecondition),
        ("journal_books", Code::InvalidArgument),
        ("journal_lines", Code::InvalidArgument),
        ("quantity_ledger", Code::InvalidArgument),
    ] {
        let error = post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                rate_source_id: String::new(),
                global: false,
                accounting_currency: String::new(),
                profile_name: profile_name.clone(),
                table_name: table_name.to_string(),
                columns: vec![ColumnDefinition {
                    required: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    name: "custom".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                    ..Default::default()
                }],
                row_display_columns: vec!["custom".to_string()],
                ..Default::default()
            },
        )
        .await
        .expect_err("managed accounting table names must remain reserved");

        assert_eq!(
            error.code(),
            expected_code,
            "{table_name} returned {error:?}"
        );
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_returns_tables_and_scripts() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("profile_details");
    let table_id = create_table(&pool, &profile_name, "customers").await;

    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "computed".to_string(),
            script: r#"(steel_get_column "name")"#.to_string(),
            description: "Computed value".to_string(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("failed to create script");

    let response = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();

    assert_eq!(response.profile_name, profile_name);
    assert_eq!(response.tables.len(), 2);

    let table = response
        .tables
        .iter()
        .find(|table| table.name == "customers")
        .expect("customers table must be present");
    assert_eq!(table.name, "customers");
    assert_eq!(table.id, table_id);
    assert_eq!(table.columns.len(), 2);
    assert_eq!(table.columns[0].name, "name");
    assert_eq!(table.columns[1].name, "computed");
    assert_eq!(table.row_display_columns, ["name"]);
    assert_eq!(table.scripts.len(), 1);
    assert_eq!(table.scripts[0].target_column, "computed");
    assert_eq!(table.scripts[0].description, "Computed value");
    assert!(!table.scripts[0].script.is_empty());
    assert!(!table.has_data);

    let quantity_ledger = response
        .tables
        .iter()
        .find(|table| table.name == "quantity_ledger")
        .expect("new profiles retain their managed quantity ledger");
    assert_ne!(
        quantity_ledger.table_kind,
        common::proto::kompress::table_definition::ManagedTableKind::Dynamic as i32
    );

    let insert = format!(r#"INSERT INTO "{profile_name}"."customers" DEFAULT VALUES"#);
    // Only the row itself matters here, so nothing has to follow it.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL session_replication_role = replica").execute(&mut *tx).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(insert))
        .execute(&mut *tx)
        .await
        .expect("a row should be inserted into the table");
    tx.commit().await.unwrap();
    let populated = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("populated table details should remain readable")
    .into_inner();
    assert!(
        populated
            .tables
            .iter()
            .find(|table| table.name == "customers")
            .expect("customers table must remain present")
            .has_data
    );
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_describes_generated_phone_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("phone_column_behavior");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "contacts".to_string(),
            columns: vec![ColumnDefinition {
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
                name: "work_phone".to_string(),
                field_type: "phone".to_string(),
                currency: String::new(),
            }],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: vec!["work_phone".to_string()],
        },
    )
    .await
    .expect("failed to create phone table");

    let response = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest { profile_name }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();
    let table = response
        .tables
        .iter()
        .find(|table| table.name == "contacts")
        .expect("contacts table must be present");

    let phone = &table.column_behaviors["work_phone"];
    assert!(!phone.generated);
    assert!(!phone.read_only);
    assert!(phone.generated_from.is_empty());

    let extension = &table.column_behaviors["work_phone_ext"];
    assert!(extension.generated);
    assert!(!extension.read_only);
    assert_eq!(extension.generated_from, "work_phone");

    for name in [
        "work_phone_type",
        "work_phone_country",
        "work_phone_calling_code",
    ] {
        let behavior = &table.column_behaviors[name];
        assert!(behavior.generated);
        assert!(behavior.read_only);
        assert_eq!(behavior.generated_from, "work_phone");
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_describes_generated_iban_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("iban_column_behavior");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "bank_accounts".to_string(),
            columns: vec![ColumnDefinition {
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
                name: "account".to_string(),
                field_type: "iban".to_string(),
                currency: String::new(),
            }],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: vec!["account".to_string()],
        },
    )
    .await
    .expect("failed to create IBAN table");

    let response = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest { profile_name }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();
    let table = response
        .tables
        .iter()
        .find(|table| table.name == "bank_accounts")
        .expect("bank_accounts table must be present");

    let iban = &table.column_behaviors["account"];
    assert!(!iban.generated);
    assert!(!iban.read_only);
    assert!(iban.generated_from.is_empty());

    for name in [
        "account_country",
        "account_bban",
        "account_bank_identifier",
        "account_branch_identifier",
    ] {
        let behavior = &table.column_behaviors[name];
        assert!(behavior.generated);
        assert!(behavior.read_only);
        assert_eq!(behavior.generated_from, "account");
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_returns_empty_tables_for_existing_profile() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("empty_profile");
    create_empty_profile(&pool, &profile_name).await;

    let response = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();

    assert_eq!(response.profile_name, profile_name);
    assert!(response.tables.is_empty());
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_rejects_missing_profile() {
    let pool = setup_isolated_db().await;

    let err = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: "missing_profile".to_string(),
        }),
    )
    .await
    .expect_err("expected missing profile to fail");

    assert_eq!(err.code(), Code::NotFound);
    assert!(err.message().contains("missing_profile"));
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_rejects_blank_profile_name() {
    let pool = setup_isolated_db().await;

    let err = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: "   ".to_string(),
        }),
    )
    .await
    .expect_err("expected blank profile to fail");

    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "profile_name cannot have leading or trailing whitespace"
    );
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_fails_on_corrupted_columns_metadata() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("broken_profile");
    let table_id = create_table(&pool, &profile_name, "broken_table").await;

    sqlx::query!(
        "UPDATE table_definitions SET columns = $1 WHERE id = $2",
        serde_json::json!({"unexpected": true}),
        table_id
    )
    .execute(&pool)
    .await
    .expect("failed to corrupt columns metadata");

    let err = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest { profile_name }),
    )
    .await
    .expect_err("expected corrupted metadata to fail");

    assert_eq!(err.code(), Code::Internal);
    assert!(err.message().starts_with("Internal server error: "));
    assert!(err.message().contains("reference: "));
    assert!(err.message().contains("broken_table"));
}
