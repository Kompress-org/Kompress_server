use crate::common::{SingleColumnAliasChange, set_single_column_alias, setup_isolated_db, superadmin_request};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest,
};
use common::proto::komp_ac::table_script::PostTableScriptRequest;
use server::table_definition::get_profile_details;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use sqlx::PgPool;
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::Code;

fn unique_profile_name(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after unix epoch")
            .as_nanos()
    )
}

async fn create_empty_profile(pool: &PgPool, profile_name: &str) {
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(profile_name)
        .execute(pool)
        .await
        .expect("failed to create empty test profile");
}

async fn create_table(pool: &PgPool, profile_name: &str, table_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".into(),
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition { required: false,
                    quantity_ledger: false,
                    rounding: 0,
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition { required: false,
                    quantity_ledger: false,
                    rounding: 0,
                    name: "computed".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
            ],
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
async fn creating_a_profile_table_also_creates_the_managed_accounting_bundle() {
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
    .expect("managed accounting tables must be visible in profile details")
    .into_inner();

    let table_names = response
        .tables
        .iter()
        .map(|table| table.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        table_names,
        vec![
            "ledger_accounts",
            "customers",
            "custom_exchange_rates",
            "general_ledger",
            "journal_lines",
            "quantity_ledger"
        ]
    );
    let managed_tables = response
        .tables
        .iter()
        .filter(|table| table.name != "customers")
        .collect::<Vec<_>>();
    assert!(
        managed_tables
            .iter()
            .all(|table| table.table_kind == "system")
    );
    // Every managed table is backend-owned except the user-maintained account identity
    // and custom exchange rates.
    assert!(
        managed_tables
            .iter()
            .filter(|table| !matches!(table.name.as_str(), "ledger_accounts" | "custom_exchange_rates"))
            .all(|table| table
                .column_behaviors
                .values()
                .all(|behavior| behavior.read_only))
    );
    let accounts = managed_tables
        .iter()
        .find(|table| table.name == "ledger_accounts")
        .expect("the canonical accounts table belongs to the accounting bundle");
    assert!(
        accounts
            .column_behaviors
            .values()
            .all(|behavior| behavior.read_only)
    );
    let custom_rates = managed_tables
        .iter()
        .find(|table| table.name == "custom_exchange_rates")
        .expect("the custom rate table belongs to the accounting bundle");
    assert!(
        custom_rates
            .column_behaviors
            .values()
            .all(|behavior| !behavior.read_only)
    );

    let physical_tables = sqlx::query_as::<_, (String, String)>(
        r#"SELECT relation.relname, relation.relkind::TEXT
           FROM pg_class relation
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE namespace.nspname = $1
             AND relation.relname IN (
                 'ledger_accounts', 'custom_exchange_rates', 'general_ledger',
                 'journal_lines', 'quantity_ledger'
             )
           ORDER BY relation.relname"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("managed accounting relations must be inspectable");
    assert_eq!(
        physical_tables,
        vec![
            ("ledger_accounts".to_string(), "r".to_string()),
            ("custom_exchange_rates".to_string(), "r".to_string()),
            ("general_ledger".to_string(), "r".to_string()),
            ("journal_lines".to_string(), "r".to_string()),
            ("quantity_ledger".to_string(), "r".to_string()),
        ]
    );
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
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".to_string(),
            profile_name: profile_name.clone(),
            table_name: "entries".to_string(),
            columns: vec![ColumnDefinition {
                required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                currency: "EUR".to_string(),
            }],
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

    for table_name in [
        "ledger_accounts",
        "custom_exchange_rates",
        "general_ledger",
        "journal_lines",
        "quantity_ledger",
    ] {
        let error = post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                global: false,
                accounting_currency: "EUR".into(),
                profile_name: profile_name.clone(),
                table_name: table_name.to_string(),
                columns: vec![ColumnDefinition { required: false,
                    quantity_ledger: false,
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

        assert_eq!(error.code(), Code::InvalidArgument);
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
            script: r#"(steel_get_column "customers" "name")"#.to_string(),
            description: "Computed value".to_string(),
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
    assert_eq!(response.tables.len(), 6);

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

    for managed_name in [
        "ledger_accounts",
        "custom_exchange_rates",
        "general_ledger",
        "journal_lines",
        "quantity_ledger",
    ] {
        let managed = response
            .tables
            .iter()
            .find(|table| table.name == managed_name)
            .expect("managed accounting table must be present");
        assert_eq!(managed.table_kind, "system");
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_describes_generated_phone_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("phone_column_behavior");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".into(),
            profile_name: profile_name.clone(),
            table_name: "contacts".to_string(),
            columns: vec![ColumnDefinition { required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "work_phone".to_string(),
                field_type: "phone".to_string(),
                currency: String::new(),
            }],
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
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".into(),
            profile_name: profile_name.clone(),
            table_name: "bank_accounts".to_string(),
            columns: vec![ColumnDefinition { required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "account".to_string(),
                field_type: "iban".to_string(),
                currency: String::new(),
            }],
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
    assert!(
        err.message()
            .starts_with("Internal server error (reference: ")
    );
    assert!(!err.message().contains("broken_table"));
}
