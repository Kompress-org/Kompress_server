use crate::common::{
    SingleColumnAliasChange, provision_accounting, set_single_column_alias, setup_isolated_db,
};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::table_structure::{
    GetTableImportDescriptorRequest, GetTableStructureRequest,
};
use server::db::DatabaseContext;
use server::modules::accounting::JOURNAL_BOOKS_TABLE_NAME;
use server::table_definition::post_table_definition;
use server::table_structure::{get_table_import_descriptor, get_table_structure};
use tonic::Code;
use common::proto::kompress::common::CellKind;

fn unique_profile_name(prefix: &str) -> String {
    format!("{}_{}", prefix, jiff::Timestamp::now().as_nanosecond())
}

async fn create_table(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    column_name: &str,
    field_type: &str,
) {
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
                name: column_name.to_string(),
                field_type: field_type.to_string(),
                currency: String::new(),
            }],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("failed to create test table");
}

#[tokio::test]
#[parallel(db)]
async fn import_descriptor_is_the_complete_public_write_contract() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("import_descriptor");
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            accounting_currency: String::new(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                required: true,
                ..Default::default()
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("link target must be created");
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "number".to_string(),
                    field_type: "text".to_string(),
                    required: true,
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "confirmed".to_string(),
                    field_type: "boolean".to_string(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "customer".to_string(),
                    field_type: "link(customers)".to_string(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "contact".to_string(),
                    field_type: "phone".to_string(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .expect("import table must be created");

    let descriptor = get_table_import_descriptor(
        &pool,
        GetTableImportDescriptorRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
        },
    )
    .await
    .expect("import descriptor must be available");
    assert_eq!(descriptor.requested_profile_name, profile_name);
    assert_eq!(
        descriptor.storage_profile_name,
        descriptor.requested_profile_name
    );
    assert_eq!(descriptor.table_name, "orders");
    assert!(descriptor.table_id > 0);
    assert!(descriptor.import_revision > 0);
    let field = |name: &str| {
        descriptor
            .fields
            .iter()
            .find(|field| field.name == name)
            .unwrap_or_else(|| panic!("missing import field {name}"))
    };

    let id = field("id");
    assert!(id.system);
    assert!(!id.writable);
    assert!(id.accepted_kinds.is_empty());

    // Imported rows are created live: `deleted` is not an import input.
    let deleted = field("deleted");
    assert!(deleted.system);
    assert!(!deleted.writable);
    assert!(!deleted.may_omit);
    assert!(!deleted.accepts_null);
    assert!(deleted.accepted_kinds.is_empty());

    let number = field("number");
    assert!(number.column_id > 0);
    assert_eq!(number.logical_type, "text");
    assert!(number.writable);
    assert!(number.required);
    assert!(!number.may_omit);
    assert!(!number.accepts_null);
    assert_eq!(
        number.accepted_kinds,
        vec![CellKind::Text as i32]
    );

    let confirmed = field("confirmed");
    assert_eq!(confirmed.logical_type, "boolean");
    assert_eq!(confirmed.storage_type, "BOOL");
    assert!(confirmed.writable);
    assert!(confirmed.may_omit);
    assert!(confirmed.accepts_null);
    assert_eq!(
        confirmed.accepted_kinds,
        vec![
            CellKind::Boolean as i32,
        ]
    );

    let customer = field("customer");
    assert!(customer.writable);
    assert!(customer.may_omit);
    assert_eq!(
        customer.accepted_kinds,
        vec![
            CellKind::Link as i32,
            CellKind::Text as i32,
        ]
    );
    let link = customer
        .link
        .as_ref()
        .expect("link metadata must be included");
    assert_eq!(link.target_profile_name, descriptor.storage_profile_name);
    assert_eq!(link.target_table_name, "customers");
    assert_eq!(link.target_row_display_columns, vec!["name"]);

    let generated_phone_country = field("contact_country");
    assert!(generated_phone_country.generated);
    assert!(!generated_phone_country.writable);
    assert_eq!(generated_phone_country.generated_from, "contact");
}

#[tokio::test]
#[parallel(db)]
async fn accounting_account_link_keeps_its_behavior_after_alias_rename() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("structure_accounting_link");
    provision_accounting(&pool, &profile_name).await;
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
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("accounting table must be created");
    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile_name.clone(),
            table_name: "entries".to_string(),
            old_column_name: "account".to_string(),
            new_column_name: "ledger_account".to_string(),
        },
    )
    .await
    .expect("account link alias must rename");

    let response = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name,
            table_names: vec!["entries".to_string()],
        },
    )
    .await
    .expect("renamed accounting link structure must be readable");
    let account = response.table_structures["entries"]
        .columns
        .iter()
        .find(|column| column.name == "ledger_account")
        .expect("account link must use its current alias");
    assert_eq!(account.data_type, "TEXT");
    assert!(account.generated);
    assert!(!account.read_only);
    assert!(account.renameable);
    assert_eq!(account.generated_from, "accounting");
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_returns_multiple_tables_in_one_response() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_batch");
    let first_table = "customers";
    let second_table = "orders";

    create_table(&pool, &profile_name, first_table, "full_name", "text").await;
    create_table(&pool, &profile_name, second_table, "total", "int").await;

    let response = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name: profile_name.clone(),
            table_names: vec![first_table.to_string(), second_table.to_string()],
        },
    )
    .await
    .expect("expected batched table structure response");

    assert_eq!(response.table_structures.len(), 2);

    let first_columns = response
        .table_structures
        .get(first_table)
        .expect("missing first table response")
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    assert!(first_columns.contains(&"id"));
    assert!(first_columns.contains(&"full_name"));

    let second_columns = response
        .table_structures
        .get(second_table)
        .expect("missing second table response")
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    assert!(second_columns.contains(&"id"));
    assert!(second_columns.contains(&"total"));
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_describes_generated_phone_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_phone");
    let table_name = "contacts";
    create_table(&pool, &profile_name, table_name, "work_phone", "phone").await;

    let response = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name,
            table_names: vec![table_name.to_string()],
        },
    )
    .await
    .expect("expected phone table structure response");
    let columns = &response.table_structures[table_name].columns;
    let find = |name: &str| {
        columns
            .iter()
            .find(|column| column.name == name)
            .expect("missing phone column")
    };

    let phone = find("work_phone");
    assert!(!phone.generated);
    assert!(!phone.read_only);
    assert!(phone.generated_from.is_empty());

    let extension = find("work_phone_ext");
    assert!(extension.generated);
    assert!(!extension.read_only);
    assert_eq!(extension.generated_from, "work_phone");

    for name in [
        "work_phone_type",
        "work_phone_country",
        "work_phone_calling_code",
    ] {
        let column = find(name);
        assert!(column.generated);
        assert!(column.read_only);
        assert_eq!(column.generated_from, "work_phone");
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_describes_generated_iban_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_iban");
    let table_name = "bank_accounts";
    create_table(&pool, &profile_name, table_name, "account", "iban").await;

    let response = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name,
            table_names: vec![table_name.to_string()],
        },
    )
    .await
    .expect("expected IBAN table structure response");
    let columns = &response.table_structures[table_name].columns;
    let find = |name: &str| {
        columns
            .iter()
            .find(|column| column.name == name)
            .expect("missing IBAN column")
    };

    let iban = find("account");
    assert!(!iban.generated);
    assert!(!iban.read_only);
    assert!(iban.generated_from.is_empty());

    for name in [
        "account_country",
        "account_bban",
        "account_bank_identifier",
        "account_branch_identifier",
    ] {
        let column = find(name);
        assert!(column.generated);
        assert!(column.read_only);
        assert_eq!(column.generated_from, "account");
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_rejects_missing_table_in_batch() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_missing");
    let existing_table = "customers";
    let missing_table = "missing_table";

    create_table(&pool, &profile_name, existing_table, "full_name", "text").await;

    let err = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name: profile_name.clone(),
            table_names: vec![existing_table.to_string(), missing_table.to_string()],
        },
    )
    .await
    .expect_err("expected missing table to fail");

    assert_eq!(err.code(), Code::NotFound);
    assert!(err.message().contains(missing_table));
    assert!(err.message().contains(&profile_name));
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_rejects_invalid_table_name() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_invalid_name");

    let err = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name,
            table_names: vec!["Bad Table".to_string()],
        },
    )
    .await
    .expect_err("expected invalid table name to fail");

    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("Bad Table"));
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_rejects_duplicate_table_names() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_duplicate");
    let table_name = "customers";

    create_table(&pool, &profile_name, table_name, "full_name", "text").await;

    let err = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name,
            table_names: vec![table_name.to_string(), table_name.to_string()],
        },
    )
    .await
    .expect_err("expected duplicate table names to fail");

    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains(table_name));
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_fails_closed_for_an_unmapped_real_column() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_unmapped");
    let table_name = "customers";
    create_table(&pool, &profile_name, table_name, "full_name", "text").await;

    let alter = format!(
        "ALTER TABLE \"{}\".\"{}\" ADD COLUMN hidden_physical TEXT",
        profile_name, table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(alter))
        .execute(&pool)
        .await
        .expect("test should create an inconsistent physical column");

    let error = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name,
            table_names: vec![table_name.to_string()],
        },
    )
    .await
    .expect_err("an unmapped real column must not leak into the public response");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(!error.message().contains("hidden_physical"));
}

#[tokio::test]
#[parallel(db)]
async fn get_table_structure_hides_internal_accounting_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("table_structure_ledger");
    provision_accounting(&pool, &profile_name).await;

    let response = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name,
            table_names: vec![JOURNAL_BOOKS_TABLE_NAME.to_string()],
        },
    )
    .await
    .expect("expected general ledger structure response");

    let columns = &response.table_structures[JOURNAL_BOOKS_TABLE_NAME].columns;
    assert!(columns.iter().any(|column| column.name == "closed"));
    assert!(
        !columns
            .iter()
            .any(|column| column.name == "closed_by_user_id")
    );
    assert!(!columns.iter().any(|column| column.name == "version"));
}
