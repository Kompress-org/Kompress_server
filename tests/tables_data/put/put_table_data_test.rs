use server::db::DatabaseContext;
// tests/tables_data/handlers/put_table_data_test.rs

use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    ColumnDefinition as TableColumnDefinition, GeneratedColumnAlias, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::{PostTableDataRequest, PutTableDataRequest};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rstest::{fixture, rstest};
use server::table_definition::post_table_definition;
use sqlx::Row;
use std::collections::HashMap;
// The post_table_data handler is used in the "Arrange" step of each test to create initial data.
use server::tables_data::post_table_data;
// The put_table_data handler is the function we are testing.
use crate::common::{
    SingleColumnAliasChange, resolve_db_column_name, resolve_db_column_names,
    set_single_column_alias, setup_isolated_db,
};
use futures;
use rand::RngExt;
use rand::distr::Alphanumeric;
use rust_decimal_macros::dec;
use server::search::IndexCommand;
use server::tables_data::put_table_data;
use tokio::sync::mpsc;

// ========= Test Helpers =========

fn generate_unique_id() -> String {
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(8)
        .map(char::from)
        .collect::<String>()
        .to_lowercase()
}

fn string_to_proto_value(s: &str) -> Value {
    Value {
        kind: Some(Kind::Text(s.to_string())),
    }
}

fn bigint_to_proto_value(value: i64) -> Value {
    Value { kind: Some(Kind::Integer(value)) }
}

fn bool_to_proto_value(b: bool) -> Value {
    Value {
        kind: Some(Kind::Boolean(b)),
    }
}

#[derive(Clone, Copy)]
struct CreatedTestRow {
    id: i64,
    row_revision: i64,
}

async fn create_adresar_table(
    pool: &DatabaseContext,
    table_name: &str,
    profile_name: &str,
) -> Result<(), tonic::Status> {
    let table_def_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: table_name.into(),
        columns: vec![
            TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "firma".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
            TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "kz".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
            TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "ulica".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
            TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "mesto".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
            TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "telefon".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, table_def_request).await?;
    Ok(())
}

// Helper to create a record and return its identity for tests
async fn create_initial_test_row(
    context: &TestContext,
    initial_data: HashMap<String, Value>,
) -> CreatedTestRow {
    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(initial_data),
    };
    let response = post_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .expect("Setup: Failed to create initial record");
    CreatedTestRow {
        id: response.inserted_id,
        row_revision: response.row_revision,
    }
}

async fn create_initial_record(context: &TestContext, initial_data: HashMap<String, Value>) -> i64 {
    create_initial_test_row(context, initial_data).await.id
}

async fn db_column_for(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    display_name: &str,
) -> String {
    resolve_db_column_name(pool, profile_name, table_name, display_name).await
}

async fn db_columns_for(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    display_names: &[&str],
) -> Vec<String> {
    resolve_db_column_names(pool, profile_name, table_name, display_names).await
}

async fn db_column(context: &TestContext, display_name: &str) -> String {
    db_column_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        display_name,
    )
    .await
}

async fn db_columns(context: &TestContext, display_names: &[&str]) -> Vec<String> {
    db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        display_names,
    )
    .await
}

// ========= Fixtures =========

#[derive(Clone)]
struct TestContext {
    pool: DatabaseContext,
    profile_name: String,
    table_name: String,
    indexer_tx: mpsc::Sender<IndexCommand>,
}

#[fixture]
async fn test_context() -> TestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("test_profile_{}", unique_id);
    let table_name = format!("adresar_test_{}", unique_id);
    create_adresar_table(&pool, &table_name, &profile_name)
        .await
        .expect("Failed to create test table");
    let (tx, mut rx) = mpsc::channel(100);
    // Drain receiver to prevent blocking
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    TestContext {
        pool,
        profile_name,
        table_name,
        indexer_tx: tx,
    }
}

// ========= Update Tests (Converted from Post Tests) =========

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_table_data_success(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let mut initial_data = HashMap::new();
    initial_data.insert(
        "firma".to_string(),
        string_to_proto_value("Original Company"),
    );
    initial_data.insert(
        "ulica".to_string(),
        string_to_proto_value("Original Street"),
    );
    let record_id = create_initial_record(&context, initial_data).await;

    // Act
    let mut update_data = HashMap::new();
    update_data.insert(
        "firma".to_string(),
        string_to_proto_value("Updated Company"),
    );
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };
    let response = put_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    let physical_columns = db_columns(&context, &["firma", "ulica"]).await;

    // Assert
    assert!(response.success);
    assert_eq!(response.updated_id, record_id);

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" AS firma, "{}" AS ulica FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    )))
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();

    let firma: String = row.get("firma");
    let ulica: String = row.get("ulica");
    assert_eq!(firma, "Updated Company");
    assert_eq!(ulica, "Original Street"); // Should be unchanged
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_table_data_whitespace_trimming(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let record_id = create_initial_record(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Original"))]),
    )
    .await;

    // Act
    let mut update_data = HashMap::new();
    update_data.insert(
        "firma".to_string(),
        string_to_proto_value("  Trimmed Co.  "),
    );
    update_data.insert("telefon".to_string(), string_to_proto_value("  12345  "));
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };
    put_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    let physical_columns = db_columns(&context, &["firma", "telefon"]).await;

    // Assert
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" AS firma, "{}" AS telefon FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    )))
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    let firma: String = row.get("firma");
    let telefon: Option<String> = row.get("telefon");
    // Surrounding whitespace is no longer trimmed; values are stored verbatim.
    assert_eq!(firma, "  Trimmed Co.  ");
    assert_eq!(telefon.unwrap(), "  12345  ");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_field_to_null_with_empty_string(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let record_id = create_initial_record(
        &context,
        HashMap::from([("telefon".to_string(), string_to_proto_value("555-1234"))]),
    )
    .await;

    // Act
    let mut update_data = HashMap::new();
    // Whitespace-only input is stored verbatim now (no empty/whitespace -> NULL).
    update_data.insert("telefon".to_string(), string_to_proto_value("   "));
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };
    put_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    let telefon_column = db_column(&context, "telefon").await;

    // Assert
    let telefon: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
        telefon_column, context.profile_name, context.table_name
    )))
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert_eq!(telefon.as_deref(), Some("   "));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_text_named_telefon_has_no_name_based_length_limit(
    #[future] test_context: TestContext,
) {
    // Arrange
    let context = test_context.await;
    let record_id = create_initial_record(
        &context,
        HashMap::from([("telefon".to_string(), string_to_proto_value("valid-number"))]),
    )
    .await;

    // Act
    let mut update_data = HashMap::new();
    update_data.insert(
        "telefon".to_string(),
        string_to_proto_value("1".repeat(16).as_str()),
    );
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };
    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;

    // Assert
    assert!(result.is_ok());
    let telefon_column = db_column(&context, "telefon").await;

    // Verify the unrestricted text value was stored.
    let telefon: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
        telefon_column, context.profile_name, context.table_name
    )))
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert_eq!(telefon, "1".repeat(16));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_with_invalid_column_name(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let record_id = create_initial_record(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Original"))]),
    )
    .await;

    // Act
    let mut update_data = HashMap::new();
    update_data.insert(
        "nonexistent_col".to_string(),
        string_to_proto_value("invalid"),
    );
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };
    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;

    // Assert
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Invalid column: nonexistent_col"));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_with_empty_data_request(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let record_id = create_initial_record(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Original"))]),
    )
    .await;

    // Act
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: HashMap::new(), // Empty data map
        expected_revision: 1,
    };
    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;

    // Assert: An update with no fields should be a no-op and succeed.
    assert!(result.is_ok());
    let response = result.unwrap();
    assert!(response.success);
    assert_eq!(response.updated_id, record_id);
    let firma_column = db_column(&context, "firma").await;

    // Verify original data is untouched
    let firma: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
        firma_column, context.profile_name, context.table_name
    )))
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert_eq!(firma, "Original");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_sql_injection_protection(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let injection_attempt = "admin'; UPDATE adresar SET firma='hacked' WHERE '1'='1";
    let record_id = create_initial_record(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Safe Company"))]),
    )
    .await;

    // Act
    let mut update_data = HashMap::new();
    update_data.insert(
        "firma".to_string(),
        string_to_proto_value(injection_attempt),
    );
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };
    put_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    let firma_column = db_column(&context, "firma").await;

    // Assert
    let firma: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
        firma_column, context.profile_name, context.table_name
    )))
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert_eq!(firma, injection_attempt); // Should be stored as a literal string
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_nonexistent_record_error(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let nonexistent_id = 999999;

    // Act
    let mut update_data = HashMap::new();
    update_data.insert(
        "firma".to_string(),
        string_to_proto_value("No one to update"),
    );
    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: nonexistent_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };
    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;

    // Assert
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert!(err.message().contains("Record not found"));
}

async fn finish_concurrent_updates(
    pool: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    tasks: Vec<tokio::task::JoinHandle<(PutTableDataRequest, Result<(), tonic::Status>)>>,
) {
    let results = futures::future::join_all(tasks).await;
    let mut committed = 0;
    for task in results {
        let (request, result) = task.unwrap();
        let Err(error) = result else {
            committed += 1;
            continue;
        };
        assert_eq!(error.code(), tonic::Code::Aborted, "{error:?}");
        // Each task owns a different row. A serialization conflict must leave it untouched.
        let row = server::tables_data::get_table_data(pool, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: request.profile_name.clone(), table_name: request.table_name.clone(), id: request.id,
        }).await.unwrap();
        assert_eq!(row.data["row_revision"], request.expected_revision.to_string());
        put_table_data(pool, request, indexer).await.unwrap();
    }
    assert!(committed > 0, "at least one concurrent write must commit");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_concurrent_updates_different_records(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let mut record_ids = Vec::new();
    for i in 0..10 {
        let record_id = create_initial_record(
            &context,
            HashMap::from([(
                "firma".to_string(),
                string_to_proto_value(&format!("Concurrent-{}", i)),
            )]),
        )
        .await;
        record_ids.push(record_id);
    }

    // Act
    let mut tasks = Vec::new();
    for (i, record_id) in record_ids.iter().enumerate() {
        let context = context.clone();
        let record_id = *record_id;
        let task = tokio::spawn(async move {
            let mut update_data = HashMap::new();
            update_data.insert(
                "mesto".to_string(),
                string_to_proto_value(&format!("City-{}", i)),
            );
            let request = PutTableDataRequest {
                profile_name: context.profile_name.clone(),
                table_name: context.table_name.clone(),
                id: record_id,
                data: value_writes(update_data),
                expected_revision: 1,
            };
            let result = put_table_data(&context.pool, request.clone(), &context.indexer_tx).await;
            (request, result.map(|_| ()))
        });
        tasks.push(task);
    }
    finish_concurrent_updates(&context.pool, &context.indexer_tx, tasks).await;
    let mesto_column = db_column(&context, "mesto").await;

    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*) FROM "{}"."{}" WHERE "{}" LIKE 'City-%'"#,
        context.profile_name, context.table_name, mesto_column
    )))
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert_eq!(count, 10);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn a_conflicting_update_shows_the_sqlstate_and_no_words_of_the_database(
    #[future] test_context: TestContext,
) {
    let context = test_context.await;
    let row = create_initial_test_row(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Original"))]),
    )
    .await;
    let mut revision = row.row_revision;
    let relation = format!(r#""{}"."{}""#, context.profile_name, context.table_name);
    server::diagnostics::init_internal_error_recorder(context.pool.pool().clone());
    // Sequence increments survive rollback, so they count the attempts.
    sqlx::query("CREATE SEQUENCE update_attempts").execute(&context.pool).await.unwrap();

    for (save, state, words, refused) in [
        ("saved after two conflicts", "40001", "could not serialize access due to concurrent update", 2),
        ("conflict in English", "40001", "could not serialize access due to concurrent update", i64::MAX),
        ("conflict in Slovak", "40001", "nebolo možné serializovať prístup", i64::MAX),
        ("deadlock", "40P01", "zistené uviaznutie", i64::MAX),
        ("long wait", "55P03", "zámok nebol voľný včas", i64::MAX),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER SEQUENCE update_attempts RESTART;
             CREATE OR REPLACE FUNCTION public.refuse_update() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF nextval('public.update_attempts') <= {refused} THEN
                     RAISE EXCEPTION '{words}: %', TG_RELID::regclass USING ERRCODE = '{state}';
                 END IF;
                 RETURN NEW;
             END; $$;
             CREATE OR REPLACE TRIGGER refuse_update BEFORE UPDATE ON {relation}
                 FOR EACH ROW EXECUTE FUNCTION public.refuse_update();"
        )))
        .execute(context.pool.pool())
        .await
        .unwrap();
        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: row.id,
            data: value_writes([("firma".to_string(), string_to_proto_value(save))]),
            expected_revision: revision,
        };
        let saving = put_table_data(&context.pool, request, &context.indexer_tx);
        // The name of the save finds everything that is stored for it.
        let result = server::diagnostics::in_request(uuid::Uuid::new_v4(), save.to_string(), saving).await;
        let attempts: i64 = sqlx::query_scalar("SELECT last_value FROM update_attempts")
            .fetch_one(&context.pool)
            .await
            .unwrap();
        if refused < i64::MAX {
            revision = result.unwrap().row_revision;
            assert!(attempts > refused);
            continue;
        }
        let status = result.unwrap_err();

        if state == "55P03" {
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
            assert!(status.message().starts_with("Another change"), "{}", status.message());
            assert_eq!(attempts, 1);
        } else {
            assert_eq!(status.code(), tonic::Code::Aborted);
            let (shown, reference) = status.message().split_once(" (reference: ").unwrap();
            let detail = format!("Failed to update the row: error returned from database: SQLSTATE {state}");
            assert_eq!(shown, format!("Concurrent database transaction conflict: {detail}"));
            // Everybody who holds the reference can read what is stored.
            let reference = uuid::Uuid::parse_str(reference.trim_end_matches(')')).unwrap();
            let stored = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let stored: Option<String> =
                        sqlx::query_scalar("SELECT detail FROM internal_errors WHERE reference_id = $1")
                            .bind(reference)
                            .fetch_optional(&context.pool)
                            .await
                            .unwrap();
                    if let Some(stored) = stored {
                        break stored;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the conflict is stored under its reference");
            assert_eq!(stored, detail);
            assert!(attempts > 1, "a conflict is tried again");
        }
        for hidden in [words, context.table_name.as_str()] {
            assert!(!status.message().contains(hidden), "{}", status.message());
        }
    }

    // They are stored in order, so the earlier attempts would be here before the last conflict.
    // Other tests can store here too, but under real methods.
    let stored: Vec<(String, i64)> = sqlx::query_as(
        "SELECT grpc_method, COUNT(*) FROM internal_errors WHERE grpc_method NOT LIKE '/%' GROUP BY grpc_method ORDER BY grpc_method",
    )
    .fetch_all(&context.pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        ["conflict in English", "conflict in Slovak", "deadlock"].map(|save| (save.to_string(), 1)),
    );
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn update_never_deletes_a_record(#[future] test_context: TestContext) {
    // Arrange
    let context = test_context.await;
    let record_id = create_initial_record(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Not deleted"))]),
    )
    .await;

    // Act: deletion belongs to the delete endpoint, where capabilities check it
    for value in [bool_to_proto_value(true), string_to_proto_value("true")] {
        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes([("deleted".to_string(), value)]),
            expected_revision: 1,
        };
        let result = put_table_data(&context.pool, request, &context.indexer_tx).await;

        // Assert
        assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
    }
    let deleted: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT deleted FROM "{}"."{}" WHERE id = $1"#,
        context.profile_name, context.table_name
    )))
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert!(!deleted);
}

#[tokio::test]
#[parallel(db)]
async fn renamed_phone_parent_and_companions_remain_connected_on_put() {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("phone_alias_profile_{unique_id}");
    let table_name = format!("phone_alias_table_{unique_id}");
    let (indexer_tx, mut indexer_rx) = mpsc::channel(100);
    tokio::spawn(async move { while indexer_rx.recv().await.is_some() {} });

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: vec![
                GeneratedColumnAlias {
                    generated_name: "work_phone_ext".into(),
                    alias: "klapka".into(),
                },
                GeneratedColumnAlias {
                    generated_name: "work_phone_country".into(),
                    alias: "krajina".into(),
                },
            ],
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            columns: vec![TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "work_phone".into(),
                field_type: "phone".into(),
                currency: String::new(),
            }],
            unique_groups: Vec::new(),
            indexes: Vec::new(),
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("phone table should be created");

    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            data: value_writes([
                (
                    "work_phone".to_string(),
                    string_to_proto_value("+421905123456"),
                ),
                ("klapka".to_string(), string_to_proto_value("204")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("row with aliased phone companions should be created");

    for (old_column_name, new_column_name) in [("work_phone", "mobil"), ("klapka", "pobocka")] {
        set_single_column_alias(
            &pool,
            SingleColumnAliasChange {
                profile_name: profile_name.clone(),
                table_name: table_name.clone(),
                old_column_name: old_column_name.into(),
                new_column_name: new_column_name.into(),
            },
        )
        .await
        .expect("phone column rename should preserve provenance");
    }

    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            id: inserted.inserted_id,
            data: value_writes([("pobocka".to_string(), string_to_proto_value("321"))]),
            expected_revision: inserted.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect("renamed extension should still resolve its renamed phone parent");

    let physical_columns = db_columns_for(
        &pool,
        &profile_name,
        &table_name,
        &["mobil", "pobocka", "krajina"],
    )
    .await;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" AS phone, "{}" AS extension, "{}" AS country
           FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], physical_columns[2], profile_name, table_name,
    )))
    .bind(inserted.inserted_id)
    .fetch_one(&pool)
    .await
    .expect("renamed phone values should be readable");

    assert_eq!(row.get::<String, _>("phone"), "+421905123456");
    assert_eq!(row.get::<String, _>("extension"), "321");
    assert_eq!(row.get::<String, _>("country"), "SK");
}

include!("put_table_data_test2.rs");
include!("put_table_data_test3.rs");
include!("put_table_data_test4.rs");
include!("put_table_data_test5.rs");
