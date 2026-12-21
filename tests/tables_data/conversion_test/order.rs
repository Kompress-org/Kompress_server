//! A setup that was accepted always saves, whichever way its tables post.

use super::scripts::{formula, read, total};
use super::*;
use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection};

fn money(name: &str) -> ColumnDefinition {
    ColumnDefinition { name: name.into(), ..total() }
}

fn balance(name: &str) -> ColumnDefinition {
    ColumnDefinition { quantity_ledger: true, ..money(name) }
}

fn posts(name: &str, link: &str, target: &str) -> ColumnDefinition {
    let mut column = money(name);
    column.ledger_postings.push(LedgerPostingDefinition {
        link_column: link.into(),
        target_column: target.into(),
        date_column: String::new(),
        direction: LedgerPostingDirection::Add.into(),
    });
    column
}

#[tokio::test]
#[serial_test::serial(db)]
async fn tables_posting_to_each_other_settle_in_the_order_of_their_fields() {
    let f = Fixture::new().await;
    f.create("accounts", vec![column("Label", "text"), balance("Balance"), balance("Echoed")]).await.unwrap();
    f.create(
        "jobs",
        vec![
            column("Account", "link(accounts)"),
            balance("Received"),
            posts("Price", "Account", "Balance"),
            posts("Echo", "Account", "Echoed"),
        ],
    )
    .await
    .unwrap();
    let version = sqlx::query_scalar(
        "SELECT t.row_revision FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'accounts'",
    )
    .bind(&f.profile)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    put_table_definition(
        &f.pool,
        PutTableDefinitionRequest {
            profile_name: f.profile.clone(),
            table_name: "accounts".into(),
            new_table_name: "accounts".into(),
            expected_row_version: version,
            add_columns: vec![column("Job", "link(jobs)"), posts("Returned", "Job", "Received")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    formula(&f, "accounts", "Returned", r#"(steel_get_column "Balance")"#).await;
    formula(&f, "jobs", "Echo", r#"(steel_get_column "Received")"#).await;
    let stages: Vec<(String, i32)> = sqlx::query_as(
        "SELECT c.display_name, p.stage FROM table_posting_stages p
         JOIN table_definition_columns c ON c.id = p.column_id ORDER BY p.stage",
    )
    .fetch_all(&f.pool)
    .await
    .unwrap();
    assert_eq!(stages, [("Returned".to_string(), 1), ("Echo".to_string(), 2)]);

    let (account, revision) = f.post("accounts", vec![("Label", text("A"))]).await.unwrap();
    let (job, mut job_revision) = f.post("jobs", vec![("Account", link(account))]).await.unwrap();
    let mut linked = f.review(account, revision, vec![("Job", link(job))], &[]);
    linked.update.as_mut().unwrap().table_name = "accounts".into();
    let preview = f.preview(&linked).await.unwrap();
    f.apply(linked, preview).await.unwrap();
    for price in ["10.00", "25.00"] {
        f.put("jobs", job, job_revision, vec![("Price", money_cell(price, "EUR"))]).await.unwrap();
        let account_row = read(&f, "accounts", account).await.data;
        let job_row = read(&f, "jobs", job).await.data;
        assert_eq!([&account_row["Balance"], &account_row["Returned"], &account_row["Echoed"]], [price; 3]);
        assert_eq!([&job_row["Received"], &job_row["Echo"]], [price; 2]);
        job_revision = job_row["row_revision"].parse().unwrap();
    }
}
