use super::*;
use crate::modules::accounting;

const PRICE: &str = r#"(steel_get_column "product" "price")"#;

async fn entries(pool: sqlx::PgPool) -> Fixture {
    let f = Fixture::new(pool).await;
    f.january().await;
    f.define(
        "product",
        vec![money("price"), column("account", "link(chart_of_accounts)")],
    )
    .await;
    f.define(
        "entry",
        vec![
            column("number", "text"),
            column("issued", "date"),
            column("product", "link(product)"),
            copied("snapshot", "link(product)"),
            column("account", "link(chart_of_accounts)"),
            money("debit"),
            money("credit"),
            money("base"),
            money("tax"),
            money("line total"),
        ],
    )
    .await;
    f
}

async fn register(f: &Fixture) -> Result<(), Status> {
    let id = f.ids("entry").await.1;
    let name = f.physical("entry", "number").await;
    let account = f.physical("entry", "account").await;
    let date = f.physical("entry", "issued").await;
    let debit = f.physical("entry", "debit").await;
    let credit = f.physical("entry", "credit").await;
    let mut tx = f.pool.begin().await.unwrap();
    accounting::register_accounting_definition(
        &mut tx, id, &name, &account, &date, &debit, &credit,
    )
    .await?;
    tx.commit().await.unwrap();
    Ok(())
}

fn refused_lookup(error: Status, target: &str) {
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-ledger-lookup-source"
    );
    assert!(
        error.message().contains(&format!("entry.{target}")),
        "{error}"
    );
    assert!(error.message().contains("entry.product"), "{error}");
}

#[sqlx::test(migrations = false)]
async fn lookup_debit_blocks_registration(pool: sqlx::PgPool) {
    let f = entries(pool).await;
    f.formula("entry", "debit", PRICE).await;
    refused_lookup(register(&f).await.unwrap_err(), "debit");
}

#[sqlx::test(migrations = false)]
async fn journal_inputs_refuse_direct_and_indirect_lookups(pool: sqlx::PgPool) {
    let f = entries(pool).await;
    register(&f).await.unwrap();
    f.formula("entry", "line total", PRICE).await;
    for (target, script) in [
        ("debit", PRICE),
        ("debit", r#"(steel_get_column "line total")"#),
        ("credit", PRICE),
        ("account", r#"(steel_get_column "product" "account")"#),
    ] {
        let error = post_table_script(
            &f.pool,
            PostTableScriptRequest {
                table_definition_id: f.ids("entry").await.1,
                target_column: target.into(),
                script: script.into(),
                enforcement: ScriptEnforcement::Strict.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        refused_lookup(error, target);
    }
}

#[sqlx::test(migrations = false)]
async fn journal_allows_typed_sums_and_copied_prices(pool: sqlx::PgPool) {
    let f = entries(pool).await;
    f.formula(
        "entry",
        "debit",
        r#"(money-add (steel_get_column "base") (steel_get_column "tax"))"#,
    )
    .await;
    register(&f).await.unwrap();
    f.formula(
        "entry",
        "credit",
        r#"(steel_get_column "snapshot" "price")"#,
    )
    .await;
}
