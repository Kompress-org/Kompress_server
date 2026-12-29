use super::*;

// Observe the database lock rather than guessing when a second writer reached it.
pub(super) async fn blocked_by(connection: &mut sqlx::PgConnection) {
    loop {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        if blocked {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// A rebuild of the search index lets the row be read and locked, only not changed.
#[sqlx::test(migrations = false)]
async fn an_update_that_waits_too_long_says_so(
    options: sqlx::postgres::PgPoolOptions, connection: sqlx::postgres::PgConnectOptions,
) {
    let limited = connection.options([("lock_timeout", "300ms")]);
    let f = Fixture::new(options.connect_with(limited).await.unwrap()).await;
    f.define("item", vec![column("amount", "integer")]).await;
    let id = f.insert("item", vec![("amount", int(1))]).await;
    let source = table_source::load(f.pool.pool(), f.ids("item").await.1).await.unwrap();
    let mut rebuild = f.pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("LOCK TABLE {} IN SHARE MODE", source.physical_relation())))
        .execute(&mut *rebuild).await.unwrap();
    let error = f.try_update("item", id, vec![("amount", int(2))]).await.unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded, "{}", error.message());
    rebuild.rollback().await.unwrap();
    f.update("item", id, vec![("amount", int(2))]).await;
}

async fn edit(batch: &mut RowBatch<'_>, request: PutTableDataRequest) -> Result<(), Status> {
    batch
        .update(
            request,
            Uuid::nil(),
            "UTC",
            None,
            false,
            &[],
        )
        .await
}

async fn change(f: &Fixture, table: &str, id: i64) -> PutTableDataRequest {
    PutTableDataRequest {
        profile_name: PROFILE.into(),
        table_name: table.into(),
        id,
        data: [("amount".into(), int(7))].into(),
        expected_revision: f.revision(table, id).await,
    }
}

async fn save_during_edit(
    f: &Fixture,
    table: &str,
    script: &str,
    mut batch: RowBatch<'_>,
) -> Result<(), Status> {
    let save = f.formula(table, "total", script);
    tokio::pin!(save);
    tokio::select! {
        _ = &mut save => batch.commit().await,
        _ = blocked_by(batch.connection()) => {
            let committed = batch.commit().await;
            save.await;
            committed
        },
    }
}

#[sqlx::test(migrations = false)]
async fn a_formula_with_results_cannot_be_changed(pool: sqlx::PgPool) {
    use common::proto::kompress::table_script::GetTableScriptsRequest;

    let f = Fixture::new(pool).await;
    f.define("item", vec![column("amount", "int"), column("total", "int")]).await;
    let original = r#"(steel_get_column "amount")"#;
    f.formula("item", "total", original).await;
    let id = f.insert("item", vec![("amount", int(7))]).await;
    let revision = f.revision("item", id).await;
    let scripts = || crate::table_script::operations::get_table_scripts(&f.pool, GetTableScriptsRequest {
        profile_name: PROFILE.into(), table_name: "item".into(),
    });
    let before = scripts().await.unwrap();
    for (script, enforcement) in [
        (r#"(decimal-mul 2 (steel_get_column "amount"))"#, ScriptEnforcement::Strict),
        (original, ScriptEnforcement::Overridable),
    ] {
        let error = post_table_script(&f.pool, PostTableScriptRequest {
            table_definition_id: f.ids("item").await.1,
            target_column: "total".into(),
            script: script.into(),
            enforcement: enforcement.into(),
            ..Default::default()
        }).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-template-3e4de81f7f4b");
        assert_eq!(scripts().await.unwrap(), before);
        assert_eq!(f.revision("item", id).await, revision);
        assert_eq!(f.read("item", id, "total").await, "7");
    }
}

async fn source_edit(f: &Fixture, aggregate: bool) {
    let (source, reader, script) = if aggregate {
        f.define(
            "invoice",
            vec![column("name", "text"), column("total", "int")],
        )
        .await;
        f.define(
            "line",
            vec![column("invoice", "link(invoice)"), column("amount", "int")],
        )
        .await;
        let invoice = f.insert("invoice", vec![("name", text("I1"))]).await;
        let line = f
            .insert("line", vec![("invoice", link(invoice)), ("amount", int(3))])
            .await;
        (
            ("line", line),
            ("invoice", invoice),
            r#"(steel_related_aggregate "sum" "line" "amount" "line")"#,
        )
    } else {
        f.define("product", vec![column("amount", "int")]).await;
        f.define(
            "offer",
            vec![column("product", "link(product)"), column("total", "int")],
        )
        .await;
        let product = f.insert("product", vec![("amount", int(3))]).await;
        let offer = f.insert("offer", vec![("product", link(product))]).await;
        (
            ("product", product),
            ("offer", offer),
            r#"(steel_get_column "product" "amount")"#,
        )
    };
    let request = change(f, source.0, source.1).await;
    let mut batch = f.batch().await;
    edit(&mut batch, request.clone()).await.unwrap();
    let mut first = Some(save_during_edit(f, reader.0, script, batch).await);
    write_transaction::retry(|| {
        let committed = first.take();
        let request = request.clone();
        async move {
            if let Some(result) = committed {
                return result;
            }
            let mut batch = f.batch().await;
            edit(&mut batch, request).await?;
            batch.commit().await
        }
    })
    .await
    .unwrap();
    assert_eq!(f.read(reader.0, reader.1, "total").await, "7");
}

#[sqlx::test(migrations = false)]
async fn a_new_lookup_sees_an_uncommitted_source_edit(pool: sqlx::PgPool) {
    source_edit(&Fixture::new(pool).await, false).await;
}

#[sqlx::test(migrations = false)]
async fn a_new_sum_sees_an_uncommitted_source_edit(pool: sqlx::PgPool) {
    source_edit(&Fixture::new(pool).await, true).await;
}

#[sqlx::test(migrations = false)]
async fn a_formula_waiting_for_an_insert_sees_the_new_row(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define(
        "item",
        vec![column("amount", "int"), column("total", "int")],
    )
    .await;
    let mut batch = f.batch().await;
    let id = batch
        .insert(super::holds::row("item", vec![("amount", int(7))]))
        .await
        .unwrap();
    save_during_edit(
        &f,
        "item",
        r#"(decimal-mul 2 (steel_get_column "amount"))"#,
        batch,
    )
    .await
    .unwrap();
    assert_eq!(f.read("item", id, "total").await, "14");
}

async fn insert_during_save(
    f: &Fixture,
    parent: i64,
    save: impl std::future::Future<Output = Result<(), Status>>,
) {
    let mut first = Some(save);
    let id = write_transaction::retry(|| {
        let save = first.take();
        async move {
            let mut batch = f.batch().await;
            let id = batch.insert(super::holds::row("report", vec![("customer", link(parent))])).await?;
            // The first insert saw zero. The setting cannot see the uncommitted report.
            if let Some(save) = save {
                tokio::pin!(save);
                tokio::select! {
                    saved = &mut save => saved.unwrap(),
                    _ = blocked_by(batch.connection()) => {
                        let committed = batch.commit().await;
                        save.await.unwrap();
                        return committed.map(|()| id);
                    }
                }
            }
            batch.commit().await?;
            Ok(id)
        }
    })
    .await
    .unwrap();
    assert_eq!(f.read("report", id, "total").await, "10.00");
}

#[sqlx::test(migrations = false)]
async fn report_inserted_while_saving_column_postings_sees_the_reposted_sum(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("customer", vec![column("name", "text")]).await;
    f.define("wallet", vec![column("customer", "link(customer)"), balance("balance")]).await;
    f.define("report", vec![column("customer", "link(customer)"), money("total")]).await;
    f.formula(
        "report",
        "total",
        r#"(steel_related_aggregate "sum" "wallet" "balance" "customer")"#,
    )
    .await;
    let customer = f.insert("customer", vec![("name", text("Alice"))]).await;
    f.define("payment", vec![column("wallet", "link(wallet)"), money("amount")]).await;
    let wallet = f.insert("wallet", vec![("customer", link(customer))]).await;
    f.insert("payment", vec![("wallet", link(wallet)), ("amount", eur("10"))]).await;
    insert_during_save(&f, customer, try_posting(&f, "payment", "amount")).await;
}
