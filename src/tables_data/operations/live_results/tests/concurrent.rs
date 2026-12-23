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

async fn edit(batch: &mut RowBatch<'_>, request: PutTableDataRequest) -> Result<(), Status> {
    batch
        .update(
            request,
            Uuid::nil(),
            "UTC",
            None,
            false,
            &[],
            ComputedValues::Server,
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
async fn old_snapshot_cannot_write_an_obsolete_formula(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define(
        "item",
        vec![column("amount", "int"), column("total", "int")],
    )
    .await;
    f.formula("item", "total", r#"(steel_get_column "amount")"#)
        .await;
    let id = f.insert("item", vec![("amount", int(0))]).await;
    let request = change(&f, "item", id).await;
    let mut batch = f.batch().await;
    sqlx::query("SELECT 1")
        .execute(batch.connection())
        .await
        .unwrap();
    // The existing zero stays zero, so saving the formula does not write the item.
    f.formula(
        "item",
        "total",
        r#"(decimal-mul 2 (steel_get_column "amount"))"#,
    )
    .await;
    let mut first = Some(batch);
    write_transaction::retry(|| {
        let started = first.take();
        let request = request.clone();
        let fixture = &f;
        async move {
            let mut batch = match started {
                Some(batch) => batch,
                None => fixture.batch().await,
            };
            edit(&mut batch, request).await?;
            batch.commit().await
        }
    })
    .await
    .unwrap();
    assert_eq!(f.read("item", id, "total").await, "14");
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
