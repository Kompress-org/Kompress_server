use sqlx::PgPool;

#[sqlx::test(migrations = false)]
async fn inventory_cannot_post_retained_accounting_obligations(pool: PgPool) {
    let fixture = super::accounting_tests::setup(&pool, false).await;
    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM journal_lines").fetch_one(&pool).await.unwrap();
    let error = super::recognition::apply(&pool, &super::operation_tests::context(&fixture), 1, "legacy-preview").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM journal_lines").fetch_one(&pool).await.unwrap();
    assert_eq!(before, after);
}
