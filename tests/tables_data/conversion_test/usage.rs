use super::*;
use common::proto::kompress::exchange_rates::{
    CustomRateUsageState as State, ListCustomRateUsageRequest, ListCustomRateUsageResponse,
    exchange_rate_service_server::ExchangeRateService,
};
use inherited::{from_owner, line, owned};
use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;
use server::tables_data::{freeze_row, retire_row, seal_row};

async fn list(
    f: &Fixture,
    rate: i64,
    after: (&str, i64),
) -> Result<ListCustomRateUsageResponse, tonic::Status> {
    let service = ExchangeRateServiceImpl {
        db_pool: f.pool.pool().clone(),
    };
    let request = ListCustomRateUsageRequest {
        profile_name: f.profile.clone(),
        custom_rate_record_id: rate,
        after_table_name: after.0.into(),
        after_record_id: after.1,
    };
    service
        .list_custom_rate_usage(authorized(f.actor, request))
        .await
        .map(tonic::Response::into_inner)
}

async fn shared(f: &Fixture) {
    let mut tax = converted_price("USD", "Sale");
    tax.name = "Tax".into();
    f.create(
        "quotes",
        vec![
            quote_date(),
            rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"),
            tax,
            column("Note", "text"),
        ],
    )
    .await
    .unwrap();
}

fn sale(rate: i64) -> Vec<(&'static str, CellValue)> {
    let mut data = quote_row("110.00");
    data.extend([
        ("Tax", money_cell("11.00", "USD")),
        ("Sale rate mode", text("rate")),
        ("Sale rate", link(rate)),
    ]);
    data
}

async fn deny(f: &Fixture, table: &str, action: &str) {
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, $2)",
    )
    .bind(server::auth::rbac::table_object(&f.profile, table))
    .bind(action)
    .execute(&f.pool)
    .await
    .unwrap();
    server::auth::rbac::reload(&f.pool).await.unwrap();
}

#[tokio::test]
#[serial_test::serial(db)]
async fn shared_proofs_follow_the_accepted_rate_only_after_confirmation() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    shared(&f).await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", sale(rate)).await.unwrap();
    let revision = f
        .put("quotes", id, revision, vec![("Note", text("Same proof"))])
        .await
        .unwrap();
    let names = load_display_to_physical_map(&f.pool, &f.profile, "quotes").await;
    let alias = &names["Quote date"];
    crate::common::set_single_column_alias(
        &f.pool,
        crate::common::SingleColumnAliasChange {
            profile_name: f.profile.clone(),
            table_name: "quotes".into(),
            old_column_name: "Price".into(),
            new_column_name: alias.clone(),
        },
    )
    .await
    .unwrap();
    let check = |page: &ListCustomRateUsageResponse, accepted, revision| {
        assert!(!page.has_more);
        let [row] = page.rows.as_slice() else {
            panic!("expected one current record")
        };
        assert_eq!(row.table_name, "quotes");
        assert_eq!((row.record_id, row.row_revision), (id, revision));
        assert_eq!(row.state(), State::Editable);
        let [price, tax] = row.amounts.as_slice() else {
            panic!("the amounts sharing a rate were split")
        };
        assert_eq!(&price.amount_column, alias);
        assert_eq!(tax.amount_column, "Tax");
        for amount in [price, tax] {
            assert_eq!(amount.rate_column, "Sale");
            assert!(amount.refreshable && !amount.inherit_owner_rate);
            assert_eq!(amount.custom_rate_version, accepted);
        }
    };
    let before = list(&f, rate, ("", 0)).await.unwrap();
    assert_eq!(before.current_rate_version, 1);
    check(&before, 1, revision);
    f.put(
        "custom_rates",
        rate,
        1,
        vec![(
            "foreign_units",
            CellValue {
                kind: Some(Kind::Decimal("2.20".into())),
            },
        )],
    )
    .await
    .unwrap();
    let changed = list(&f, rate, ("", 0)).await.unwrap();
    assert_eq!(changed.current_rate_version, 2);
    check(&changed, 1, revision);
    let request = f.review(id, revision, vec![], &["Sale"]);
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 2);
    assert_eq!(list(&f, rate, ("", 0)).await.unwrap(), changed);
    assert_eq!(f.conversion_count().await, 2);
    let revision = f.apply(request, preview).await.unwrap();
    let refreshed = list(&f, rate, ("", 0)).await.unwrap();
    check(&refreshed, 2, revision);
    assert_eq!(f.conversion_count().await, 4);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn inaccessible_tables_do_not_contribute_rows_or_continuation() {
    let f = Fixture::new().await;
    shared(&f).await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    f.post("quotes", sale(rate)).await.unwrap();
    assert_eq!(
        list(&f, rate, ("", 0)).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    f.grant_rates().await;
    for after in [("", 1), ("quotes", 0), ("quotes", -1), (" ", 1)] {
        assert_eq!(
            list(&f, rate, after).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    assert_eq!(
        list(&f, 0, ("", 0)).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(
        list(&f, i64::MAX, ("", 0)).await.unwrap_err().code(),
        Code::NotFound
    );
    let unused = f.custom("2026-10-30", "USD", "1.10").await;
    assert!(list(&f, unused, ("", 0)).await.unwrap().rows.is_empty());
    deny(&f, "quotes", "deny_update").await;
    let page = list(&f, rate, ("", 0)).await.unwrap();
    assert_eq!(page.rows[0].state(), State::ReadOnly);
    assert!(
        page.rows[0]
            .amounts
            .iter()
            .all(|amount| !amount.refreshable)
    );
    deny(&f, "quotes", "deny_read").await;
    let hidden = list(&f, rate, ("", 0)).await.unwrap();
    assert!(hidden.rows.is_empty() && !hidden.has_more);
    deny(&f, "custom_rates", "deny_read").await;
    assert_eq!(
        list(&f, rate, ("", 0)).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test]
#[serial_test::serial(db)]
async fn inherited_proofs_follow_owner_locks_seals_and_retirement() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    shared(&f).await;
    owned(&f, "items", from_owner("Sale", "USD", "Sale"))
        .await
        .unwrap();
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    let (parent, revision) = f.post("quotes", sale(rate)).await.unwrap();
    let (child, _) = f.post("items", line(parent, "55.00")).await.unwrap();
    let page = list(&f, rate, ("", 0)).await.unwrap();
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.rows[0].table_name, "items");
    assert_eq!(page.rows[0].record_id, child);
    assert_eq!(page.rows[0].state(), State::ReadOnly);
    assert!(page.rows[0].amounts[0].inherit_owner_rate);
    assert!(!page.rows[0].amounts[0].refreshable);
    let frozen = freeze_row(
        &f.pool,
        &f.profile,
        "quotes",
        parent,
        revision,
        Some(f.actor),
        "Hold",
    )
    .await
    .unwrap();
    let page = list(&f, rate, ("", 0)).await.unwrap();
    assert_eq!(page.rows.len(), 2);
    assert!(page.rows.iter().all(|row| row.state() == State::Locked));
    assert!(
        page.rows
            .iter()
            .flat_map(|r| &r.amounts)
            .all(|a| !a.refreshable)
    );
    seal_row(
        &f.pool,
        &f.profile,
        "quotes",
        parent,
        frozen.row_revision,
        Some(f.actor),
        "Final",
    )
    .await
    .unwrap();
    let (retired, revision) = f.post("quotes", sale(rate)).await.unwrap();
    f.post("items", line(retired, "55.00")).await.unwrap();
    retire_row(
        &f.pool,
        &f.profile,
        "quotes",
        retired,
        revision,
        Some(f.actor),
        "Retire",
        &f.service.indexer_tx,
    )
    .await
    .unwrap();
    let page = list(&f, rate, ("", 0)).await.unwrap();
    assert_eq!(page.rows.len(), 2);
    assert!(page.rows.iter().all(|row| row.state() == State::Sealed));
    let after_child = list(&f, rate, ("items", child)).await.unwrap();
    assert_eq!(after_child.rows, page.rows[1..]);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn paging_counts_live_records_not_amounts_or_versions() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    shared(&f).await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    let (deleted, revision) = f.post("quotes", sale(rate)).await.unwrap();
    server::tables_data::delete_table_data(
        &f.pool,
        common::proto::kompress::tables_data::DeleteTableDataRequest {
            profile_name: f.profile.clone(),
            table_name: "quotes".into(),
            record_id: deleted,
            expected_revision: revision,
        },
        &f.service.indexer_tx,
        Some(f.actor),
    )
    .await
    .unwrap();
    let mut ids = Vec::new();
    for _ in 0..100 {
        ids.push(f.post("quotes", sale(rate)).await.unwrap().0);
    }
    f.put(
        "custom_rates",
        rate,
        1,
        vec![(
            "foreign_units",
            CellValue {
                kind: Some(Kind::Decimal("2.20".into())),
            },
        )],
    )
    .await
    .unwrap();
    let last = f.post("quotes", sale(rate)).await.unwrap().0;
    let first = list(&f, rate, ("", 0)).await.unwrap();
    assert!(first.has_more);
    assert_eq!(
        first.rows.iter().map(|r| r.record_id).collect::<Vec<_>>(),
        ids
    );
    assert!(
        first
            .rows
            .iter()
            .all(|r| r.amounts.len() == 2 && r.amounts.iter().all(|a| a.custom_rate_version == 1))
    );
    let next = list(&f, rate, ("quotes", ids[99])).await.unwrap();
    assert!(!next.has_more);
    assert_eq!(next.rows.len(), 1);
    assert_eq!(next.rows[0].record_id, last);
    assert_eq!(next.rows[0].amounts.len(), 2);
    assert!(
        next.rows[0]
            .amounts
            .iter()
            .all(|a| a.custom_rate_version == 2)
    );
}

#[tokio::test]
#[serial_test::serial(db)]
async fn locking_one_proof_blocks_the_shared_selector_only() {
    use server::tables_data::row_locks::{RowLockLevel, RowLockSpec, acquire_row_lock};

    let f = Fixture::new().await;
    f.grant_rates().await;
    let mut tax = converted_price("USD", "Sale");
    tax.name = "Tax".into();
    let mut fee = converted_price("USD", "Payment");
    fee.name = "Fee".into();
    f.create(
        "quotes",
        vec![
            quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"), tax,
            rate("Payment", "USD", "EUR"), fee,
        ],
    )
    .await
    .unwrap();
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    let mut data = sale(rate);
    data.extend([
        ("Fee", money_cell("5.00", "USD")),
        ("Payment rate mode", text("rate")),
        ("Payment rate", link(rate)),
    ]);
    let (id, _) = f.post("quotes", data).await.unwrap();
    let names = load_display_to_physical_map(&f.pool, &f.profile, "quotes").await;
    let table = sqlx::query_scalar(
        "SELECT id FROM active_table_definitions
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND table_name = 'quotes'",
    )
    .bind(&f.profile)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    let source = server::catalog::shared::table_source::load(&*f.pool, table)
        .await
        .unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    acquire_row_lock(
        &mut tx,
        &source,
        source.schema_id,
        table,
        id,
        RowLockSpec {
            owner_module: "test".into(),
            owner_ref: "tax".into(),
            lock_level: RowLockLevel::Columns,
            locked_columns: vec![names["Tax in EUR conversion"].clone()],
            locked_by: Some(f.actor),
            reason: "Tax reviewed".into(),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let page = list(&f, rate, ("", 0)).await.unwrap();
    assert_eq!(page.rows[0].state(), State::Editable);
    assert_eq!(
        page.rows[0]
            .amounts
            .iter()
            .map(|a| (a.amount_column.as_str(), a.refreshable))
            .collect::<Vec<_>>(),
        [("Price", false), ("Tax", false), ("Fee", true)]
    );
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_custom_quote_on_a_header_without_money_appears_once_and_can_be_refreshed() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR")]).await.unwrap();
    let custom = f.custom("2026-11-02", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-11-02")),
        ("Sale rate mode", text("rate")),
        ("Sale rate", link(custom)),
    ]).await.unwrap();
    let original = f.acceptance("quotes", id, "Sale").await.unwrap();
    f.put("custom_rates", custom, 1, vec![("foreign_units", crate::common::decimal_cell("2.20"))]).await.unwrap();
    let before = list(&f, custom, ("", 0)).await.unwrap();
    assert_eq!(before.current_rate_version, 2);
    assert_eq!(before.rows.len(), 1);
    let row = &before.rows[0];
    assert_eq!(row.record_id, id);
    assert_eq!(row.state(), State::Editable);
    assert_eq!(row.amounts.len(), 1);
    let selected = &row.amounts[0];
    assert_eq!(selected.rate_column, "Sale");
    assert!(selected.amount_column.is_empty() && selected.refreshable && !selected.inherit_owner_rate);
    assert_eq!(selected.custom_rate_version, 1);

    let request = f.review(id, revision, vec![], &[&selected.rate_column]);
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 1);
    let change = &preview.conversions[0];
    assert!(change.amount_column.is_empty());
    assert_eq!(change.before_rate.as_ref().unwrap().custom_rate_version, Some(1));
    assert_eq!(change.after_rate.as_ref().unwrap().custom_rate_version, Some(2));
    assert!(!preview.changes.iter().any(|change| change.column == "Sale"));
    assert_eq!(list(&f, custom, ("", 0)).await.unwrap(), before);
    assert_eq!(f.acceptance("quotes", id, "Sale").await, Some(original));

    let updated = f.apply(request, preview).await.unwrap();
    let after = list(&f, custom, ("", 0)).await.unwrap();
    assert_eq!(after.rows.len(), 1);
    assert_eq!(after.rows[0].row_revision, updated);
    assert_eq!(after.rows[0].amounts[0].custom_rate_version, 2);
    assert_ne!(f.acceptance("quotes", id, "Sale").await.unwrap(), original);
    assert_eq!(f.conversion_count().await, 0);
}
