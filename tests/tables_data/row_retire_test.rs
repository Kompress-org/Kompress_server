use common::proto::kompress::table_definition::{
    ColumnDefinition, LinkMode, LinkedValueDefinition, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::{
    GetAdjacentTableDataRequest, GetTableDataByPositionRequest, GetTableDataCountRequest,
    GetTableDataRequest, ResolvedTableLinkStatus, RowIdDirection, RowNavigationMode,
};
use server::table_definition::lifecycle_policy::TableLifecyclePolicy;
use server::table_definition::post_table_definition;
use server::tables_data::row_locks::FreezeState;
use server::tables_data::{
    RowLifecycleOutcome, get_adjacent_table_data, get_table_data, get_table_data_by_position,
    get_table_data_count, retire_row, seal_row, unretire_row,
};
use tonic::Status;

use super::lifecycle_policy_test::{Fixture, assert_refused, column, copied, suffixed, text};
use crate::common::link_cell;

async fn retire(fixture: &Fixture, table: &str, id: i64) -> Result<RowLifecycleOutcome, Status> {
    retire_row(
        &fixture.pool,
        &fixture.profile,
        table,
        id,
        fixture.revision(table, id).await,
        None,
        "retired",
        &fixture.indexer,
    )
    .await
}

async fn restore(fixture: &Fixture, table: &str, id: i64) -> Result<RowLifecycleOutcome, Status> {
    unretire_row(
        &fixture.pool,
        &fixture.profile,
        table,
        id,
        fixture.revision(table, id).await,
        None,
        "restored",
        &fixture.indexer,
    )
    .await
}

async fn count(fixture: &Fixture, table: &str) -> i64 {
    get_table_data_count(
        &fixture.pool,
        GetTableDataCountRequest {
            profile_name: fixture.profile.clone(),
            table_name: table.into(),
        },
    )
    .await
    .unwrap()
    .count
}

async fn at_position(fixture: &Fixture, table: &str, position: i32) -> String {
    get_table_data_by_position(
        &fixture.pool,
        GetTableDataByPositionRequest {
            profile_name: fixture.profile.clone(),
            table_name: table.into(),
            position,
            record_id: 0,
            navigation_mode: RowNavigationMode::Position as i32,
        },
    )
    .await
    .unwrap()
    .data["id"]
        .clone()
}

#[tokio::test]
async fn retirement_restricts_descendants_and_new_references_until_restored() {
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)")]).await;
    f.define("parts", vec![column("line", "link(lines)"), column("name", "text")]).await;
    f.define("deliveries", vec![column("part", "link(parts)"), column("note", "text")]).await;
    for (table, owner) in [("lines", "order"), ("parts", "line")] {
        f.set_policy(table, TableLifecyclePolicy {
            owner_link_column: Some(owner.into()), ..Default::default()
        }).await.unwrap();
    }
    let order = f.post("orders", vec![("title", text("A"))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(order))]).await.unwrap();
    let part = f.post("parts", vec![("line", link_cell(line))]).await.unwrap();
    let separate = f.post("parts", vec![("line", link_cell(line))]).await.unwrap();
    let delivery = f.post("deliveries", vec![("part", link_cell(part))]).await.unwrap();
    retire(&f, "parts", separate).await.unwrap();
    assert_eq!(count(&f, "parts").await, 1);
    let revision = f.revision("parts", part).await;
    retire(&f, "orders", order).await.unwrap();
    assert_eq!(count(&f, "parts").await, 0);
    assert_eq!(count(&f, "lines").await, 0);
    assert_eq!(count(&f, "deliveries").await, 1);
    assert_eq!(f.revision("parts", part).await, revision);
    assert_refused(f.put("parts", part, vec![("name", text("edit"))]).await);
    assert_refused(f.post("deliveries", vec![("part", link_cell(part))]).await);
    assert_refused(restore(&f, "parts", separate).await);
    f.put("deliveries", delivery, vec![("note", text("existing link"))]).await.unwrap();
    assert_eq!(f.read("deliveries", delivery, "part").await, part.to_string());

    restore(&f, "orders", order).await.unwrap();
    assert_eq!(count(&f, "lines").await, 1);
    assert_eq!(count(&f, "parts").await, 1);
    assert_eq!(at_position(&f, "parts", 1).await, part.to_string());
    f.put("parts", part, vec![("name", text("active"))]).await.unwrap();
    f.post("deliveries", vec![("part", link_cell(part))]).await.unwrap();
    assert_refused(f.post("deliveries", vec![("part", link_cell(separate))]).await);
    restore(&f, "parts", separate).await.unwrap();
}

#[tokio::test]
async fn retired_rows_leave_navigation_and_restore_without_releasing_other_locks() {
    let fixture = Fixture::new().await;
    let table = suffixed("retirement");
    fixture.define(&table, vec![column("name", "text")]).await;
    let first = fixture
        .post(&table, vec![("name", text("First"))])
        .await
        .unwrap();
    let middle = fixture
        .post(&table, vec![("name", text("Middle"))])
        .await
        .unwrap();
    let last = fixture
        .post(&table, vec![("name", text("Last"))])
        .await
        .unwrap();
    fixture.freeze(&table, middle).await.unwrap();
    assert_eq!(count(&fixture, &table).await, 3);

    let retired = retire(&fixture, &table, middle).await.unwrap();
    assert!(retired.retired_at.is_some());
    assert_eq!(retired.freeze_state, FreezeState::Frozen);
    assert_refused(retire(&fixture, &table, middle).await);
    assert_refused(
        fixture
            .put(&table, middle, vec![("name", text("Edited"))])
            .await,
    );
    assert_refused(fixture.delete(&table, middle).await);
    assert_eq!(fixture.read(&table, middle, "name").await, "Middle");
    assert_eq!(count(&fixture, &table).await, 2);
    assert_eq!(
        fixture.unfreeze(&table, middle, "").await.unwrap(),
        FreezeState::Frozen
    );
    assert_eq!(count(&fixture, &table).await, 2);
    fixture.freeze(&table, middle).await.unwrap();
    assert_eq!(at_position(&fixture, &table, 2).await, last.to_string());
    let next = get_adjacent_table_data(
        &fixture.pool,
        GetAdjacentTableDataRequest {
            profile_name: fixture.profile.clone(),
            table_name: table.clone(),
            anchor_id: first,
            direction: RowIdDirection::Next as i32,
            navigation_mode: RowNavigationMode::Id as i32,
            anchor_position: 1,
        },
    )
    .await
    .unwrap();
    assert_eq!(next.row.unwrap().data["id"], last.to_string());

    let restored = restore(&fixture, &table, middle).await.unwrap();
    assert!(restored.retired_at.is_none());
    assert!(restored.row_revision > retired.row_revision);
    assert_eq!(restored.freeze_state, FreezeState::Frozen);
    assert_eq!(count(&fixture, &table).await, 3);
    assert_eq!(at_position(&fixture, &table, 2).await, middle.to_string());
    assert_refused(restore(&fixture, &table, middle).await);
    assert_eq!(
        fixture.unfreeze(&table, middle, "").await.unwrap(),
        FreezeState::Open
    );
}

#[tokio::test]
async fn retired_targets_resolve_existing_links_and_reject_new_links() {
    let fixture = Fixture::new().await;
    let customers = suffixed("retire_customers");
    let invoices = suffixed("retire_invoices");
    post_table_definition(
        &fixture.pool,
        PostTableDefinitionRequest {
            profile_name: fixture.profile.clone(),
            table_name: customers.clone(),
            columns: vec![column("name", "text")],
            row_display_columns: vec!["name".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let projection = |name: &str, link: &str, mode: LinkMode| ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: "name".into(),
            mode: mode as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    fixture
        .define(
            &invoices,
            vec![
                column("lookup_customer", &format!("link({customers})")),
                copied("copied_customer", &customers),
                projection("lookup_name", "lookup_customer", LinkMode::Lookup),
                projection("copied_name", "copied_customer", LinkMode::Copied),
                column("memo", "text"),
            ],
        )
        .await;
    let customer = fixture
        .post(&customers, vec![("name", text("Customer"))])
        .await
        .unwrap();
    let active = fixture
        .post(&customers, vec![("name", text("Active"))])
        .await
        .unwrap();
    let existing = fixture
        .post(
            &invoices,
            vec![
                ("lookup_customer", link_cell(customer)),
                ("copied_customer", link_cell(customer)),
            ],
        )
        .await
        .unwrap();
    let other = fixture
        .post(&invoices, vec![("lookup_customer", link_cell(active))])
        .await
        .unwrap();
    retire(&fixture, &customers, customer).await.unwrap();

    fixture
        .put(&invoices, existing, vec![("memo", text("edited"))])
        .await
        .unwrap();
    fixture
        .put(
            &invoices,
            existing,
            vec![
                ("lookup_customer", link_cell(customer)),
                ("copied_customer", link_cell(customer)),
            ],
        )
        .await
        .unwrap();
    let row = get_table_data(
        &fixture.pool,
        GetTableDataRequest {
            profile_name: fixture.profile.clone(),
            table_name: invoices.clone(),
            id: existing,
        },
    )
    .await
    .unwrap();
    for link in ["lookup_customer", "copied_customer"] {
        let resolved = &row.resolved_links[link];
        assert_eq!(resolved.status, ResolvedTableLinkStatus::Current as i32);
        assert!(
            resolved
                .saved
                .as_ref()
                .unwrap()
                .row_display_values
                .iter()
                .any(|value| value == "Customer")
        );
        assert_refused(
            fixture
                .post(&invoices, vec![(link, link_cell(customer))])
                .await,
        );
    }
    assert_eq!(row.data["lookup_name"], "Customer");
    assert_eq!(row.data["copied_name"], "Customer");
    assert_refused(
        fixture
            .put(
                &invoices,
                other,
                vec![("lookup_customer", link_cell(customer))],
            )
            .await,
    );
}

#[tokio::test]
async fn sealing_prevents_both_retirement_and_restoration() {
    let fixture = Fixture::new().await;
    let table = suffixed("retire_policy");
    fixture.define(&table, vec![column("name", "text")]).await;
    let active = fixture
        .post(&table, vec![("name", text("Active"))])
        .await
        .unwrap();
    let retired = fixture
        .post(&table, vec![("name", text("Retired"))])
        .await
        .unwrap();
    retire(&fixture, &table, retired).await.unwrap();
    for id in [active, retired] {
        seal_row(
            &fixture.pool,
            &fixture.profile,
            &table,
            id,
            fixture.revision(&table, id).await,
            None,
            "sealed",
        )
        .await
        .unwrap();
    }
    assert_refused(retire(&fixture, &table, active).await);
    assert_refused(restore(&fixture, &table, retired).await);
}

#[tokio::test]
async fn retiring_and_restoring_advance_the_row_revision_once() {
    let fixture = Fixture::new().await;
    let table = suffixed("retirement_revision");
    fixture.define(&table, vec![column("name", "text")]).await;
    let open = fixture
        .post(&table, vec![("name", text("Open"))])
        .await
        .unwrap();
    let frozen = fixture
        .post(&table, vec![("name", text("Frozen"))])
        .await
        .unwrap();
    fixture.freeze(&table, frozen).await.unwrap();

    // Whether or not retiring changes the row's freeze state.
    for id in [open, frozen] {
        let before = fixture.revision(&table, id).await;
        let retired = retire(&fixture, &table, id).await.unwrap();
        assert_eq!(retired.row_revision, before + 1);
        assert_eq!(fixture.revision(&table, id).await, before + 1);
        assert!(retired.retired_at.is_some());
        assert_eq!(retired.freeze_state, FreezeState::Frozen);

        let restored = restore(&fixture, &table, id).await.unwrap();
        assert_eq!(restored.row_revision, before + 2);
        assert_eq!(fixture.revision(&table, id).await, before + 2);
        assert!(restored.retired_at.is_none());
    }
    let retired_by: Option<uuid::Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT retired_by FROM {} WHERE id = $1",
        fixture.relation(&table)
    )))
    .bind(open)
    .fetch_one(&*fixture.pool)
    .await
    .unwrap();
    assert_eq!(retired_by, None);
    assert_eq!(
        restore(&fixture, &table, open)
            .await
            .map(|outcome| outcome.freeze_state)
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(fixture.read(&table, frozen, "name").await, "Frozen");
}
