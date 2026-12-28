use common::proto::kompress::common::{CellValue as Value, CellWrite, cell_value::Kind};
use common::proto::kompress::table_definition::{
    ColumnDefinition, CopyProfileRequest, LedgerPostingDefinition, LedgerPostingDirection,
    LinkMode, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::{
    SaveRowVersionRequest, DeleteTableDataRequest, GetTableDataRequest, GetTableDataVersionRequest,
    PostTableDataRequest, PutTableDataRequest, ResolvedTableLinkStatus,
};
use server::catalog::shared::table_resolution::{ResolvedTable, resolve_visible_table};
use server::db::DatabaseContext;
use server::ledgers::numeric::{ColumnLedgerEntry, get_column_ledger_entry, get_current_quantity};
use server::table_definition::lifecycle_policy::{
    ProfileApprovalPolicy, TableLifecyclePolicy,
};
use server::table_definition::{
    copy_profile, load_table_lifecycle_policy, post_table_definition, set_table_lifecycle_policy,
};
use server::tables_data::row_locks::FreezeState;
use server::tables_data::{
    delete_table_data, freeze_row, get_table_data, post_table_data, put_table_data,
    row_version_ledger_entry_ids, save_row_version, unfreeze_row,
};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::common::{
    SingleColumnAliasChange, link_cell, set_single_column_alias, setup_isolated_db,
    test_profile_name,
};

type Indexer = mpsc::Sender<server::search::IndexCommand>;

pub(super) fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

pub(super) fn copied(name: &str, target: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: LinkMode::Copied as i32,
        ..column(name, &format!("link({target})"))
    }
}

pub(super) fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

pub(super) fn integer(value: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(value)),
    }
}

pub(super) fn suffixed(name: &str) -> String {
    format!("{name}_{}", &Uuid::new_v4().simple().to_string()[..8])
}

#[tokio::test]
async fn script_mode_survives_equal_values_until_an_explicit_reset() {
    use crate::common::{automatic_cell, manual_cell};
    use common::proto::kompress::tables_data::OverrideSource;
    let f = Fixture::new().await;
    let table = suffixed("quotes");
    f.define(&table, vec![column("base", "int"), column("discount", "int")]).await;
    server::table_script::post_table_script(&f.pool, common::proto::kompress::table_script::PostTableScriptRequest {
        table_definition_id: f.table_id(&f.profile, &table).await,
        target_column: "discount".into(), script: r#"(steel_get_column "base")"#.into(),
        enforcement: common::blueprint::ScriptEnforcement::Overridable.to_proto(),
        ..Default::default()
    }).await.unwrap();
    for input in [None, Some(automatic_cell())] {
        let mut data = vec![("base", CellWrite::from(integer(10)))];
        if let Some(value) = input {
            data.push(("discount", value));
        }
        let automatic = f.post(&table, data).await.unwrap();
        assert_eq!(f.read(&table, automatic, "discount").await, "10");
        f.put(&table, automatic, vec![("base", integer(11))]).await.unwrap();
        assert_eq!(f.read(&table, automatic, "discount").await, "11");
    }
    let empty = || Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) };
    let id = f.post(&table, vec![("base", integer(15).into()), ("DISCOUNT", manual_cell(integer(15)))]).await.unwrap();
    let read = || get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: table.clone(), id,
    });
    let row = read().await.unwrap();
    assert_eq!(row.value_overrides.len(), 1);
    assert_eq!(row.value_overrides[0].source(), OverrideSource::Script);
    for base in [20, 15, 25, 15] {
        f.put(&table, id, vec![("base", integer(base))]).await.unwrap();
        let row = read().await.unwrap();
        assert_eq!(row.data["discount"], "15");
        assert_eq!(row.value_overrides[0].expected_value, base.to_string());
    }
    for invalid in [CellWrite::from(integer(15)), integer(14).into(), empty().into(), CellWrite::default()] {
        assert_code(f.post(&table, vec![("base", integer(15).into()), ("discount", invalid.clone())]).await, Code::InvalidArgument);
        assert_code(f.put(&table, id, vec![("discount", invalid)]).await, Code::InvalidArgument);
    }
    for instruction in [automatic_cell(), manual_cell(integer(15))] {
        assert_code(f.put(&table, id, vec![("base", instruction)]).await, Code::InvalidArgument);
    }
    let revision = f.revision(&table, id).await;
    f.put(&table, id, vec![("discount", automatic_cell())]).await.unwrap();
    assert!(read().await.unwrap().value_overrides.is_empty());
    assert!(f.revision(&table, id).await > revision);
    f.put(&table, id, vec![("discount", manual_cell(empty()))]).await.unwrap();
    f.put(&table, id, vec![("base", integer(18))]).await.unwrap();
    let row = read().await.unwrap();
    assert_eq!(row.data["discount"], "");
    assert_eq!(row.value_overrides[0].expected_value, "18");
    f.put(&table, id, vec![("discount", automatic_cell())]).await.unwrap();
    let row = read().await.unwrap();
    assert!(row.value_overrides.is_empty());
    assert_eq!(row.data["discount"], "18");
    f.put(&table, id, vec![("discount", manual_cell(integer(18)))]).await.unwrap();
    assert_eq!(read().await.unwrap().value_overrides.len(), 1);
}

fn assert_code<T: std::fmt::Debug>(result: Result<T, Status>, code: Code) {
    let error = result.expect_err("the write must be refused");
    assert_eq!(error.code(), code, "{error:?}");
}

pub(super) fn assert_refused<T: std::fmt::Debug>(result: Result<T, Status>) {
    assert_code(result, Code::FailedPrecondition);
}

pub(super) struct Fixture {
    pub(super) pool: DatabaseContext,
    pub(super) profile: String,
    pub(super) indexer: Indexer,
    _indexer_rx: mpsc::Receiver<server::search::IndexCommand>,
}

impl Fixture {
    pub(super) async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        let (indexer, _indexer_rx) = mpsc::channel(256);
        Self {
            pool,
            profile,
            indexer,
            _indexer_rx,
        }
    }

    pub(super) async fn define(&self, table: &str, columns: Vec<ColumnDefinition>) {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn table_revision(&self, profile: &str, table: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT definition.row_revision FROM table_definitions definition \
             JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
             WHERE schema_meta.name = $1 AND definition.table_name = $2",
        )
        .bind(profile)
        .bind(table)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn table_id(&self, profile: &str, table: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT definition.id FROM table_definitions definition \
             JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
             WHERE schema_meta.name = $1 AND definition.table_name = $2",
        )
        .bind(profile)
        .bind(table)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    pub(super) async fn set_policy(
        &self,
        table: &str,
        policy: TableLifecyclePolicy,
    ) -> Result<TableLifecyclePolicy, Status> {
        let expected = self.table_revision(&self.profile, table).await;
        set_table_lifecycle_policy(&self.pool, &self.profile, table, policy, expected)
            .await
            .map(|(policy, _)| policy)
    }

    async fn policy(&self, profile: &str, table: &str) -> TableLifecyclePolicy {
        let id = self.table_id(profile, table).await;
        load_table_lifecycle_policy(&*self.pool, id).await.unwrap()
    }

    pub(super) async fn post(&self, table: &str, data: Vec<(&str, impl Into<CellWrite>)>) -> Result<i64, Status> {
        post_table_data(
            &self.pool,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                data: data
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value.into()))
                    .collect(),
            },
            &self.indexer,
        )
        .await
        .map(|response| response.inserted_id)
    }

    pub(super) async fn put(&self, table: &str, id: i64, data: Vec<(&str, impl Into<CellWrite>)>) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        put_table_data(
            &self.pool,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                data: data
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value.into()))
                    .collect(),
                expected_revision,
            },
            &self.indexer,
        )
        .await
        .map(|_| ())
    }

    pub(super) async fn delete(&self, table: &str, id: i64) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        delete_table_data(
            &self.pool,
            DeleteTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                record_id: id,
                expected_revision,
            },
            &self.indexer,
            None,
        )
        .await
        .map(|_| ())
    }

    pub(super) async fn snapshot(&self, table: &str, id: i64) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        save_row_version(
            &self.pool,
            SaveRowVersionRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                expected_revision,
            },
            Uuid::nil(),
        )
        .await
        .map(|_| ())
    }

    pub(super) async fn freeze(&self, table: &str, id: i64) -> Result<FreezeState, Status> {
        let expected_revision = self.revision(table, id).await;
        freeze_row(
            &self.pool,
            &self.profile,
            table,
            id,
            expected_revision,
            None,
            "issued",
        )
        .await
        .map(|outcome| outcome.freeze_state)
    }

    pub(super) async fn unfreeze(&self, table: &str, id: i64, reason: &str) -> Result<FreezeState, Status> {
        let expected_revision = self.revision(table, id).await;
        unfreeze_row(
            &self.pool,
            &self.profile,
            table,
            id,
            expected_revision,
            None,
            reason,
        )
        .await
        .map(|outcome| outcome.freeze_state)
    }

    pub(super) async fn read(&self, table: &str, id: i64, column: &str) -> String {
        get_table_data(
            &self.pool,
            GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
            },
        )
        .await
        .unwrap()
        .data[column]
            .clone()
    }

    pub(super) fn relation(&self, table: &str) -> String {
        format!("\"{}\".\"{}\"", self.profile, table)
    }

    async fn scalar(&self, table: &str, id: i64, expression: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {expression} FROM {} WHERE id = $1",
            self.relation(table)
        )))
        .bind(id)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    pub(super) async fn revision(&self, table: &str, id: i64) -> i64 {
        self.scalar(table, id, "row_revision").await
    }

    async fn version(&self, table: &str, id: i64) -> i64 {
        self.scalar(table, id, "version").await
    }

    async fn freeze_state(&self, table: &str, id: i64) -> String {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT freeze_state FROM {} WHERE id = $1",
            self.relation(table)
        )))
        .bind(id)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    /// The version numbers saved for the row, in order.
    async fn saved_versions(&self, table: &str, id: i64) -> Vec<i64> {
        let table_definition_id = self.table_id(&self.profile, table).await;
        sqlx::query_scalar(
            "SELECT version_number FROM table_row_versions \
             WHERE table_definition_id = $1 AND source_row_id = $2 ORDER BY version_number",
        )
        .bind(table_definition_id)
        .bind(id)
        .fetch_all(&*self.pool)
        .await
        .unwrap()
    }

    async fn physical(&self, table: &str, alias: &str) -> String {
        let table_definition_id = self.table_id(&self.profile, table).await;
        sqlx::query_scalar(
            "SELECT physical_name FROM table_definition_columns \
             WHERE table_definition_id = $1 AND display_name = $2",
        )
        .bind(table_definition_id)
        .bind(alias)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }
}

pub(super) fn owned_by(alias: &str) -> TableLifecyclePolicy {
    TableLifecyclePolicy { owner_link_column: Some(alias.into()), ..Default::default() }
}

pub(super) fn projected(name: &str, link: &str, source: &str, mode: LinkMode) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(common::proto::kompress::table_definition::LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
            mode: mode as i32,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn suspended_lookup_keeps_current_values_nulls_and_labels_without_replacing_copied_pins() {
    let f = Fixture::new().await;
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: f.profile.clone(),
        table_name: "customers".into(),
        columns: vec![column("city", "text"), column("district", "text")],
        row_display_columns: vec!["city".into()],
        ..Default::default()
    }).await.unwrap();
    f.define("orders", vec![
        column("customer", "link(customers)"),
        projected("address", "customer", "city", LinkMode::Lookup),
        projected("original", "customer", "city", LinkMode::Copied),
        projected("area", "customer", "district", LinkMode::Lookup),
        column("note", "text"),
    ]).await;
    let customer = f.post("customers", vec![("city", text("Bratislava"))]).await.unwrap();
    let other = f.post("customers", vec![("city", text("Vienna"))]).await.unwrap();
    let order = f.post("orders", vec![("customer", link_cell(customer))]).await.unwrap();
    let live = f.post("orders", vec![("customer", link_cell(customer))]).await.unwrap();
    f.put("customers", customer, vec![("city", text("Prague"))]).await.unwrap();
    let version = f.version("customers", customer).await;
    f.put("orders", order, vec![("note", text("edited"))]).await.unwrap();
    f.freeze("orders", order).await.unwrap();
    assert_eq!(f.version("customers", customer).await, version);
    f.put("customers", customer, vec![("city", text("Brno")), ("district", text("Centre"))]).await.unwrap();
    assert_refused(f.put("orders", order, vec![("customer", link_cell(other))]).await);
    let suspended = get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "orders".into(), id: order,
    }).await.unwrap();
    assert!(suspended.lookups_suspended);
    assert_eq!(suspended.data["address"], "Prague");
    assert_eq!(suspended.data["original"], "Bratislava");
    assert_eq!(suspended.data["area"], "");
    let saved = suspended.resolved_links["customer"].saved.as_ref().unwrap();
    assert_eq!(saved.version, version);
    assert_eq!(saved.row_display_values, ["Prague"]);
    assert_eq!(saved.data["city"], "Prague");
    assert_eq!(f.read("orders", live, "address").await, "Brno");
    let held_version = f.version("orders", order).await;
    f.age_tree("orders", order).await;
    crate::common::reviewed_unlock(&f.pool, &f.profile, "orders", order, f.revision("orders", order).await, false).await;
    assert_eq!(f.version("orders", order).await, held_version + 1);
    assert_eq!(f.read("orders", order, "address").await, "Brno");
    assert_eq!(f.read("orders", order, "area").await, "Centre");
    assert_eq!(f.read("orders", order, "original").await, "Bratislava");
    f.replace_link("orders", order, "customer", other, None).await;
    assert_eq!(f.read("orders", order, "address").await, "Vienna");
    let old = f.saved_row("orders", order, held_version).await;
    assert!(!old.lookups_suspended);
    assert!(!old.data.contains_key("$suspended_lookups"));
    assert_eq!(old.data["address"], "Prague");
    assert_eq!(old.data["area"], "");
    assert_eq!(old.resolved_links["customer"].saved.as_ref().unwrap().row_display_values, ["Prague"]);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn retirement_and_sealing_suspend_nested_owned_lookups_without_locking_references() {
    let f = Fixture::new().await;
    f.define("cities", vec![column("name", "text")]).await;
    f.define("customers", vec![column("city", "link(cities)")]).await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)")]).await;
    f.define("parts", vec![
        column("line", "link(lines)"), column("customer", "link(customers)"),
        projected("city", "customer", "city", LinkMode::Lookup),
        projected("address", "city", "name", LinkMode::Lookup),
    ]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("parts", owned_by("line")).await.unwrap();
    let a = f.post("cities", vec![("name", text("Bratislava"))]).await.unwrap();
    let b = f.post("cities", vec![("name", text("Prague"))]).await.unwrap();
    let customer = f.post("customers", vec![("city", link_cell(a))]).await.unwrap();
    let order = f.post("orders", vec![("title", text("A"))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(order))]).await.unwrap();
    let part = f.post("parts", vec![("line", link_cell(line)), ("customer", link_cell(customer))]).await.unwrap();
    server::tables_data::retire_row(
        &f.pool, &f.profile, "orders", order, f.revision("orders", order).await, None, "inactive", &f.indexer,
    ).await.unwrap();
    f.put("customers", customer, vec![("city", link_cell(b))]).await.unwrap();
    f.put("cities", a, vec![("name", text("Vienna"))]).await.unwrap();
    assert_eq!(f.read("parts", part, "city").await, a.to_string());
    assert_eq!(f.read("parts", part, "address").await, "Bratislava");
    crate::common::reviewed_unlock(&f.pool, &f.profile, "orders", order, f.revision("orders", order).await, true).await;
    assert_eq!(f.read("parts", part, "city").await, b.to_string());
    assert_eq!(f.read("parts", part, "address").await, "Prague");
    crate::common::seal_test_rows(&f.pool, &f.profile, "orders", &[order]).await;
    f.put("cities", b, vec![("name", text("Budapest"))]).await.unwrap();
    assert_eq!(f.read("parts", part, "address").await, "Prague");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn ownership_is_explicit_and_never_orphans_live_rows() {
    let f = Fixture::new().await;
    let (orders, lines) = invoices_and_lines(&f).await;
    let first = f.post(&orders, vec![("title", text("A"))]).await.unwrap();
    let second = f.post(&orders, vec![("title", text("B"))]).await.unwrap();
    let line = f.post(&lines, vec![("memo", text("unassigned"))]).await.unwrap();
    assert_code(f.set_policy(&lines, owned_by("memo")).await, Code::InvalidArgument);
    assert_refused(f.set_policy(&lines, owned_by("invoice")).await);
    assert!(f.policy(&f.profile, &lines).await.is_default());

    f.put(&lines, line, vec![("invoice", link_cell(first))]).await.unwrap();
    f.freeze(&orders, first).await.unwrap();
    assert_refused(f.set_policy(&lines, owned_by("invoice")).await);
    assert!(f.policy(&f.profile, &lines).await.is_default());
    f.unfreeze(&orders, first, "allow adopting lines").await.unwrap();
    f.set_policy(&lines, owned_by("INVOICE")).await.unwrap();
    assert_refused(f.set_policy(&lines, TableLifecyclePolicy::default()).await);
    assert_refused(f.post(&lines, vec![("memo", text("missing"))]).await);
    assert!(f.post(&lines, vec![("invoice", link_cell(i64::MAX))]).await.is_err());
    let empty = Value { kind: Some(Kind::Empty(Default::default())) };
    assert!(f.put(&lines, line, vec![("invoice", empty)]).await.is_err());
    f.put(&lines, line, vec![("memo", text("still assigned"))]).await.unwrap();
    assert_refused(f.delete(&orders, first).await);

    f.freeze(&orders, first).await.unwrap();
    assert_refused(f.put(&lines, line, vec![("invoice", link_cell(second))]).await);
    assert_refused(f.delete(&lines, line).await);
    f.unfreeze(&orders, first, "reopen").await.unwrap();
    f.freeze(&orders, second).await.unwrap();
    assert_refused(f.put(&lines, line, vec![("invoice", link_cell(second))]).await);
    f.unfreeze(&orders, second, "reopen").await.unwrap();
    f.freeze(&lines, line).await.unwrap();
    assert_refused(f.put(&lines, line, vec![("invoice", link_cell(second))]).await);
    f.unfreeze(&lines, line, "reopen").await.unwrap();
    f.move_owned(&lines, line, "invoice", &orders, second).await;
    assert_eq!(f.read(&lines, line, "invoice").await, second.to_string());
    f.delete(&orders, first).await.unwrap();
    assert!(f.post(&lines, vec![("invoice", link_cell(first))]).await.is_err());
    f.delete(&lines, line).await.unwrap();
    f.set_policy(&lines, TableLifecyclePolicy::default()).await.unwrap();
    f.post(&lines, vec![("memo", text("ordinary again"))]).await.unwrap();
}

#[tokio::test]
async fn nested_owners_use_live_ids_even_when_copied_links_pin_an_earlier_version() {
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("cards", vec![column("name", "text")]).await;
    let mut order = copied("C.Zakazky", "orders");
    let mut card = column("C.Karty", "link(cards)");
    order.required = true;
    card.required = true;
    f.define("items", vec![order, card, column("note", "text")]).await;
    f.define("parts", vec![column("item", "link(items)")]).await;
    assert!(f.policy(&f.profile, "items").await.owner_link_column.is_none());
    f.set_policy("items", owned_by("C.Zakazky")).await.unwrap();
    f.set_policy("parts", owned_by("item")).await.unwrap();
    let owner = f.post("orders", vec![("title", text("before"))]).await.unwrap();
    let reference = f.post("cards", vec![("name", text("stock"))]).await.unwrap();
    let item = f.post("items", vec![
        ("C.Zakazky", link_cell(owner)), ("C.Karty", link_cell(reference)),
    ]).await.unwrap();
    assert_refused(f.set_policy("items", owned_by("C.Karty")).await);
    f.freeze("cards", reference).await.unwrap();
    f.put("items", item, vec![("note", text("reference only"))]).await.unwrap();
    f.put("orders", owner, vec![("title", text("after"))]).await.unwrap();
    assert_eq!(f.version("orders", owner).await, 2);
    assert_refused(f.delete("orders", owner).await);
    let part = f.post("parts", vec![("item", link_cell(item))]).await.unwrap();
    assert_refused(f.delete("items", item).await);
    f.delete("parts", part).await.unwrap();
    f.delete("items", item).await.unwrap();
}

#[tokio::test]
async fn an_owner_lock_protects_grandchildren_and_both_sides_of_moves() {
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)")]).await;
    f.define("parts", vec![column("line", "link(lines)"), column("note", "text")]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("parts", owned_by("line")).await.unwrap();
    let a = f.post("orders", vec![("title", text("A"))]).await.unwrap();
    let b = f.post("orders", vec![("title", text("B"))]).await.unwrap();
    let first = f.post("lines", vec![("order", link_cell(a))]).await.unwrap();
    let second = f.post("lines", vec![("order", link_cell(b))]).await.unwrap();
    let part = f.post("parts", vec![("line", link_cell(first))]).await.unwrap();
    let other = f.post("parts", vec![("line", link_cell(second))]).await.unwrap();
    let separate = f.post("parts", vec![("line", link_cell(first))]).await.unwrap();
    f.freeze("parts", separate).await.unwrap();
    f.freeze("orders", a).await.unwrap();

    assert_refused(f.post("parts", vec![("line", link_cell(first))]).await);
    assert_refused(f.put("parts", part, vec![("note", text("edit"))]).await);
    assert_refused(f.delete("parts", part).await);
    assert_refused(f.put("parts", part, vec![("line", link_cell(second))]).await);
    assert_refused(f.put("parts", other, vec![("line", link_cell(first))]).await);
    assert_refused(f.snapshot("parts", part).await);
    assert_refused(f.freeze("parts", part).await);
    assert_refused(f.unfreeze("parts", separate, "reopen").await);
    f.put("parts", other, vec![("note", text("unrelated"))]).await.unwrap();
    assert!(f.saved_versions("parts", part).await.is_empty());

    f.unfreeze("orders", a, "reopen").await.unwrap();
    f.put("parts", part, vec![("note", text("allowed"))]).await.unwrap();
    assert_refused(f.put("parts", separate, vec![("note", text("still locked"))]).await);
    f.unfreeze("parts", separate, "independent").await.unwrap();
    crate::common::seal_test_rows(&f.pool, &f.profile, "orders", &[a]).await;
    assert_refused(f.put("parts", part, vec![("note", text("sealed"))]).await);
    assert_refused(f.put("parts", part, vec![("line", link_cell(second))]).await);
}

#[tokio::test]
async fn delivery_can_reference_a_locked_line_but_cannot_post_into_its_owned_stock() {
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("lines", vec![column("order", "link(orders)"), column("ordered", "int")]).await;
    f.define("materials", vec![
        column("line", "link(lines)"),
        ColumnDefinition { quantity_ledger: true, ..column("stock", "int") },
    ]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    f.set_policy("materials", owned_by("line")).await.unwrap();
    f.define("deliveries", vec![
        column("line", "link(lines)"),
        ColumnDefinition { quantity_ledger: true, ..column("delivered", "int") },
    ]).await;
    for (table, link, target, balance) in [
        ("moves", "material", "materials", "stock"),
        ("receipts", "delivery", "deliveries", "delivered"),
    ] {
        f.define(table, vec![
            column(link, &format!("link({target})")),
            ColumnDefinition {
                ledger_postings: vec![LedgerPostingDefinition {
                    link_column: link.into(),
                    target_column: balance.into(),
                    date_column: String::new(),
                    direction: LedgerPostingDirection::Add.into(),
                }],
                ..column("quantity", "int")
            },
        ]).await;
    }
    let order = f.post("orders", vec![("title", text("A"))]).await.unwrap();
    let line = f.post("lines", vec![
        ("order", link_cell(order)), ("ordered", integer(100)),
    ]).await.unwrap();
    let material = f.post("materials", vec![("line", link_cell(line))]).await.unwrap();
    let posting = |n| vec![("material", link_cell(material)), ("quantity", integer(n))];
    let original = f.post("moves", posting(100)).await.unwrap();
    let revision = f.revision("materials", material).await;
    f.freeze("orders", order).await.unwrap();
    assert_refused(f.post("moves", posting(30)).await);
    assert_refused(f.put("moves", original, vec![("quantity", integer(90))]).await);
    assert_eq!(f.read("moves", original, "quantity").await, "100");

    let delivery = f.post("deliveries", vec![("line", link_cell(line))]).await.unwrap();
    f.post("receipts", vec![("delivery", link_cell(delivery)), ("quantity", integer(30))]).await.unwrap();
    assert_eq!(f.read("deliveries", delivery, "delivered").await, "30");
    assert_eq!(f.read("lines", line, "ordered").await, "100");
    assert_eq!(f.revision("materials", material).await, revision);
    assert_eq!(f.read("materials", material, "stock").await, "100");
    f.unfreeze("orders", order, "reopen").await.unwrap();
    f.post("moves", posting(5)).await.unwrap();
    assert_eq!(f.read("materials", material, "stock").await, "105");
}

#[tokio::test]
async fn the_catalog_rejects_virtual_owners_and_cycles_only_on_explicit_edges() {
    use common::proto::kompress::table_definition::{AddTableColumnsRequest, LinkedValueDefinition};

    let f = Fixture::new().await;
    f.define("projects", vec![column("title", "text")]).await;
    f.define("orders", vec![column("project", "link(projects)")]).await;
    f.define("items", vec![
        column("order", "link(orders)"),
        ColumnDefinition {
            name: "project".into(),
            linked_value: Some(LinkedValueDefinition {
                link_column: "order".into(),
                source_column: "project".into(),
                ..Default::default()
            }),
            ..Default::default()
        },
    ]).await;
    server::table_definition::add_table_columns(&f.pool, AddTableColumnsRequest {
        profile_name: f.profile.clone(),
        table_name: "projects".into(),
        columns: vec![column("example", "link(items)")],
        ..Default::default()
    }).await.unwrap();
    assert_code(f.set_policy("items", owned_by("project")).await, Code::InvalidArgument);
    f.set_policy("items", owned_by("order")).await.unwrap();
    f.set_policy("orders", owned_by("project")).await.unwrap();
    assert_code(f.set_policy("projects", owned_by("example")).await, Code::InvalidArgument);
    assert!(f.policy(&f.profile, "projects").await.is_default());
    f.set_policy("orders", TableLifecyclePolicy::default()).await.unwrap();
    f.set_policy("projects", owned_by("example")).await.unwrap();
}

#[tokio::test]
async fn a_concurrent_child_insert_and_owner_delete_cannot_both_commit() {
    let f = Fixture::new().await;
    let (orders, lines) = invoices_and_lines(&f).await;
    f.set_policy(&lines, owned_by("invoice")).await.unwrap();
    let id = f.post(&orders, vec![("title", text("A"))]).await.unwrap();
    let (insert, delete) = tokio::join!(
        f.post(&lines, vec![("invoice", link_cell(id))]),
        f.delete(&orders, id),
    );
    assert_ne!(insert.is_ok(), delete.is_ok(), "{insert:?} {delete:?}");
}

/// An invoice table and its lines, each line linked to its invoice.
async fn invoices_and_lines(fixture: &Fixture) -> (String, String) {
    let invoices = suffixed("invoices");
    let lines = suffixed("invoice_lines");
    fixture
        .define(&invoices, vec![column("title", "text")])
        .await;
    fixture
        .define(
            &lines,
            vec![
                column("invoice", &format!("link({invoices})")),
                column("memo", "text"),
            ],
        )
        .await;
    (invoices, lines)
}

impl Fixture {
    // Isolate lock release from document generation. A consumer has already
    // saved the exact generation without advancing the protected live row.
    async fn pin_protected_generation(&self, table: &str, id: i64) {
        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO table_row_versions
                 (table_definition_id, source_row_id, version_number, source_row_revision, snapshot, saved_by)
             SELECT $1, id, version, row_revision, to_jsonb(live), $3
             FROM {} live WHERE id = $2",
            self.relation(table),
        )))
        .bind(self.table_id(&self.profile, table).await)
        .bind(id)
        .bind(Uuid::nil())
        .execute(&*self.pool)
        .await
        .unwrap();
        assert_eq!(result.rows_affected(), 1);
    }

    async fn saved_row(
        &self,
        table: &str,
        id: i64,
        version: i64,
    ) -> common::proto::kompress::tables_data::GetTableDataResponse {
        server::tables_data::get_table_data_version_for_timezone(
            &self.pool,
            GetTableDataVersionRequest {
                profile_name: self.profile.clone(), table_name: table.into(), id, version,
            },
            "UTC",
        ).await.unwrap()
    }

    async fn members(&self, table: &str, id: i64, version: i64, child: &str) -> Vec<(i64, i64)> {
        let saved = self.saved_row(table, id, version).await;
        assert!(!saved.data.contains_key("$owned_children"));
        let groups = saved.owned_children.unwrap().groups;
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].table_name, child);
        groups[0].rows.iter().map(|row| (row.id, row.version)).collect()
    }

    async fn age_tree(&self, table: &str, id: i64) {
        let result = sqlx::query(
            "UPDATE table_row_data_changes SET changed_at = CURRENT_TIMESTAMP - INTERVAL '24 hours'
             WHERE table_definition_id = $1 AND row_id = $2",
        )
        .bind(self.table_id(&self.profile, table).await)
        .bind(id)
        .execute(&*self.pool)
        .await
        .unwrap();
        assert_eq!(result.rows_affected(), 1);
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn owned_history_reuses_unchanged_lines_and_survives_moves_deletion_and_renames() {
    let f = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&f).await;
    let references = suffixed("references");
    f.define(&references, vec![column("invoice", &format!("link({invoices})"))]).await;
    let invoice = f.post(&invoices, vec![("title", text("A"))]).await.unwrap();
    let other = f.post(&invoices, vec![("title", text("B"))]).await.unwrap();
    let line = |memo: &str| vec![("invoice", link_cell(invoice)), ("memo", text(memo))];
    let a = f.post(&lines, line("Laptop 2")).await.unwrap();
    let b = f.post(&lines, line("Mouse 5")).await.unwrap();
    let reference = f.post(&references, vec![("invoice", link_cell(invoice))]).await.unwrap();

    // Enabling ownership later must never invent historical membership.
    f.snapshot(&invoices, invoice).await.unwrap();
    f.set_policy(&lines, owned_by("invoice")).await.unwrap();
    f.snapshot(&invoices, invoice).await.unwrap();
    f.put(&lines, a, vec![("memo", text("Laptop 3"))]).await.unwrap();
    let c = f.post(&lines, line("Keyboard 1")).await.unwrap();
    f.snapshot(&invoices, invoice).await.unwrap();
    f.move_owned(&lines, a, "invoice", &invoices, other).await;
    f.delete(&lines, b).await.unwrap();
    set_single_column_alias(
        &f.pool,
        SingleColumnAliasChange {
            profile_name: f.profile.clone(), table_name: lines.clone(),
            old_column_name: "invoice".into(), new_column_name: "Parent invoice".into(),
        },
    ).await.unwrap();

    assert!(f.saved_row(&invoices, invoice, 1).await.owned_children.is_none());
    assert_eq!(f.members(&invoices, invoice, 2, &lines).await, [(a, 1), (b, 1)]);
    assert_eq!(f.members(&invoices, invoice, 3, &lines).await, [(a, 2), (b, 1), (c, 1)]);
    let group = f.saved_row(&invoices, invoice, 2).await.owned_children.unwrap().groups.remove(0);
    assert_eq!(group.link_column, "Parent invoice");
    let restricted = server::tables_data::get_table_data_version_for_timezone_with_link_access(
        &f.pool,
        GetTableDataVersionRequest {
            profile_name: f.profile.clone(), table_name: invoices.clone(), id: invoice, version: 2,
        },
        "UTC",
        Some(&std::collections::HashSet::new()),
    ).await.unwrap();
    assert!(restricted.owned_children.is_none());
    assert_eq!(f.saved_row(&lines, a, 1).await.data["memo"], "Laptop 2");
    assert_eq!(f.saved_row(&lines, a, 2).await.data["memo"], "Laptop 3");
    assert_eq!(f.saved_row(&lines, b, 1).await.data["memo"], "Mouse 5");
    assert_eq!(f.saved_versions(&lines, b).await, [1]);
    assert!(f.saved_versions(&references, reference).await.is_empty());
    let table_id = f.table_id(&f.profile, &invoices).await;
    let mut conn = f.pool.acquire().await.unwrap();
    server::tables_data::verify_row_version_digest(&mut conn, table_id, invoice, 2).await.unwrap();
}

#[tokio::test]
async fn owned_history_preserves_copied_and_stable_ancestors_but_skips_no_ops() {
    let f = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&f).await;
    f.set_policy(&lines, owned_by("invoice")).await.unwrap();
    f.define("discounts", vec![column("item", &format!("link({lines})")), column("amount", "int")]).await;
    f.set_policy("discounts", owned_by("item")).await.unwrap();
    f.define("receipts", vec![copied("invoice", &invoices)]).await;
    let invoice = f.post(&invoices, vec![("title", text("A"))]).await.unwrap();
    f.post("receipts", vec![("invoice", link_cell(invoice))]).await.unwrap();
    let item = f.post(&lines, vec![("invoice", link_cell(invoice)), ("memo", text("A"))]).await.unwrap();
    assert!(f.members(&invoices, invoice, 1, &lines).await.is_empty());
    f.post("receipts", vec![("invoice", link_cell(invoice))]).await.unwrap();
    f.put(&lines, item, vec![("memo", text("A"))]).await.unwrap();
    assert_eq!(f.saved_versions(&invoices, invoice).await, [1]);

    let discount = f.post("discounts", vec![("item", link_cell(item)), ("amount", integer(5))]).await.unwrap();
    assert_eq!(f.members(&invoices, invoice, 2, &lines).await, [(item, 1)]);
    assert!(f.members(&lines, item, 1, "discounts").await.is_empty());
    f.age_tree(&invoices, invoice).await;
    f.put("discounts", discount, vec![("amount", integer(5))]).await.unwrap();
    assert_eq!(f.saved_versions(&invoices, invoice).await, [1, 2]);
    f.put("discounts", discount, vec![("amount", integer(6))]).await.unwrap();
    f.put("discounts", discount, vec![("amount", integer(7))]).await.unwrap();
    assert_eq!(f.saved_versions(&invoices, invoice).await, [1, 2, 3]);
    assert_eq!(f.members(&invoices, invoice, 3, &lines).await, [(item, 2)]);
    assert_eq!(f.members(&lines, item, 2, "discounts").await, [(discount, 1)]);
    assert_eq!(f.saved_row("discounts", discount, 1).await.data["amount"], "5");
}

#[tokio::test]
async fn copied_owner_links_pin_parent_values_but_not_their_own_membership() {
    let f = Fixture::new().await;
    f.define("cards", vec![column("name", "text")]).await;
    f.define("receipts", vec![copied("card", "cards"), column("note", "text")]).await;
    f.set_policy("receipts", owned_by("card")).await.unwrap();
    let card = f.post("cards", vec![("name", text("A"))]).await.unwrap();
    let first = f.post("receipts", vec![("card", link_cell(card)), ("note", text("one"))]).await.unwrap();
    f.put("receipts", first, vec![("note", text("updated"))]).await.unwrap();
    assert!(f.saved_versions("cards", card).await.is_empty());

    // Adding the second receipt ages out the first membership. The new
    // receipt must point at the generation that actually contains it.
    f.age_tree("cards", card).await;
    let second = f.post("receipts", vec![("card", link_cell(card)), ("note", text("two"))]).await.unwrap();
    assert_eq!(f.members("cards", card, 1, "receipts").await, [(first, 1)]);
    assert_eq!(f.version("cards", card).await, 2);
    let load = |id| GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "receipts".into(), id,
    };
    let receipt = get_table_data(&f.pool, load(second)).await.unwrap();
    assert_eq!(receipt.resolved_links["card"].saved.as_ref().unwrap().version, 2);

    // An actual change to a COPIED owner is still protected.
    f.put("cards", card, vec![("name", text("B"))]).await.unwrap();
    assert_eq!(f.saved_versions("cards", card).await, [1, 2]);
    for id in [first, second] {
        let receipt = get_table_data(&f.pool, load(id)).await.unwrap();
        assert_eq!(receipt.resolved_links["card"].saved.as_ref().unwrap().data["name"], "A");
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn owned_history_moves_save_both_sides_and_their_common_owner_once() {
    let f = Fixture::new().await;
    f.define("orders", vec![column("title", "text")]).await;
    f.define("boxes", vec![column("order", "link(orders)")]).await;
    f.define("items", vec![column("box", "link(boxes)")]).await;
    f.set_policy("boxes", owned_by("order")).await.unwrap();
    f.set_policy("items", owned_by("box")).await.unwrap();
    let order = f.post("orders", vec![("title", text("A"))]).await.unwrap();
    let a = f.post("boxes", vec![("order", link_cell(order))]).await.unwrap();
    let b = f.post("boxes", vec![("order", link_cell(order))]).await.unwrap();
    let first = f.post("items", vec![("box", link_cell(a))]).await.unwrap();
    let second = f.post("items", vec![("box", link_cell(b))]).await.unwrap();
    f.age_tree("boxes", a).await;
    f.age_tree("boxes", b).await;
    f.age_tree("orders", order).await;
    f.move_owned("items", first, "box", "boxes", b).await;
    assert_eq!(f.saved_versions("orders", order).await, [1]);
    assert_eq!(f.members("orders", order, 1, "boxes").await, [(a, 1), (b, 1)]);
    assert_eq!(f.members("boxes", a, 1, "items").await, [(first, 1)]);
    assert_eq!(f.members("boxes", b, 1, "items").await, [(second, 1)]);
    f.age_tree("boxes", b).await;
    f.delete("items", first).await.unwrap();
    assert_eq!(f.members("boxes", b, 2, "items").await, [(first, 2), (second, 1)]);
    assert_eq!(f.saved_row("items", first, 2).await.data["box"], b.to_string());
}

#[tokio::test]
async fn ledger_movements_keep_the_owners_business_clock_and_history_unchanged() {
    let f = Fixture::new().await;
    f.define("warehouses", vec![column("name", "text")]).await;
    f.define("bins", vec![
        column("warehouse", "link(warehouses)"),
        ColumnDefinition { quantity_ledger: true, ..column("stock", "int") },
    ]).await;
    f.set_policy("bins", owned_by("warehouse")).await.unwrap();
    f.define("moves", vec![
        column("bin", "link(bins)"),
        ColumnDefinition {
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "bin".into(),
                target_column: "stock".into(),
                date_column: String::new(),
                direction: LedgerPostingDirection::Add.into(),
            }],
            ..column("count", "int")
        },
    ]).await;
    let warehouse = f.post("warehouses", vec![("name", text("A"))]).await.unwrap();
    let bin = f.post("bins", vec![("warehouse", link_cell(warehouse))]).await.unwrap();
    let movement = |count| vec![("bin", link_cell(bin)), ("count", integer(count))];
    f.post("moves", movement(5)).await.unwrap();
    f.age_tree("warehouses", warehouse).await;
    f.post("moves", movement(2)).await.unwrap();
    assert!(f.saved_versions("warehouses", warehouse).await.is_empty());
    assert!(f.saved_versions("bins", bin).await.is_empty());
    assert_eq!(f.read("bins", bin, "stock").await, "7");

    // The later ordinary edit is still eligible for the 24-hour snapshot.
    f.put("warehouses", warehouse, vec![("name", text("B"))]).await.unwrap();
    assert_eq!(f.members("warehouses", warehouse, 1, "bins").await, [(bin, 1)]);
    assert_eq!(f.saved_row("bins", bin, 1).await.data["stock"], "7");
}

#[tokio::test]
async fn releasing_an_owner_advances_only_pinned_and_editable_generations() {
    let f = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&f).await;
    f.set_policy(&lines, owned_by("invoice")).await.unwrap();
    f.define("parts", vec![column("line", &format!("link({lines})"))]).await;
    f.set_policy("parts", owned_by("line")).await.unwrap();
    let invoice = f.post(&invoices, vec![("title", text("A"))]).await.unwrap();
    let line = || vec![("invoice", link_cell(invoice)), ("memo", text("old"))];
    let editable = f.post(&lines, line()).await.unwrap();
    let locked = f.post(&lines, line()).await.unwrap();
    let sealed = f.post(&lines, line()).await.unwrap();
    let unpinned = f.post(&lines, line()).await.unwrap();
    let part = f.post("parts", vec![("line", link_cell(locked))]).await.unwrap();
    f.freeze(&lines, locked).await.unwrap();
    crate::common::seal_test_rows(&f.pool, &f.profile, &lines, &[sealed]).await;
    f.freeze(&invoices, invoice).await.unwrap();
    for id in [editable, locked, sealed] {
        f.pin_protected_generation(&lines, id).await;
    }
    f.pin_protected_generation("parts", part).await;
    assert_refused(f.snapshot(&lines, editable).await);
    assert_refused(f.put(&lines, editable, vec![("memo", text("blocked"))]).await);
    let sealed_revision = f.revision(&lines, sealed).await;
    f.unfreeze(&invoices, invoice, "resume").await.unwrap();
    assert_eq!(f.version(&invoices, invoice).await, 1);
    assert_eq!(f.version(&lines, unpinned).await, 1);
    assert_eq!(f.version(&lines, editable).await, 2);
    assert_eq!(f.version(&lines, locked).await, 1);
    assert_eq!(f.version(&lines, sealed).await, 1);
    assert_eq!(f.revision(&lines, sealed).await, sealed_revision);
    assert_eq!(f.version("parts", part).await, 1);
    assert_refused(f.snapshot(&lines, sealed).await);
    f.unfreeze(&lines, locked, "resume").await.unwrap();
    assert_eq!(f.version(&lines, locked).await, 2);
    assert_eq!(f.version("parts", part).await, 2);
    f.put(&lines, editable, vec![("memo", text("new"))]).await.unwrap();
    f.snapshot(&lines, editable).await.unwrap();
    assert_eq!(f.saved_versions(&lines, editable).await, [1, 2]);
    assert_eq!(f.saved_row(&lines, editable, 1).await.data["memo"], "old");
    assert_eq!(f.saved_row(&lines, editable, 2).await.data["memo"], "new");
}

#[tokio::test]
async fn only_the_last_full_lock_release_advances_a_pin_and_column_locks_remain() {
    use server::tables_data::row_locks::{
        RowLockLevel, RowLockSpec, acquire_row_locks_batch_in_tx, release_locks_by_owner_in_tx,
    };
    let f = Fixture::new().await;
    let (invoices, _) = invoices_and_lines(&f).await;
    let invoice = f.post(&invoices, vec![("title", text("A"))]).await.unwrap();
    let target = resolve_visible_table(&*f.pool, &f.profile, &invoices).await.unwrap();
    let title = f.physical(&invoices, "title").await;
    f.freeze(&invoices, invoice).await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    for (owner, lock_level, locked_columns) in [
        ("period", RowLockLevel::Frozen, vec![]),
        ("title", RowLockLevel::Columns, vec![title]),
    ] {
        acquire_row_locks_batch_in_tx(
            &mut tx, target.schema_id, target.table_definition_id, &[invoice],
            &RowLockSpec {
                owner_module: "tests".into(), owner_ref: owner.into(), lock_level,
                locked_columns, locked_by: None, reason: String::new(),
            },
        ).await.unwrap();
    }
    tx.commit().await.unwrap();
    f.pin_protected_generation(&invoices, invoice).await;
    assert_eq!(f.unfreeze(&invoices, invoice, "resume").await.unwrap(), FreezeState::Frozen);
    assert_eq!(f.version(&invoices, invoice).await, 1);
    let mut tx = f.pool.begin().await.unwrap();
    release_locks_by_owner_in_tx(&mut tx, target.schema_id, "tests", "period", None).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(f.version(&invoices, invoice).await, 2);
    assert_refused(f.put(&invoices, invoice, vec![("title", text("blocked"))]).await);
    assert_eq!(f.saved_versions(&invoices, invoice).await, [1]);
}

#[tokio::test]
async fn unlock_and_restore_advance_a_protected_pin_once() {
    let f = Fixture::new().await;
    let (invoices, _) = invoices_and_lines(&f).await;
    let invoice = f.post(&invoices, vec![("title", text("A"))]).await.unwrap();
    f.freeze(&invoices, invoice).await.unwrap();
    f.pin_protected_generation(&invoices, invoice).await;
    f.unfreeze(&invoices, invoice, "").await.unwrap();
    assert_eq!(f.saved_versions(&invoices, invoice).await, [1]);
    assert_eq!(f.version(&invoices, invoice).await, 2);
    f.put(&invoices, invoice, vec![("title", text("B"))]).await.unwrap();
    server::tables_data::retire_row(
        &f.pool, &f.profile, &invoices, invoice, f.revision(&invoices, invoice).await,
        None, "inactive", &f.indexer,
    ).await.unwrap();
    f.pin_protected_generation(&invoices, invoice).await;
    server::tables_data::unretire_row(
        &f.pool, &f.profile, &invoices, invoice, f.revision(&invoices, invoice).await,
        None, "active", &f.indexer,
    ).await.unwrap();
    assert_eq!(f.saved_versions(&invoices, invoice).await, [1, 2]);
    assert_eq!(f.version(&invoices, invoice).await, 3);
}

#[tokio::test]
async fn protected_children_can_be_captured_without_mutation_and_reused_after_schema_changes() {
    let f = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&f).await;
    f.set_policy(&lines, owned_by("invoice")).await.unwrap();
    let invoice = f.post(&invoices, vec![("title", text("A"))]).await.unwrap();
    let a = f.post(&lines, vec![("invoice", link_cell(invoice))]).await.unwrap();
    let b = f.post(&lines, vec![("invoice", link_cell(invoice))]).await.unwrap();
    f.freeze(&lines, b).await.unwrap();
    let revision = f.revision(&lines, b).await;
    f.age_tree(&invoices, invoice).await;
    f.put(&lines, a, vec![("memo", text("edited sibling"))]).await.unwrap();
    assert_eq!(f.members(&invoices, invoice, 1, &lines).await, [(a, 1), (b, 1)]);
    assert_eq!(f.version(&lines, b).await, 1);
    assert_eq!(f.revision(&lines, b).await, revision);

    let extras = suffixed("extras");
    f.define(&extras, vec![column("line", &format!("link({lines})"))]).await;
    f.set_policy(&extras, owned_by("line")).await.unwrap();
    f.snapshot(&invoices, invoice).await.unwrap();
    assert_eq!(f.members(&invoices, invoice, 2, &lines).await, [(a, 2), (b, 1)]);
    assert!(f.saved_row(&lines, b, 1).await.owned_children.is_none());
    assert_eq!(f.saved_versions(&lines, b).await, [1]);
    assert_eq!(f.revision(&lines, b).await, revision);
    assert_refused(f.put(&lines, b, vec![("memo", text("still locked"))]).await);
    f.unfreeze(&lines, b, "").await.unwrap();
    assert_eq!(f.version(&lines, b).await, 2);
}

#[tokio::test]
async fn only_explicit_ownership_is_stored_and_copied_by_physical_column() {
    let fixture = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&fixture).await;
    let policy = fixture.policy(&fixture.profile, &lines).await;
    assert_eq!(policy, TableLifecyclePolicy::default());
    assert_eq!(
        policy.on_profile_approval,
        ProfileApprovalPolicy::SealAllRows
    );

    let physical = fixture.physical(&lines, "invoice").await;
    // Only a link column, and only by its alias.
    assert_code(
        fixture.set_policy(&lines, owned_by("memo")).await,
        Code::InvalidArgument,
    );
    assert!(
        fixture
            .set_policy(&lines, owned_by("unknown"))
            .await
            .is_err()
    );
    if physical != "invoice" {
        assert!(
            fixture
                .set_policy(&lines, owned_by(&physical))
                .await
                .is_err()
        );
    }

    set_single_column_alias(
        &fixture.pool,
        SingleColumnAliasChange {
            profile_name: fixture.profile.clone(),
            table_name: lines.clone(),
            old_column_name: "invoice".into(),
            new_column_name: "parent_invoice".into(),
        },
    )
    .await
    .unwrap();
    assert!(
        fixture
            .set_policy(&lines, owned_by("invoice"))
            .await
            .is_err()
    );
    let stored = fixture.set_policy(&lines, owned_by("Parent_Invoice")).await.unwrap();
    assert_eq!(stored.owner_link_column.as_deref(), Some(physical.as_str()));
    assert_eq!(fixture.policy(&fixture.profile, &lines).await, stored);

    let target = suffixed("lifecycle_copy");
    copy_profile(
        &fixture.pool,
        CopyProfileRequest {
            source_profile_name: fixture.profile.clone(),
            target_profile_name: target.clone(),
            table_names: vec![invoices.clone(), lines.clone()],
        },
    )
    .await
    .unwrap();
    assert_eq!(fixture.policy(&target, &lines).await, stored);
    assert_eq!(
        fixture.policy(&target, &invoices).await,
        TableLifecyclePolicy::default()
    );
}

#[tokio::test]
async fn ordinary_records_save_a_version_when_a_copied_record_would_change() {
    let fixture = Fixture::new().await;
    let customers = suffixed("customers");
    let invoices = suffixed("invoices");
    fixture
        .define(&customers, vec![column("name", "text")])
        .await;
    fixture
        .define(&invoices, vec![copied("customer", &customers)])
        .await;
    let customer = fixture
        .post(&customers, vec![("name", text("Old name"))])
        .await
        .unwrap();

    // Nothing reads it yet, so the edit goes in place.
    fixture
        .put(&customers, customer, vec![("name", text("First name"))])
        .await
        .unwrap();
    assert!(
        fixture
            .saved_versions(&customers, customer)
            .await
            .is_empty()
    );
    assert_eq!(fixture.version(&customers, customer).await, 1);

    let old_invoice = fixture
        .post(&invoices, vec![("customer", link_cell(customer))])
        .await
        .unwrap();
    fixture
        .put(&customers, customer, vec![("name", text("New name"))])
        .await
        .unwrap();
    assert_eq!(fixture.saved_versions(&customers, customer).await, [1]);
    assert_eq!(fixture.version(&customers, customer).await, 2);

    let new_invoice = fixture
        .post(&invoices, vec![("customer", link_cell(customer))])
        .await
        .unwrap();
    let version_column = format!(
        "\"{}_version\"",
        fixture.physical(&invoices, "customer").await
    );
    assert_eq!(
        fixture
            .scalar(&invoices, old_invoice, &version_column)
            .await,
        1
    );
    assert_eq!(
        fixture
            .scalar(&invoices, new_invoice, &version_column)
            .await,
        2
    );

    let stored = get_table_data(
        &fixture.pool,
        GetTableDataRequest {
            profile_name: fixture.profile.clone(),
            table_name: invoices.clone(),
            id: old_invoice,
        },
    )
    .await
    .unwrap();
    let link = &stored.resolved_links["customer"];
    assert_eq!(link.status, ResolvedTableLinkStatus::Superseded as i32);
    let saved = link.saved.as_ref().unwrap();
    assert_eq!(saved.version, 1);
    assert_eq!(saved.data["name"], "First name");
    assert_eq!(link.newer.as_ref().unwrap().data["name"], "New name");
}

#[tokio::test]
async fn history_ages_from_creation_and_then_from_each_real_edit() {
    let fixture = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&fixture).await;
    let invoice = fixture
        .post(&invoices, vec![("title", text("Invoice"))])
        .await
        .unwrap();
    let id = fixture
        .post(&lines, vec![("invoice", link_cell(invoice)), ("memo", text("Original"))])
        .await
        .unwrap();
    let table_id = fixture.table_id(&fixture.profile, &lines).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET created_at = CURRENT_TIMESTAMP - INTERVAL '24 hours' WHERE id = $1",
        fixture.relation(&lines)
    )))
    .bind(id)
    .execute(&*fixture.pool)
    .await
    .unwrap();

    // Re-selecting the same link at the same version and changing lock state
    // leave the original data old enough for the next edit to preserve it.
    let same_link = Value {
        kind: Some(Kind::Link(common::proto::kompress::common::LinkValue {
            id: invoice,
            version: Some(1),
        })),
    };
    fixture.put(&lines, id, vec![("invoice", same_link)]).await.unwrap();
    fixture.freeze(&lines, id).await.unwrap();
    fixture.unfreeze(&lines, id, "reopen").await.unwrap();
    assert_refused(
        put_table_data(
            &fixture.pool,
            PutTableDataRequest {
                profile_name: fixture.profile.clone(),
                table_name: lines.clone(),
                id,
                expected_revision: 1,
                data: common::cell_input::value_writes([("memo".to_string(), text("Stale"))]),
            },
            &fixture.indexer,
        )
        .await,
    );
    assert!(fixture.saved_versions(&lines, id).await.is_empty());

    fixture.put(&lines, id, vec![("memo", text("First"))]).await.unwrap();
    fixture.put(&lines, id, vec![("memo", text("Second"))]).await.unwrap();
    assert_eq!(fixture.saved_versions(&lines, id).await, [1]);

    for (hours, memo, version) in [(23, "Third", 2), (24, "Fourth", 3)] {
        sqlx::query(
            "UPDATE table_row_data_changes SET changed_at = CURRENT_TIMESTAMP - make_interval(hours => $3)
             WHERE table_definition_id = $1 AND row_id = $2",
        )
        .bind(table_id)
        .bind(id)
        .bind(hours)
        .execute(&*fixture.pool)
        .await
        .unwrap();
        let unchanged = fixture.read(&lines, id, "memo").await;
        fixture.put(&lines, id, vec![("memo", text(&unchanged))]).await.unwrap();
        assert_eq!(fixture.version(&lines, id).await, 2);
        fixture.put(&lines, id, vec![("memo", text(memo))]).await.unwrap();
        assert_eq!(fixture.version(&lines, id).await, version);
    }
    let saved: Vec<String> = sqlx::query_scalar(
        "SELECT snapshot ->> $3::TEXT FROM table_row_versions
         WHERE table_definition_id = $1 AND source_row_id = $2 ORDER BY version_number",
    )
    .bind(table_id)
    .bind(id)
    .bind(fixture.physical(&lines, "memo").await)
    .fetch_all(&*fixture.pool)
    .await
    .unwrap();
    assert_eq!(saved, ["Original", "Third"]);
}

pub(super) async fn ledger_goods(fixture: &Fixture) -> (ResolvedTable, String, i64) {
    use common::proto::kompress::table_definition::BooleanLedgerOperator;

    let goods = suffixed("goods");
    let moves = suffixed("moves");
    let money = |name: &str| ColumnDefinition { currency: "EUR".into(), ..column(name, "money") };
    let ledger = |item: ColumnDefinition| ColumnDefinition { quantity_ledger: true, ..item };
    let posting = |item: ColumnDefinition, target: &str| ColumnDefinition {
        ledger_postings: vec![LedgerPostingDefinition {
            link_column: "goods".into(),
            target_column: target.into(),
            date_column: String::new(),
            direction: LedgerPostingDirection::Add.into(),
        }],
        ..item
    };
    fixture.define(&goods, vec![
        column("name", "text"),
        ledger(column("stock", "int")),
        ledger(column("weight", "numeric")),
        ledger(money("cost")),
        column("ordinary", "int"),
        ColumnDefinition {
            boolean_ledger: BooleanLedgerOperator::Any.into(),
            ..column("ready", "boolean")
        },
        column("state", "enum_ledger(expected, received)"),
    ]).await;
    fixture.define(&moves, vec![
        column("goods", &format!("link({goods})")),
        posting(column("count", "int"), "stock"),
        posting(column("mass", "numeric"), "weight"),
        posting(money("amount"), "cost"),
    ]).await;
    let id = fixture.post(&goods, vec![("name", text("Chair"))]).await.unwrap();
    let target = resolve_visible_table(&*fixture.pool, &fixture.profile, &goods).await.unwrap();
    (target, moves, id)
}

#[tokio::test]
async fn only_current_negative_balances_block_enabling_a_column_restriction() {
    let f = Fixture::new().await;
    let (target, moves, first) = ledger_goods(&f).await;
    let goods = &target.table_name;
    let second = f.post(goods, vec![("name", text("Desk"))]).await.unwrap();
    let policy = |name: &str| TableLifecyclePolicy {
        nonnegative_ledger_columns: [name.to_owned()].into_iter().collect(),
        ..Default::default()
    };
    for name in ["ordinary", "ready", "state"] {
        assert_code(f.set_policy(goods, policy(name)).await, Code::InvalidArgument);
    }
    let post = |row, count| vec![("goods", link_cell(row)), ("count", integer(count))];
    for id in [first, second] {
        f.post(&moves, post(id, -3)).await.unwrap();
    }
    let blocked = f.set_policy(goods, policy("Stock")).await.unwrap_err();
    assert_eq!(blocked.code(), Code::FailedPrecondition);
    let blockers = common::grpc_error::negative_balance_blockers(&blocked).unwrap();
    assert_eq!(blockers.row_ids, [first, second]);
    assert!(!blockers.more);
    assert!(f.policy(&f.profile, goods).await.nonnegative_ledger_columns.is_empty());
    let receipt = f.post(&moves, post(first, 4)).await.unwrap();
    f.post(&moves, post(second, 3)).await.unwrap();
    let saved = f.set_policy(goods, policy("Stock")).await.unwrap();
    assert!(saved.nonnegative_ledger_columns.contains(&f.physical(goods, "stock").await));
    // Reversing the original receipt would be negative in isolation.
    f.put(&moves, receipt, vec![("count", integer(3))]).await.unwrap();
    assert_eq!(f.read(goods, first, "stock").await, "0");
    assert_refused(f.delete(&moves, receipt).await);
    assert_refused(f.put(&moves, receipt, vec![("count", integer(2))]).await);
    assert_eq!(f.read(&moves, receipt, "count").await, "3");
    assert_eq!(f.read(goods, first, "stock").await, "0");
    f.set_policy(goods, TableLifecyclePolicy::default()).await.unwrap();
    f.delete(&moves, receipt).await.unwrap();
    assert_eq!(f.read(goods, first, "stock").await, "-3");
}

#[tokio::test]
async fn ledger_failures_use_the_postgres_condition_and_constraint_even_when_wrapped() {
    let pool = setup_isolated_db().await;
    for (sql, expected) in [
        ("DO $$ BEGIN RAISE EXCEPTION 'changed diagnostic' USING ERRCODE = '23514',
            CONSTRAINT = 'quantity_ledger_nonnegative'; END; $$", Code::FailedPrecondition),
        ("DO $$ BEGIN RAISE EXCEPTION 'kompress_negative_column_balance' USING ERRCODE = '23514',
            CONSTRAINT = 'unrelated_check'; END; $$", Code::Internal),
        ("DO $$ BEGIN RAISE EXCEPTION 'kompress_negative_column_balance' USING ERRCODE = '23505',
            CONSTRAINT = 'quantity_ledger_nonnegative'; END; $$", Code::Internal),
    ] {
        let failure = sqlx::query(sql).execute(&pool).await.unwrap_err();
        let wrapped = anyhow::Error::new(failure).context("Import failed");
        let status = server::error::from_error(wrapped.as_ref());
        assert_eq!(status.code(), expected, "{status:?}");
    }
    let text = server::error::internal("error returned from database: kompress_negative_column_balance");
    assert_eq!(text.code(), Code::Internal);
}

#[tokio::test]
async fn restricted_money_decimals_and_direct_ledger_entries_cannot_overdraw() {
    use server::ledgers::numeric::{QuantityChange, QuantityEntry, QuantityKind, post_quantity_entry};
    let f = Fixture::new().await;
    let (target, moves, id) = ledger_goods(&f).await;
    let goods = &target.table_name;
    f.set_policy(goods, TableLifecyclePolicy {
        nonnegative_ledger_columns: ["weight".into(), "cost".into()].into_iter().collect(),
        ..Default::default()
    }).await.unwrap();
    let movement = |mass, amount| vec![
        ("goods", link_cell(id)),
        ("count", integer(-1)),
        ("mass", crate::common::decimal_cell(mass)),
        ("amount", crate::common::money_cell(amount, "EUR")),
    ];
    f.post(&moves, movement("0.001", "0.01")).await.unwrap();
    assert_refused(f.post(&moves, movement("-0.002", "1.00")).await);
    assert_refused(f.post(&moves, movement("1", "-0.02")).await);
    assert_eq!(f.read(goods, id, "stock").await, "-1");
    f.post(&moves, movement("-0.001", "-0.01")).await.unwrap();
    let stock = f.physical(goods, "stock").await;
    f.post(&moves, vec![("goods", link_cell(id)), ("count", integer(2))]).await.unwrap();
    f.set_policy(goods, TableLifecyclePolicy {
        nonnegative_ledger_columns: ["stock".into()].into_iter().collect(),
        ..Default::default()
    }).await.unwrap();
    let error = post_quantity_entry(&f.pool, QuantityEntry {
        source: None, corrects_entry_id: None, profile_name: f.profile.clone(),
        name: format!("column:{}:{id}:{stock}", target.table_definition_id),
        kind: QuantityKind::Integer, unit: "unit".into(),
        change: QuantityChange::Subtract(rust_decimal::Decimal::ONE),
    }).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-ledger-negative-balance");
}

#[tokio::test]
async fn two_links_to_one_generation_keep_separate_movements_after_unlock_and_snapshot() {
    let fixture = Fixture::new().await;
    let (target, moves, id) = ledger_goods(&fixture).await;
    let goods = &target.table_name;
    let observations = suffixed("observations");
    fixture.define(&observations, vec![
        copied("picked", goods),
        column("reviewed", &format!("link({goods})")),
    ]).await;
    let movement = |quantity| vec![("goods", link_cell(id)), ("count", integer(quantity))];
    fixture.post(&moves, movement(3)).await.unwrap();
    let observation = fixture.post(&observations, vec![
        ("picked", link_cell(id)), ("reviewed", link_cell(id)),
    ]).await.unwrap();
    fixture.post(&moves, movement(5)).await.unwrap();
    fixture.freeze(&observations, observation).await.unwrap();
    fixture.unfreeze(&observations, observation, "reviewed").await.unwrap();
    fixture.post(&moves, movement(9)).await.unwrap();
    fixture.snapshot(&observations, observation).await.unwrap();
    assert_eq!(fixture.read(goods, id, "stock").await, "17");
    assert!(fixture.saved_versions(goods, id).await.is_empty());
    let live = get_table_data(&fixture.pool, GetTableDataRequest {
        profile_name: fixture.profile.clone(), table_name: observations.clone(), id: observation,
    }).await.unwrap();
    let saved = fixture.saved_row(&observations, observation, 1).await;
    for row in [live, saved] {
        assert_eq!(row.resolved_links["picked"].saved.as_ref().unwrap().data["stock"], "3");
        // The unlock reconnected this LOOKUP, so it follows the later movement.
        assert_eq!(row.resolved_links["reviewed"].saved.as_ref().unwrap().data["stock"], "17");
    }
}

#[tokio::test]
async fn versions_pin_each_numeric_stream_through_alias_changes_and_corrections() {
    use rust_decimal_macros::dec;
    use server::ledgers::numeric::{QuantityChange, QuantityEntry, QuantityKind, post_quantity_entry};

    let fixture = Fixture::new().await;
    let (target, moves, id) = ledger_goods(&fixture).await;
    let goods = &target.table_name;
    let schema = target.schema_id;
    let table = target.table_definition_id;
    let stock = fixture.physical(goods, "stock").await;
    let weight = fixture.physical(goods, "weight").await;
    let cost = fixture.physical(goods, "cost").await;
    let stream = format!("column:{table}:{id}:{stock}");
    fixture.snapshot(goods, id).await.unwrap();
    let movement = fixture.post(&moves, vec![
        ("goods", link_cell(id)),
        ("count", integer(5)),
        ("mass", crate::common::decimal_cell("1.125")),
        ("amount", crate::common::money_cell("10.50", "EUR")),
    ]).await.unwrap();
    let original = get_current_quantity(&fixture.pool, &fixture.profile, &stream).await.unwrap();
    fixture.snapshot(goods, id).await.unwrap();
    set_single_column_alias(&fixture.pool, SingleColumnAliasChange {
        profile_name: fixture.profile.clone(),
        table_name: goods.clone(),
        old_column_name: "stock".into(),
        // Even an alias that looks like another stream's physical name is still an alias.
        new_column_name: weight.clone(),
    }).await.unwrap();
    for count in [7, 5] {
        fixture.put(&moves, movement, vec![("count", integer(count))]).await.unwrap();
    }
    let corrected = get_current_quantity(&fixture.pool, &fixture.profile, &stream).await.unwrap();
    assert_eq!(corrected.balance, original.balance);
    assert_ne!(corrected.id, original.id);
    assert_eq!(corrected.corrects_entry_id, Some(original.id));
    assert_eq!(fixture.saved_versions(goods, id).await, [1, 2]);

    // A newer movement under exactly the same stream name belongs to another profile.
    let other = suffixed("other");
    let other_schema = server::table_definition::create_profile(&fixture.pool, &other, Some("EUR"))
        .await.unwrap();
    let foreign = post_quantity_entry(&fixture.pool, QuantityEntry {
        source: None, corrects_entry_id: None, profile_name: other, name: stream.clone(),
        kind: QuantityKind::Integer, unit: "unit".into(), change: QuantityChange::Add(dec!(5)),
    }).await.unwrap();

    // A copied reference makes the next ordinary edit save version 3 automatically.
    let orders = suffixed("orders");
    fixture.define(&orders, vec![copied("item", goods)]).await;
    fixture.post(&orders, vec![("item", link_cell(id))]).await.unwrap();
    fixture.put(goods, id, vec![("name", text("Seat"))]).await.unwrap();
    fixture.delete(&moves, movement).await.unwrap();
    assert_eq!(fixture.saved_versions(goods, id).await, [1, 2, 3]);
    fixture.snapshot(goods, id).await.unwrap();

    let mut conn = fixture.pool.acquire().await.unwrap();
    let empty = row_version_ledger_entry_ids(&mut conn, schema, table, id, 1).await.unwrap();
    assert_eq!(empty, std::collections::BTreeMap::from([
        (stock.clone(), None), (weight.clone(), None), (cost.clone(), None),
    ]));
    let first = row_version_ledger_entry_ids(&mut conn, schema, table, id, 2).await.unwrap();
    let third = row_version_ledger_entry_ids(&mut conn, schema, table, id, 3).await.unwrap();
    assert_eq!(first[&stock], Some(original.id));
    assert_eq!(third[&stock], Some(corrected.id));
    assert_eq!(first[&weight], third[&weight]);
    assert_eq!(first[&cost], third[&cost]);
    let reversed = row_version_ledger_entry_ids(&mut conn, schema, table, id, 4).await.unwrap();
    let last = get_current_quantity(&fixture.pool, &fixture.profile, &stream).await.unwrap();
    assert_eq!(last.balance, dec!(0));
    assert_eq!(reversed[&stock], Some(last.id));
    assert_eq!(
        get_column_ledger_entry(&mut conn, schema, table, id, &stock, corrected.id).await.unwrap(),
        ColumnLedgerEntry::Quantity(corrected),
    );
    let ColumnLedgerEntry::Quantity(mass) =
        get_column_ledger_entry(&mut conn, schema, table, id, &weight, first[&weight].unwrap())
            .await.unwrap() else { panic!("expected a decimal movement") };
    assert_eq!(mass.balance, dec!(1.125));
    let ColumnLedgerEntry::Money(amount) =
        get_column_ledger_entry(&mut conn, schema, table, id, &cost, first[&cost].unwrap())
            .await.unwrap() else { panic!("expected a money movement") };
    assert_eq!(amount.balance, server::column_types::money_from_decimal(dec!(10.50), "EUR").unwrap());
    assert_code(
        row_version_ledger_entry_ids(&mut conn, other_schema, table, id, 3).await,
        Code::NotFound,
    );
    for (owner, physical, entry) in [
        (schema, &stock, foreign.id),
        (other_schema, &stock, foreign.id),
        (schema, &weight, original.id),
    ] {
        assert_code(
            get_column_ledger_entry(&mut conn, owner, table, id, physical, entry).await,
            Code::NotFound,
        );
    }
    server::tables_data::verify_row_version_digest(&mut conn, table, id, 3).await.unwrap();
}

#[tokio::test]
async fn a_mismatched_movement_cannot_be_saved_with_an_earlier_balance() {
    use server::ledgers::numeric::{QuantityChange, QuantityEntry, QuantityKind, post_quantity_entry};

    let fixture = Fixture::new().await;
    let (target, moves, id) = ledger_goods(&fixture).await;
    let goods = &target.table_name;
    fixture.post(&moves, vec![("goods", link_cell(id)), ("count", integer(2))]).await.unwrap();
    let stock = fixture.physical(goods, "stock").await;
    // Simulate an inconsistent stream by appending outside the column projection.
    post_quantity_entry(&fixture.pool, QuantityEntry {
        source: None,
        corrects_entry_id: None,
        profile_name: fixture.profile.clone(),
        name: format!("column:{}:{id}:{stock}", target.table_definition_id),
        kind: QuantityKind::Integer,
        unit: "unit".into(),
        change: QuantityChange::Add(rust_decimal::Decimal::ONE),
    }).await.unwrap();
    assert_code(fixture.snapshot(goods, id).await, Code::DataLoss);
    assert!(fixture.saved_versions(goods, id).await.is_empty());
    assert_eq!(fixture.version(goods, id).await, 1);
}

#[tokio::test]
async fn a_concurrent_posting_cannot_move_the_saved_balance_or_its_entry_id() {
    use std::time::Duration;

    async fn waiter(pool: &sqlx::PgPool, blocker: i32) -> i32 {
        loop {
            if let Some(pid) = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity
                 WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(blocker)
            .fetch_optional(pool)
            .await
            .unwrap()
            {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    let fixture = Fixture::new().await;
    let (target, moves, id) = ledger_goods(&fixture).await;
    let goods = &target.table_name;
    let stock = fixture.physical(goods, "stock").await;
    let stream = format!("column:{}:{id}:{stock}", target.table_definition_id);
    let data = || vec![("goods", link_cell(id)), ("count", integer(2))];
    fixture.post(&moves, data()).await.unwrap();
    let first = get_current_quantity(&fixture.pool, &fixture.profile, &stream).await.unwrap();

    // Pause the snapshot at INSERT, then wait for a real posting to queue
    // behind its row lock before letting either transaction finish.
    let mut gate = fixture.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE table_row_versions IN SHARE MODE")
        .execute(&mut *gate).await.unwrap();
    let gate_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        let posting = async {
            let saver = waiter(&fixture.pool, gate_pid).await;
            let release = async {
                waiter(&fixture.pool, saver).await;
                gate.commit().await.unwrap();
            };
            let (posted, ()) = tokio::join!(fixture.post(&moves, data()), release);
            posted.unwrap();
        };
        let (saved, ()) = tokio::join!(fixture.snapshot(goods, id), posting);
        saved.unwrap();
    }).await.expect("snapshot and posting must serialize on the target row");

    assert_eq!(fixture.read(goods, id, "stock").await, "4");
    let saved = server::tables_data::get_table_data_version_for_timezone(
        &fixture.pool,
        GetTableDataVersionRequest {
            profile_name: fixture.profile.clone(), table_name: goods.clone(), id, version: 1,
        },
        "UTC",
    ).await.unwrap();
    assert_eq!(saved.data["stock"], "2");
    assert!(!saved.data.contains_key("$ledger_entry_ids"));
    let mut conn = fixture.pool.acquire().await.unwrap();
    let ids = row_version_ledger_entry_ids(&mut conn, target.schema_id, target.table_definition_id, id, 1)
        .await.unwrap();
    assert_eq!(ids[&stock], Some(first.id));
}

#[tokio::test]
async fn locking_and_unlocking_do_not_create_versions_or_allow_locked_postings() {
    let fixture = Fixture::new().await;
    let goods = suffixed("goods");
    let moves = suffixed("moves");
    fixture
        .define(
            &goods,
            vec![
                column("name", "text"),
                ColumnDefinition {
                    quantity_ledger: true,
                    ..column("stock", "int")
                },
            ],
        )
        .await;
    fixture
        .define(
            &moves,
            vec![
                column("goods", &format!("link({goods})")),
                ColumnDefinition {
                    ledger_postings: vec![LedgerPostingDefinition {
                        link_column: "goods".to_string(),
                        target_column: "stock".to_string(),
                        date_column: String::new(),
                        direction: LedgerPostingDirection::Add.into(),
                    }],
                    ..column("quantity", "int")
                },
            ],
        )
        .await;
    let id = fixture
        .post(&goods, vec![("name", text("Chair"))])
        .await
        .unwrap();

    fixture
        .put(&goods, id, vec![("name", text("Chair v2"))])
        .await
        .unwrap();
    fixture
        .put(&goods, id, vec![("name", text("Chair v3"))])
        .await
        .unwrap();
    // An edit that changes nothing saves nothing.
    fixture
        .put(&goods, id, vec![("name", text("Chair v3"))])
        .await
        .unwrap();
    assert!(fixture.saved_versions(&goods, id).await.is_empty());
    assert_eq!(fixture.version(&goods, id).await, 1);

    fixture
        .post(
            &moves,
            vec![("goods", link_cell(id)), ("quantity", integer(3))],
        )
        .await
        .unwrap();

    assert_eq!(
        fixture.freeze(&goods, id).await.unwrap(),
        FreezeState::Frozen
    );
    assert_refused(
        fixture
            .put(&goods, id, vec![("name", text("Edited"))])
            .await,
    );
    assert_refused(
        fixture.post(&moves, vec![("goods", link_cell(id)), ("quantity", integer(1))]).await,
    );
    assert_eq!(fixture.read(&goods, id, "stock").await, "3");
    assert_eq!(fixture.freeze_state(&goods, id).await, "frozen");
    assert_eq!(fixture.unfreeze(&goods, id, "").await.unwrap(), FreezeState::Open);
    assert!(fixture.saved_versions(&goods, id).await.is_empty());
    assert_eq!(fixture.version(&goods, id).await, 1);

    // A real snapshot still pins the ledger movement.
    fixture.snapshot(&goods, id).await.unwrap();
    let target = resolve_visible_table(&*fixture.pool, &fixture.profile, &goods).await.unwrap();
    let stock = fixture.physical(&goods, "stock").await;
    let stream = format!("column:{}:{id}:{stock}", target.table_definition_id);
    let movement = get_current_quantity(&fixture.pool, &fixture.profile, &stream).await.unwrap();
    let mut conn = fixture.pool.acquire().await.unwrap();
    let ids = row_version_ledger_entry_ids(&mut conn, target.schema_id, target.table_definition_id, id, 1)
        .await.unwrap();
    assert_eq!(ids[&stock], Some(movement.id));
    drop(conn);
    fixture
        .put(&goods, id, vec![("name", text("Chair, amended"))])
        .await
        .unwrap();
    assert_eq!(fixture.saved_versions(&goods, id).await, [1]);
    assert_eq!(fixture.read(&goods, id, "name").await, "Chair, amended");
}

#[tokio::test]
async fn frozen_and_sealed_invoices_keep_their_payment_results() {
    use common::blueprint::ScriptEnforcement::{Overridable, Strict};
    use common::proto::kompress::table_script::PostTableScriptRequest;
    use server::table_script::post_table_script;

    let f = Fixture::new().await;
    f.define("accounts", vec![
        column("name", "text"), ColumnDefinition { quantity_ledger: true, ..column("balance", "int") },
    ]).await;
    f.define("invoices", vec![
        column("base", "int"), column("paid", "int"), column("total", "int"),
        column("due", "int"), column("estimate", "int"), column("account", "link(accounts)"),
        column("posted", "int"),
    ]).await;
    f.define("payments", vec![column("invoice", "link(invoices)"), column("amount", "int")]).await;
    let table = f.table_id(&f.profile, "invoices").await;
    for (name, script, enforcement) in [
        ("paid", r#"(steel_related_aggregate "sum" "payments" "amount" "payments")"#, Strict),
        ("total", r#"(decimal-add (steel_get_column "base") (steel_get_column "paid"))"#, Strict),
        ("due", r#"(decimal-sub (steel_get_column "total") (steel_get_column "paid"))"#, Strict),
        ("estimate", r#"(steel_get_column "due")"#, Overridable),
        ("posted", r#"(quantity-add "account" "balance" (steel_get_column "due"))"#, Strict),
    ] {
        post_table_script(&f.pool, PostTableScriptRequest {
            table_definition_id: table, target_column: name.into(),
            script: script.into(), enforcement: enforcement.to_proto(),
            ..Default::default()
        }).await.unwrap();
    }
    let account = f.post("accounts", vec![("name", text("A"))]).await.unwrap();
    let empty = || Value { kind: Some(Kind::Empty(Default::default())) };
    let id = f.post("invoices", vec![
        ("base", integer(100)), ("account", link_cell(account)),
        ("paid", empty()), ("total", empty()), ("due", empty()), ("posted", empty()),
    ]).await.unwrap();
    let payment = |amount| vec![("invoice", link_cell(id)), ("amount", integer(amount))];
    f.post("payments", payment(0)).await.unwrap();
    f.freeze("invoices", id).await.unwrap();
    let before = f.revision("invoices", id).await;
    let first = f.post("payments", payment(10)).await.unwrap();
    assert_eq!(f.revision("invoices", id).await, before);
    assert_eq!(f.read("invoices", id, "paid").await, "0");
    assert_eq!(f.read("invoices", id, "due").await, "100");

    let second = f.post("payments", payment(20)).await.unwrap();
    assert_eq!(f.read("invoices", id, "total").await, "100");
    assert_eq!(f.read("invoices", id, "estimate").await, "100");
    assert_eq!(f.read("accounts", account, "balance").await, "100");
    assert_refused(f.put("invoices", id, vec![("base", integer(150))]).await);
    f.put("payments", second, vec![("amount", integer(60))]).await.unwrap();
    f.delete("payments", first).await.unwrap();
    assert_eq!(f.revision("invoices", id).await, before);
    assert_eq!(f.read("invoices", id, "paid").await, "0");
    assert_eq!(f.read("invoices", id, "due").await, "100");

    crate::common::seal_test_rows(&f.pool, &f.profile, "invoices", &[id]).await;
    let sealed = f.revision("invoices", id).await;
    f.post("payments", payment(10)).await.unwrap();
    assert_eq!(f.revision("invoices", id).await, sealed);
    assert_eq!(f.read("invoices", id, "due").await, "100");
}

#[tokio::test]
async fn frozen_and_sealed_invoices_refuse_ledger_postings() {
    let fixture = Fixture::new().await;
    let invoices = suffixed("ledger_invoices");
    let payments = suffixed("ledger_payments");
    fixture
        .define(
            &invoices,
            vec![
                column("total", "int"),
                ColumnDefinition {
                    quantity_ledger: true,
                    ..column("paid_amount", "int")
                },
                column("remaining_due", "int"),
                column("doubled_total", "int"),
            ],
        )
        .await;
    fixture
        .define(
            &payments,
            vec![
                column("invoice", &format!("link({invoices})")),
                ColumnDefinition {
                    ledger_postings: vec![LedgerPostingDefinition {
                        link_column: "invoice".to_string(),
                        target_column: "paid_amount".to_string(),
                        date_column: String::new(),
                        direction: LedgerPostingDirection::Add.into(),
                    }],
                    ..column("amount", "int")
                },
            ],
        )
        .await;
    let invoice_table_id = fixture.table_id(&fixture.profile, &invoices).await;
    for (target, script) in [
        (
            "remaining_due",
            r#"(decimal-sub (steel_get_column "total") (steel_get_column "paid_amount"))"#.to_string(),
        ),
        (
            "doubled_total",
            r#"(decimal-mul (steel_get_column "total") 2)"#.to_string(),
        ),
    ] {
        server::table_script::post_table_script(
            &fixture.pool,
            common::proto::kompress::table_script::PostTableScriptRequest {
                table_definition_id: invoice_table_id,
                target_column: target.to_string(),
                script,
                description: String::new(),
                enforcement: Default::default(),
                display_equation: String::new(),
            },
        )
        .await
        .unwrap();
    }
    let id = fixture
        .post(
            &invoices,
            vec![
                ("total", integer(100)),
                ("remaining_due", Value { kind: Some(Kind::Empty(Default::default())) }),
                ("doubled_total", integer(200)),
            ],
        )
        .await
        .unwrap();
    fixture
        .post(
            &payments,
            vec![("invoice", link_cell(id)), ("amount", integer(30))],
        )
        .await
        .unwrap();
    assert_eq!(fixture.read(&invoices, id, "paid_amount").await, "30");
    assert_eq!(fixture.read(&invoices, id, "remaining_due").await, "70");
    assert_eq!(fixture.read(&invoices, id, "doubled_total").await, "200");
    assert_eq!(fixture.freeze(&invoices, id).await.unwrap(), FreezeState::Frozen);
    assert_refused(
        fixture.post(&payments, vec![("invoice", link_cell(id)), ("amount", integer(10))]).await,
    );
    assert_eq!(fixture.freeze_state(&invoices, id).await, "frozen");

    assert_refused(
        fixture
            .put(
                &invoices,
                id,
                vec![
                    ("total", integer(120)),
                    ("remaining_due", integer(90)),
                    ("doubled_total", integer(240)),
                ],
            )
            .await,
    );
    assert_eq!(fixture.read(&invoices, id, "paid_amount").await, "30");
    assert_eq!(fixture.read(&invoices, id, "remaining_due").await, "70");
    assert_eq!(fixture.read(&invoices, id, "total").await, "100");
    assert_eq!(fixture.read(&invoices, id, "doubled_total").await, "200");

    let payment = || vec![("invoice", link_cell(id)), ("amount", integer(10))];
    crate::common::seal_test_rows(&fixture.pool, &fixture.profile, &invoices, &[id]).await;
    assert_refused(fixture.post(&payments, payment()).await);
    assert_eq!(fixture.read(&invoices, id, "paid_amount").await, "30");
}

#[tokio::test]
async fn locking_an_ordinary_reference_leaves_the_referring_row_editable() {
    let fixture = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&fixture).await;
    let invoice = fixture.post(&invoices, vec![("title", text("A"))]).await.unwrap();
    let line = fixture
        .post(&lines, vec![("invoice", link_cell(invoice)), ("memo", text("first"))])
        .await
        .unwrap();

    fixture.freeze(&invoices, invoice).await.unwrap();
    fixture.put(&lines, line, vec![("memo", text("updated"))]).await.unwrap();
    assert_eq!(fixture.read(&lines, line, "memo").await, "updated");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_locked_owner_protects_its_lines() {
    let fixture = Fixture::new().await;
    let (invoices, lines) = invoices_and_lines(&fixture).await;
    fixture
        .set_policy(&lines, owned_by("invoice"))
        .await
        .unwrap();
    let issued = fixture
        .post(&invoices, vec![("title", text("Issued"))])
        .await
        .unwrap();
    let draft = fixture
        .post(&invoices, vec![("title", text("Draft"))])
        .await
        .unwrap();
    let line = fixture
        .post(
            &lines,
            vec![("invoice", link_cell(issued)), ("memo", text("first"))],
        )
        .await
        .unwrap();
    let draft_line = fixture
        .post(
            &lines,
            vec![("invoice", link_cell(draft)), ("memo", text("draft"))],
        )
        .await
        .unwrap();

    assert_eq!(
        fixture.freeze(&invoices, issued).await.unwrap(),
        FreezeState::Frozen
    );
    assert_refused(
        fixture
            .post(
                &lines,
                vec![("invoice", link_cell(issued)), ("memo", text("late"))],
            )
            .await,
    );
    assert_refused(
        fixture
            .put(&lines, line, vec![("memo", text("changed"))])
            .await,
    );
    assert_refused(
        fixture
            .put(&lines, line, vec![("invoice", link_cell(draft))])
            .await,
    );
    assert_refused(
        fixture
            .put(&lines, draft_line, vec![("invoice", link_cell(issued))])
            .await,
    );
    assert_refused(fixture.delete(&lines, line).await);
    assert_refused(fixture.snapshot(&lines, line).await);
    // Lines of an open invoice stay editable.
    fixture
        .put(&lines, draft_line, vec![("memo", text("still a draft"))])
        .await
        .unwrap();
    assert_eq!(fixture.read(&lines, line, "memo").await, "first");

    assert_eq!(
        fixture.unfreeze(&invoices, issued, "").await.unwrap(),
        FreezeState::Open
    );
    fixture
        .put(&lines, line, vec![("memo", text("changed"))])
        .await
        .unwrap();
    fixture.snapshot(&lines, line).await.unwrap();
    fixture.move_owned(&lines, draft_line, "invoice", &invoices, issued).await;
    fixture.delete(&lines, line).await.unwrap();
}

#[tokio::test]
async fn newly_created_rows_are_editable_until_sealed() {
    let fixture = Fixture::new().await;
    let events = suffixed("events");
    fixture.define(&events, vec![column("title", "text")]).await;
    let id = fixture
        .post(&events, vec![("title", text("Logged"))])
        .await
        .unwrap();
    assert_eq!(fixture.freeze_state(&events, id).await, "open");
    fixture.put(&events, id, vec![("title", text("Reviewed"))]).await.unwrap();
    crate::common::seal_test_rows(&fixture.pool, &fixture.profile, &events, &[id]).await;
    assert_eq!(fixture.freeze_state(&events, id).await, "sealed");

    assert_refused(
        fixture
            .put(&events, id, vec![("title", text("Edited"))])
            .await,
    );
    assert_refused(fixture.delete(&events, id).await);
    // Sealing never creates a reversible manual lock.
    assert_code(fixture.unfreeze(&events, id, "mistake").await, Code::NotFound);
    assert_eq!(fixture.freeze_state(&events, id).await, "sealed");
    let title = fixture.physical(&events, "title").await;
    let error = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET \"{title}\" = 'raw' WHERE id = $1",
        fixture.relation(&events)
    )))
    .bind(id)
    .execute(&*fixture.pool)
    .await
    .expect_err("a sealed row must refuse raw SQL");
    assert_eq!(
        error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("55000"),
        "{error:?}"
    );
    assert_eq!(fixture.read(&events, id, "title").await, "Reviewed");
}

async fn configure_movement_year(f: &Fixture) -> (i64, Uuid) {
    use common::proto::kompress::accounting::{AccountingPeriodType, ConfigureAccountingPeriodRequest};

    let actor: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ('closer', 'accountant', 'UTC', 'SK') RETURNING id",
    ).fetch_one(&*f.pool).await.unwrap();
    let year = server::modules::accounting::configure_accounting_period(&f.pool, ConfigureAccountingPeriodRequest {
        profile_name: f.profile.clone(),
        period_start: "2017-01-01".into(),
        period_type: AccountingPeriodType::Year.into(),
        ..Default::default()
    }).await.unwrap();
    (year.id, actor)
}

#[tokio::test]
async fn closed_period_date_protects_both_sides_of_each_write_until_reopened() {
    use crate::common::{close_balance_only_fixture, provision_accounting};
    use common::proto::kompress::accounting::{
        AccountingPeriodType, CloseAccountingPeriodRequest, ConfigureClosingPeriodRequest,
        ReopenAccountingPeriodRequest,
    };
    use server::modules::accounting::{configure_closing_period, reopen_accounting_period};

    let f = Fixture::new().await;
    provision_accounting(&f.pool, &f.profile).await;
    let table = "movement";
    f.define(table, vec![column("Day", "date"), column("Units", "int")]).await;
    let policy = |alias: &str| TableLifecyclePolicy {
        closed_period_date_column: Some(alias.into()),
        ..Default::default()
    };
    assert!(f.set_policy(table, policy("Missing")).await.is_err());
    assert!(f.set_policy(table, policy("Units")).await.is_err());
    f.set_policy(table, policy("DAY")).await.unwrap();

    let day = |date: &str| Value { kind: Some(Kind::Temporal(date.into())) };
    let january = day("2017-01-31");
    let february = day("2017-02-01");
    let next_year = day("2018-04-10");
    let blank = f.post(table, vec![("Units", integer(1))]).await.unwrap();
    let first = f.post(table, vec![("Day", january.clone()), ("Units", integer(10))]).await.unwrap();
    let (year, actor) = configure_movement_year(&f).await;
    let month = configure_closing_period(&f.pool, ConfigureClosingPeriodRequest {
        financial_year_id: year,
        period_start: "2017-01-01".into(),
        period_type: AccountingPeriodType::Month.into(),
        ..Default::default()
    }).await.unwrap();
    let close = |period_id| close_balance_only_fixture(&f.pool, CloseAccountingPeriodRequest {
        period_id, ..Default::default()
    }, actor);
    close(month.id).await.unwrap();

    let err = f.post(table, vec![("Day", january.clone())]).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), server::i18n::text_args("server-period-row-closed", &[
        ("start", "2017-01-01".into()), ("end", "2017-01-31".into()),
    ]));
    assert_refused(f.put(table, first, vec![("Units", integer(12))]).await);
    assert_refused(f.put(table, first, vec![("Day", february.clone())]).await);
    assert_refused(f.delete(table, first).await);
    assert_refused(server::tables_data::retire_row(
        &f.pool, &f.profile, table, first, f.revision(table, first).await, None, "retire", &f.indexer,
    ).await);
    assert_refused(f.set_policy(table, Default::default()).await);
    assert_refused(f.post(table, vec![("Units", integer(3))]).await);
    assert_refused(f.put(table, blank, vec![("Day", february.clone())]).await);
    assert_eq!(f.read(table, first, "Units").await, "10");

    let second = f.post(table, vec![("Day", february.clone())]).await.unwrap();
    assert_refused(f.put(table, second, vec![("Day", january.clone())]).await);
    f.put(table, second, vec![("Units", integer(4))]).await.unwrap();
    let later = f.post(table, vec![("Day", next_year.clone()), ("Units", integer(3))]).await.unwrap();
    let err = f.post(table, vec![("Day", day("2016-12-31"))]).await.unwrap_err();
    assert_eq!(err.message(), server::i18n::text_args("server-period-row-closed", &[
        ("start", "2017-01-01".into()), ("end", "2017-01-31".into()),
    ]));
    assert_refused(f.put(table, second, vec![("Day", day("2016-12-31"))]).await);

    close(year).await.unwrap();
    let err = f.post(table, vec![("Day", next_year.clone()), ("Units", integer(3))]).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), server::i18n::text_args("server-period-row-year-closed", &[
        ("start", "2017-01-01".into()), ("end", "2017-12-31".into()),
    ]));
    assert_eq!(f.delete(table, first).await.unwrap_err().message(), err.message());
    assert_refused(f.post(table, vec![("Day", day("2016-12-31"))]).await);
    assert_refused(f.post(table, vec![("Units", integer(3))]).await);
    assert_refused(f.put(table, later, vec![("Units", integer(5))]).await);
    assert_refused(f.delete(table, later).await);
    assert_refused(f.delete(table, second).await);
    assert_refused(f.delete(table, blank).await);
    reopen_accounting_period(&f.pool, ReopenAccountingPeriodRequest {
        period_id: year, ..Default::default()
    }, actor).await.unwrap();
    f.post(table, vec![("Day", next_year)]).await.unwrap();
    f.delete(table, later).await.unwrap();
    f.put(table, first, vec![("Day", february)]).await.unwrap();
    f.put(table, second, vec![("Day", january)]).await.unwrap();
    f.delete(table, blank).await.unwrap();
    f.delete(table, first).await.unwrap();
}

#[tokio::test]
async fn closed_period_date_allows_an_unchanged_live_result() {
    use crate::common::{close_balance_only_fixture, provision_accounting};
    use common::proto::kompress::accounting::CloseAccountingPeriodRequest;
    use common::proto::kompress::table_script::PostTableScriptRequest;

    let f = Fixture::new().await;
    provision_accounting(&f.pool, &f.profile).await;
    f.define("orders", vec![column("stage", "text")]).await;
    f.define("issues", vec![
        column("day", "date"), column("order", "link(orders)"), column("status", "text"),
    ]).await;
    server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id: f.table_id(&f.profile, "issues").await,
        target_column: "status".into(),
        script: r#"(if (equal? (steel_get_column "order" "stage") "s") "cancelled" "issued")"#.into(),
        enforcement: common::blueprint::ScriptEnforcement::Strict.to_proto(),
        ..Default::default()
    }).await.unwrap();
    f.set_policy("issues", TableLifecyclePolicy {
        closed_period_date_column: Some("day".into()), ..Default::default()
    }).await.unwrap();
    let order = f.post("orders", vec![("stage", text("k"))]).await.unwrap();
    let issue = f.post("issues", vec![
        ("day", Value { kind: Some(Kind::Temporal("2017-12-30".into())) }),
        ("order", link_cell(order)),
    ]).await.unwrap();
    let (year, actor) = configure_movement_year(&f).await;
    close_balance_only_fixture(&f.pool, CloseAccountingPeriodRequest {
        period_id: year, ..Default::default()
    }, actor).await.unwrap();

    let revision = f.revision("issues", issue).await;
    f.put("orders", order, vec![("stage", text("fs"))]).await.unwrap();
    assert_eq!(f.revision("issues", issue).await, revision);
    assert_refused(f.put("orders", order, vec![("stage", text("s"))]).await);
    assert_eq!(f.read("orders", order, "stage").await, "fs");
    assert_eq!(f.read("issues", issue, "status").await, "issued");
}
