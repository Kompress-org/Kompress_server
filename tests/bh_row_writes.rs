#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

use crate::common::{
    SingleColumnAliasChange, link_cell, money_cell, set_single_column_alias, setup_isolated_db,
    temporal_cell, test_profile_name,
};
use ::common::cell_input::value_writes;
use ::common::proto::kompress::common::{CellValue, Empty, LinkValue, cell_value::Kind};
use ::common::proto::kompress::table_definition::{
    BooleanLedgerOperator, ColumnDefinition, LinkMode, MoneyRounding, PostTableDefinitionRequest,
    SetColumnRequiredRequest,
};
use ::common::proto::kompress::table_script::PostTableScriptRequest;
use ::common::proto::kompress::tables_data::{
    BeginTableDataImportRequest, CommitTableDataImportRequest, GetTableDataCountRequest,
    GetTableDataRequest, GetTableDataResponse, ImportLinkMatch, ImportReferenceMatch,
    PostTableDataRequest, PostTableDataResponse, PutTableDataRequest, SaveRowVersionRequest,
    StageTableDataImportRequest, TableDataImportRow, import_link_match::By,
    tables_data_server::TablesData,
};
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::{post_table_definition, set_column_required};
use server::table_script::post_table_script;
use server::tables_data::grpc::TablesDataService;
use server::tables_data::{
    get_table_data, get_table_data_count, post_table_data_for_timezone,
    post_table_data_idempotent_for_timezone, put_table_data, retire_row, save_row_version,
};
use tokio::sync::mpsc;
use tonic::{Request, Status};
use uuid::Uuid;

/// One hour ahead of UTC in January, so a local time and its UTC value differ.
const TIMEZONE: &str = "Europe/Bratislava";

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn rounded_eur(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        currency: "EUR".to_string(),
        rounding: MoneyRounding::HalfUp.into(),
        ..column(name, "money")
    }
}

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn describe(error: &Status) -> String {
    format!("{:?}: {}", error.code(), error.message())
}

struct Bench {
    pool: DatabaseContext,
    profile: String,
    indexer: mpsc::Sender<IndexCommand>,
}

impl Bench {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        let (indexer, mut receiver) = mpsc::channel::<IndexCommand>(100);
        tokio::spawn(async move { while receiver.recv().await.is_some() {} });
        Self {
            pool,
            profile,
            indexer,
        }
    }

    async fn define(&self, table: &str, columns: Vec<ColumnDefinition>, display: &[&str]) {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                columns,
                row_display_columns: display.iter().map(|name| name.to_string()).collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("setup: create table {table}: {}", describe(&error)));
    }

    async fn table_number(&self, table: &str, sql: &'static str) -> i64 {
        sqlx::query_scalar::<_, i64>(sql)
            .bind(&self.profile)
            .bind(table)
            .fetch_one(&self.pool)
            .await
            .unwrap_or_else(|error| panic!("setup: read the definition of {table}: {error}"))
    }

    async fn table_id(&self, table: &str) -> i64 {
        self.table_number(
            table,
            "SELECT definition.id FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2",
        )
        .await
    }

    async fn formula(&self, table: &str, target: &str, script: &str) {
        let table_definition_id = self.table_id(table).await;
        post_table_script(
            &self.pool,
            PostTableScriptRequest {
                table_definition_id,
                target_column: target.to_string(),
                script: script.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "setup: add the formula of {table}.{target}: {}",
                describe(&error)
            )
        });
    }

    fn insert_request(&self, table: &str, fields: Vec<(&str, CellValue)>) -> PostTableDataRequest {
        PostTableDataRequest {
            profile_name: self.profile.clone(),
            table_name: table.to_string(),
            data: value_writes(
                fields
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value)),
            ),
        }
    }

    async fn insert(
        &self,
        table: &str,
        fields: Vec<(&str, CellValue)>,
    ) -> Result<PostTableDataResponse, Status> {
        post_table_data_for_timezone(
            &self.pool,
            self.insert_request(table, fields),
            &self.indexer,
            TIMEZONE,
            None,
        )
        .await
    }

    async fn insert_for_setup(&self, table: &str, fields: Vec<(&str, CellValue)>) -> i64 {
        self.insert(table, fields)
            .await
            .unwrap_or_else(|error| panic!("setup: insert into {table}: {}", describe(&error)))
            .inserted_id
    }

    /// What a client sends again when the reply to its first save was lost.
    async fn insert_with_key(
        &self,
        request: &PostTableDataRequest,
        key: Uuid,
    ) -> Result<PostTableDataResponse, Status> {
        post_table_data_idempotent_for_timezone(
            &self.pool,
            request.clone(),
            Uuid::nil(),
            key,
            &self.indexer,
            TIMEZONE,
            None,
        )
        .await
    }

    async fn read(&self, table: &str, id: i64) -> GetTableDataResponse {
        get_table_data(
            &self.pool,
            GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
            },
        )
        .await
        .unwrap_or_else(|error| panic!("setup: read {table} row {id}: {}", describe(&error)))
    }

    async fn revision(&self, table: &str, id: i64) -> i64 {
        self.read(table, id).await.data["row_revision"]
            .parse()
            .expect("setup: row_revision must be a number")
    }

    async fn update_for_setup(&self, table: &str, id: i64, fields: Vec<(&str, CellValue)>) {
        let expected_revision = self.revision(table, id).await;
        put_table_data(
            &self.pool,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                data: value_writes(
                    fields
                        .into_iter()
                        .map(|(name, value)| (name.to_string(), value)),
                ),
                expected_revision,
            },
            &self.indexer,
        )
        .await
        .unwrap_or_else(|error| panic!("setup: edit {table} row {id}: {}", describe(&error)));
    }

    async fn count(&self, table: &str) -> i64 {
        get_table_data_count(
            &self.pool,
            GetTableDataCountRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("setup: count {table}: {}", describe(&error)))
        .count
    }

    /// Repeats a committed insert and demands the first answer back.
    async fn assert_retry_returns(
        &self,
        request: &PostTableDataRequest,
        key: Uuid,
        first: &PostTableDataResponse,
        meanwhile: &str,
    ) {
        let retried = self.insert_with_key(request, key).await;
        let outcome = match &retried {
            Ok(response) => format!("row {}", response.inserted_id),
            Err(error) => describe(error),
        };
        assert!(
            retried.is_ok_and(|response| response.inserted_id == first.inserted_id),
            "row {} was already saved, then {meanwhile}. Sending the same save again must answer \
             with row {}, but it answered: {outcome}",
            first.inserted_id,
            first.inserted_id
        );
    }
}

/// Imports staged through the same service the clients call.
struct Importer<'a> {
    bench: &'a Bench,
    service: TablesDataService,
    actor: Uuid,
}

impl<'a> Importer<'a> {
    async fn new(bench: &'a Bench) -> Self {
        // Another test of this binary may have installed the policy already.
        let _ = server::auth::rbac::init_rbac(&bench.pool).await;
        let actor =
            sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE role = 'superadmin' LIMIT 1")
                .fetch_one(&bench.pool)
                .await
                .expect("setup: the seeded superadmin must exist");
        let service = TablesDataService {
            db_pool: bench.pool.clone(),
            indexer_tx: bench.indexer.clone(),
        };
        Self {
            bench,
            service,
            actor,
        }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(server::auth::jwt::Claims {
            sub: self.actor,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request
            .extensions_mut()
            .insert(server::auth::middleware::AuthenticatedUser {
                id: self.actor,
                role: server::auth::rbac::SUPERADMIN.to_string(),
            });
        request
    }

    /// Stages the parts in the given order in one session, then commits it.
    async fn import(&self, parts: Vec<(&str, TableDataImportRow)>) -> Result<i64, Status> {
        let import_id = self
            .service
            .begin_table_data_import(self.request(BeginTableDataImportRequest {
                profile_name: self.bench.profile.clone(),
            }))
            .await
            .unwrap_or_else(|error| panic!("setup: begin the import: {}", describe(&error)))
            .into_inner()
            .import_id;
        for (table, row) in parts {
            let expected_table_revision = self
                .bench
                .table_number(
                    table,
                    "SELECT definition.import_revision FROM table_definitions definition
                     JOIN schemas profile ON profile.id = definition.schema_id
                     WHERE profile.name = $1 AND definition.table_name = $2",
                )
                .await;
            self.service
                .stage_table_data_import(self.request(StageTableDataImportRequest {
                    import_id: import_id.clone(),
                    table_name: table.to_string(),
                    rows: vec![row],
                    expected_table_revision,
                }))
                .await
                .unwrap_or_else(|error| {
                    panic!("setup: stage a row of {table}: {}", describe(&error))
                });
        }
        self.service
            .commit_table_data_import(self.request(CommitTableDataImportRequest { import_id }))
            .await
            .map(|response| response.into_inner().inserted_rows)
    }
}

fn product_row(name: &str) -> TableDataImportRow {
    TableDataImportRow {
        data: value_writes([("name".to_string(), text(name))]),
        reference_match: ImportReferenceMatch::Key as i32,
        link_matches: Vec::new(),
    }
}

/// An order naming its product. `matched` asks for the display value by name,
/// otherwise the plain text is left to the normal link rules.
fn order_row(title: &str, product: &str, matched: bool) -> TableDataImportRow {
    let link_matches = if matched {
        vec![ImportLinkMatch {
            link_column: "product".to_string(),
            by: Some(By::DisplayValue(Empty {})),
        }]
    } else {
        Vec::new()
    };
    TableDataImportRow {
        data: value_writes([
            ("title".to_string(), text(title)),
            ("product".to_string(), text(product)),
        ]),
        reference_match: ImportReferenceMatch::Key as i32,
        link_matches,
    }
}

async fn products_and_orders(bench: &Bench) {
    bench
        .define("products", vec![column("name", "text")], &["name"])
        .await;
    bench
        .define(
            "orders",
            vec![column("title", "text"), column("product", "link(products)")],
            &["title"],
        )
        .await;
}

/// Finding: insert_script_context_omits_server_defaults.
#[tokio::test]
async fn a_new_row_formula_reads_the_starting_value_of_every_ledger_column() {
    let bench = Bench::new().await;
    bench
        .define(
            "goods",
            vec![
                column("name", "text"),
                ColumnDefinition {
                    quantity_ledger: true,
                    ..column("stock", "int")
                },
                ColumnDefinition {
                    boolean_ledger: BooleanLedgerOperator::Any.into(),
                    ..column("ready", "boolean")
                },
                column("state", "enum_ledger(expected, received)"),
                column("stock_copy", "int"),
                column("ready_copy", "boolean"),
                column("state_copy", "text"),
            ],
            &["name"],
        )
        .await;
    let copies = [
        ("stock", "stock_copy"),
        ("ready", "ready_copy"),
        ("state", "state_copy"),
    ];
    for (source, copy) in copies {
        bench
            .formula("goods", copy, &format!(r#"(steel_get_column "{source}")"#))
            .await;
    }

    let id = bench
        .insert_for_setup("goods", vec![("name", text("Chair"))])
        .await;
    let row = bench.read("goods", id).await.data;
    for (source, _) in copies {
        assert!(
            !row[source].is_empty(),
            "setup: the new row must start with a value in {source}, row: {row:?}"
        );
    }

    let wrong = copies
        .iter()
        .filter(|(source, copy)| row[*source] != row[*copy])
        .map(|(source, copy)| {
            format!(
                "{source} is {:?} but its formula {copy} is {:?}",
                row[*source], row[*copy]
            )
        })
        .collect::<Vec<_>>();
    assert!(
        wrong.is_empty(),
        "a formula must read the value the new row is saved with: {wrong:?}"
    );
}

/// Finding: insert_script_context_omits_server_defaults, required result.
#[tokio::test]
async fn a_required_formula_over_a_ledger_column_does_not_block_new_rows() {
    let bench = Bench::new().await;
    bench
        .define(
            "goods",
            vec![
                column("name", "text"),
                ColumnDefinition {
                    quantity_ledger: true,
                    ..column("stock", "int")
                },
                ColumnDefinition {
                    required: true,
                    ..column("stock_copy", "int")
                },
            ],
            &["name"],
        )
        .await;
    bench
        .formula("goods", "stock_copy", r#"(steel_get_column "stock")"#)
        .await;

    let inserted = bench.insert("goods", vec![("name", text("Chair"))]).await;
    let refusal = inserted.as_ref().err().map(describe);
    assert!(
        inserted.is_ok(),
        "stock starts at 0, so the required formula has a value and the row must be saved, \
         but it was refused: {refusal:?}"
    );
}

/// Finding: insert_script_context_omits_server_defaults, without any formula.
#[tokio::test]
async fn a_ledger_column_marked_required_does_not_block_new_rows() {
    let bench = Bench::new().await;
    bench
        .define(
            "goods",
            vec![
                column("name", "text"),
                ColumnDefinition {
                    quantity_ledger: true,
                    required: true,
                    ..column("stock", "int")
                },
            ],
            &["name"],
        )
        .await;

    let inserted = bench.insert("goods", vec![("name", text("Chair"))]).await;
    let refusal = inserted.as_ref().err().map(describe);
    assert!(
        inserted.is_ok(),
        "stock starts at 0 and nobody may type it, so the row must be saved, \
         but it was refused: {refusal:?}"
    );
}

/// Finding: write_validates_input_not_stored_row, money.
#[tokio::test]
async fn a_formula_reads_the_rounded_amount_the_row_is_saved_with() {
    let bench = Bench::new().await;
    bench
        .define(
            "offers",
            vec![
                rounded_eur("price"),
                rounded_eur("double"),
                column("note", "text"),
            ],
            &[],
        )
        .await;
    bench
        .formula(
            "offers",
            "double",
            r#"(money-mul (steel_get_column "price") 2)"#,
        )
        .await;

    let id = bench
        .insert_for_setup("offers", vec![("price", money_cell("10.005", "EUR"))])
        .await;
    let created = bench.read("offers", id).await.data;
    assert_eq!(
        created["price"], "10.01",
        "setup: the price column must round 10.005 half up"
    );
    bench
        .update_for_setup("offers", id, vec![("note", text("called the customer"))])
        .await;
    let edited = bench.read("offers", id).await.data;

    assert_eq!(
        (created["double"].as_str(), edited["double"].as_str()),
        ("20.02", "20.02"),
        "the saved price is 10.01, so double must be 20.02 right after the insert and stay so \
         after editing only the note (left: after insert, after the note edit)"
    );
}

/// Finding: write_validates_input_not_stored_row, instants.
#[tokio::test]
async fn a_formula_over_an_instant_does_not_change_when_only_a_note_is_edited() {
    let bench = Bench::new().await;
    bench
        .define(
            "visits",
            vec![
                column("arrived", "instant"),
                column("arrived_text", "text"),
                column("note", "text"),
            ],
            &[],
        )
        .await;
    bench
        .formula("visits", "arrived_text", r#"(steel_get_column "arrived")"#)
        .await;

    let id = bench
        .insert_for_setup(
            "visits",
            vec![("arrived", temporal_cell("2026-01-05T10:00:00"))],
        )
        .await;
    let created = bench.read("visits", id).await.data;
    assert!(
        !created["arrived_text"].is_empty(),
        "setup: the formula must have a result, row: {created:?}"
    );
    bench
        .update_for_setup("visits", id, vec![("note", text("called the customer"))])
        .await;
    let edited = bench.read("visits", id).await.data;
    assert_eq!(
        created["arrived"], edited["arrived"],
        "setup: editing the note must not move the arrival"
    );

    assert_eq!(
        created["arrived_text"], edited["arrived_text"],
        "arrived was not touched, so the formula reading it must keep its result (left: after \
         the insert, right: after editing only the note)"
    );
}

/// Finding: post_retry_revalidates_committed_request, renamed column.
#[tokio::test]
async fn repeating_a_saved_insert_after_a_column_rename_returns_the_saved_row() {
    let bench = Bench::new().await;
    bench
        .define("products", vec![column("name", "text")], &["name"])
        .await;
    let request = bench.insert_request("products", vec![("name", text("Widget"))]);
    let key = Uuid::new_v4();
    let first = bench
        .insert_with_key(&request, key)
        .await
        .unwrap_or_else(|error| panic!("setup: first save: {}", describe(&error)));

    set_single_column_alias(
        &bench.pool,
        SingleColumnAliasChange {
            profile_name: bench.profile.clone(),
            table_name: "products".to_string(),
            old_column_name: "name".to_string(),
            new_column_name: "title".to_string(),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("setup: rename the column: {}", describe(&error)));

    bench
        .assert_retry_returns(&request, key, &first, "its column was renamed")
        .await;
    assert_eq!(bench.count("products").await, 1);
}

/// Finding: post_retry_revalidates_committed_request, retired linked record.
#[tokio::test]
async fn repeating_a_saved_insert_after_its_linked_record_was_retired_returns_the_saved_row() {
    let bench = Bench::new().await;
    products_and_orders(&bench).await;
    let product = bench
        .insert_for_setup("products", vec![("name", text("Widget"))])
        .await;
    let request = bench.insert_request(
        "orders",
        vec![("title", text("First")), ("product", link_cell(product))],
    );
    let key = Uuid::new_v4();
    let first = bench
        .insert_with_key(&request, key)
        .await
        .unwrap_or_else(|error| panic!("setup: first save: {}", describe(&error)));

    let revision = bench.revision("products", product).await;
    if let Err(error) = retire_row(
        &bench.pool,
        &bench.profile,
        "products",
        product,
        revision,
        None,
        "no longer sold",
        &bench.indexer,
    )
    .await
    {
        panic!("setup: retire the product: {}", describe(&error));
    }

    bench
        .assert_retry_returns(&request, key, &first, "its product was retired")
        .await;
    assert_eq!(bench.count("orders").await, 1);
}

/// Finding: post_retry_revalidates_committed_request, accepted link version.
#[tokio::test]
async fn repeating_a_saved_insert_after_its_linked_record_got_a_new_version_returns_the_saved_row()
{
    let bench = Bench::new().await;
    bench
        .define("products", vec![column("name", "text")], &["name"])
        .await;
    bench
        .define(
            "orders",
            vec![
                column("title", "text"),
                ColumnDefinition {
                    link_mode: LinkMode::Copied.into(),
                    ..column("product", "link(products)")
                },
            ],
            &["title"],
        )
        .await;
    let product = bench
        .insert_for_setup("products", vec![("name", text("Widget"))])
        .await;
    let accepted = bench.read("products", product).await.row_version;
    let request = bench.insert_request(
        "orders",
        vec![
            ("title", text("First")),
            (
                "product",
                CellValue {
                    kind: Some(Kind::Link(LinkValue {
                        id: product,
                        version: Some(accepted),
                    })),
                },
            ),
        ],
    );
    let key = Uuid::new_v4();
    let first = bench
        .insert_with_key(&request, key)
        .await
        .unwrap_or_else(|error| panic!("setup: first save: {}", describe(&error)));

    let expected_revision = bench.revision("products", product).await;
    if let Err(error) = save_row_version(
        &bench.pool,
        SaveRowVersionRequest {
            profile_name: bench.profile.clone(),
            table_name: "products".to_string(),
            id: product,
            expected_revision,
        },
        Uuid::nil(),
    )
    .await
    {
        panic!("setup: save a product version: {}", describe(&error));
    }
    let current = bench.read("products", product).await.row_version;
    assert_ne!(
        accepted, current,
        "setup: the product must have moved to a new version"
    );

    bench
        .assert_retry_returns(&request, key, &first, "its product got a new version")
        .await;
    assert_eq!(bench.count("orders").await, 1);
}

/// Finding: post_retry_revalidates_committed_request, the case that already works.
#[tokio::test]
async fn repeating_a_saved_insert_after_a_field_became_required_returns_the_saved_row() {
    let bench = Bench::new().await;
    bench
        .define(
            "products",
            vec![column("name", "text"), column("note", "text")],
            &["name"],
        )
        .await;
    let request = bench.insert_request("products", vec![("name", text("Widget"))]);
    let key = Uuid::new_v4();
    let first = bench
        .insert_with_key(&request, key)
        .await
        .unwrap_or_else(|error| panic!("setup: first save: {}", describe(&error)));
    // A column with an empty value in some row cannot be made required.
    bench
        .update_for_setup(
            "products",
            first.inserted_id,
            vec![("note", text("filled in"))],
        )
        .await;

    let column_id = bench
        .table_number(
            "products",
            "SELECT field.id FROM table_definition_columns field
             JOIN table_definitions definition ON definition.id = field.table_definition_id
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2 AND field.display_name = 'note'",
        )
        .await;
    let expected_row_version = bench
        .table_number(
            "products",
            "SELECT definition.row_revision FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2",
        )
        .await;
    if let Err(error) = set_column_required(
        &bench.pool,
        SetColumnRequiredRequest {
            profile_name: bench.profile.clone(),
            table_name: "products".to_string(),
            column_id,
            required: true,
            expected_row_version,
        },
    )
    .await
    {
        panic!("setup: make the note required: {}", describe(&error));
    }
    assert!(
        bench
            .insert("products", vec![("name", text("Gadget"))])
            .await
            .is_err(),
        "setup: a new row without the note must be refused now"
    );

    bench
        .assert_retry_returns(&request, key, &first, "its note became required")
        .await;
    assert_eq!(bench.count("products").await, 1);
}

/// Finding: import_links_read_outside_transaction, the case that already works.
#[tokio::test]
async fn an_import_links_to_a_record_from_an_earlier_part_of_the_same_import() {
    let bench = Bench::new().await;
    products_and_orders(&bench).await;
    let importer = Importer::new(&bench).await;

    let mut refused = Vec::new();
    for (matched, product) in [(false, "Widget"), (true, "Gadget")] {
        let result = importer
            .import(vec![
                ("products", product_row(product)),
                ("orders", order_row("First", product, matched)),
            ])
            .await;
        match result {
            Ok(rows) => assert_eq!(rows, 2, "both rows of the import must be saved"),
            Err(error) => refused.push(format!("{product}: {}", describe(&error))),
        }
    }
    assert!(
        refused.is_empty(),
        "an order may name a product imported before it in the same import: {refused:?}"
    );
}

/// Finding: import_links_read_outside_transaction, today's shape.
#[tokio::test]
async fn an_import_links_to_a_record_added_after_the_first_lookup() {
    let bench = Bench::new().await;
    products_and_orders(&bench).await;
    let importer = Importer::new(&bench).await;

    let mut refused = Vec::new();
    for (matched, early, late) in [(false, "Widget", "Gadget"), (true, "Lamp", "Table")] {
        let result = importer
            .import(vec![
                ("products", product_row(early)),
                ("orders", order_row("First", early, matched)),
                ("products", product_row(late)),
                ("orders", order_row("Second", late, matched)),
            ])
            .await;
        match result {
            Ok(rows) => assert_eq!(rows, 4, "all four rows of the import must be saved"),
            Err(error) => refused.push(format!("{late}: {}", describe(&error))),
        }
    }
    assert!(
        refused.is_empty(),
        "every order names a product imported before it, so nothing may be refused: {refused:?}"
    );
}
