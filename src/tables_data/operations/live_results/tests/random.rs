use super::*;
use crate::auth::rbac;
use crate::tables_data::operations::row_restore;
use common::proto::kompress::tables_data::{
    RowRestoreAction, RowRestoreDecision, RowRestoreRequest,
};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum Table {
    Product,
    Quote,
    Line,
    Vat,
    Invoice,
    Payment,
    Customer,
    Leaf,
    Branch,
    Root,
}
use Table::*;

const TABLES: [Table; 10] = [
    Product, Quote, Line, Vat, Invoice, Payment, Customer, Leaf, Branch, Root,
];

impl Table {
    fn name(self) -> &'static str {
        match self {
            Product => "product",
            Quote => "quote",
            Line => "line",
            Vat => "vat",
            Invoice => "invoice",
            Payment => "payment",
            Customer => "customer",
            Leaf => "leaf",
            Branch => "branch",
            Root => "root",
        }
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 32) as usize) % n
    }
    fn pick<T: Copy>(&mut self, values: &[T]) -> T {
        values[self.next(values.len())]
    }
}

#[derive(Debug, PartialEq)]
struct Row {
    data: Value,
    frozen: bool,
    manual: bool,
    held: bool,
    stored: Value,
}

impl Row {
    fn get(&self, key: &str) -> Option<i64> {
        self.data[key].as_i64()
    }
    fn input(&self, key: &str) -> i64 {
        self.get(key)
            .unwrap_or_else(|| panic!("missing {key} on {self:?}"))
    }
}

type Rows = BTreeMap<(Table, i64), Row>;

// Fetch all business rows, including deleted rows and the pins and overrides that affect them.
async fn snapshot_query(f: &Fixture) -> String {
    let mut parts = Vec::new();
    for (index, table) in TABLES.iter().enumerate() {
        let id = f.ids(table.name()).await.1;
        let source = table_source::load(f.pool.pool(), id).await.unwrap();
        let columns: Vec<(String, String)> = sqlx::query_as(
            "SELECT display_name, physical_name FROM table_definition_columns
             WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        )
        .bind(id)
        .fetch_all(f.pool.pool())
        .await
        .unwrap();
        let fields = columns
            .iter()
            .map(|(alias, name)| format!("'{alias}', t.{}", table_source::quote(name)))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("SELECT {index} AS kind, t.id, jsonb_build_object({fields}) AS cells,
            t.freeze_state, m.row_id IS NOT NULL, h.row_id IS NOT NULL,
            jsonb_build_array(to_jsonb(t), to_jsonb(m), to_jsonb(h), to_jsonb(p), to_jsonb(l),
                (SELECT count(*) FROM table_row_versions WHERE table_definition_id = {id} AND source_row_id = t.id),
                (SELECT jsonb_agg(q ORDER BY q.effect_index) FROM quantity_ledger_contributions q
                 WHERE q.source_table_definition_id = {id} AND q.source_row_id = t.id))
            FROM {} t
            LEFT JOIN table_row_value_overrides m ON m.table_definition_id = {id} AND m.row_id = t.id
            LEFT JOIN table_row_lookup_suspensions h ON h.table_definition_id = {id} AND h.row_id = t.id
            LEFT JOIN table_row_link_positions p ON p.table_definition_id = {id} AND p.row_id = t.id
            LEFT JOIN table_row_locks l ON l.table_definition_id = {id} AND l.row_id = t.id",
            source.read_sql(),
        ));
    }
    parts.join(" UNION ALL ")
}

async fn snapshot(f: &Fixture, query: &str) -> Rows {
    let rows: Vec<(i32, i64, Value, String, bool, bool, Value)> =
        sqlx::query_as(sqlx::AssertSqlSafe(query.to_owned()))
            .fetch_all(f.pool.pool())
            .await
            .unwrap();
    rows.into_iter()
        .map(|(index, id, data, state, manual, held, stored)| {
            let frozen =
                row_locks::FreezeState::parse(&state).unwrap() != row_locks::FreezeState::Open;
            (
                (TABLES[index as usize], id),
                Row {
                    data,
                    frozen,
                    manual,
                    held,
                    stored,
                },
            )
        })
        .collect()
}

fn active(rows: &Rows, table: Table) -> impl Iterator<Item = (i64, &Row)> {
    rows.iter()
        .filter(move |((kind, _), row)| *kind == table && row.stored[0]["deleted"] == false)
        .map(|((_, id), row)| (*id, row))
}

#[derive(Clone, Copy, Debug)]
enum Step {
    AddLine(i64, i64, i64),
    Pay(i64, i64),
    Edit(Table, i64, i64),
    Move(i64, i64),
    Delete(Table, i64),
    Lock(Table, i64),
    Unlock(Table, i64),
    RestoreLookups(i64),
    Manual(i64, i64),
    Automatic(i64),
    RemoveLeaf(i64, i64),
    RestoreLeaf(i64, i64),
}

fn verify(before: &Rows, after: &Rows, step: Option<Step>) {
    // Each level reads stored inputs. Checking every level also checks intermediate sums.
    for table in TABLES {
        for (id, row) in active(after, table) {
            let previous = before.get(&(table, id));
            let old = |name: &str| previous.unwrap().get(name);
            let check = |name: &str, expected: Option<i64>| {
                let waits = row.frozen && !(table == Invoice && matches!(name, "paid" | "unpaid"));
                assert_eq!(
                    row.get(name),
                    if waits { old(name) } else { expected },
                    "{table:?} {id} {name}"
                );
            };
            let sum = |child: Table, field: &str| {
                let mut values = active(after, child)
                    .filter(|(_, r)| r.input(table.name()) == id)
                    .filter_map(|(_, r)| r.get(field))
                    .peekable();
                values.peek().is_some().then(|| values.sum::<i64>())
            };
            match table {
                Product | Payment | Leaf => {}
                Quote | Line => {
                    let current = after[&(Product, row.input("product"))].input("price");
                    let price = if row.held || table == Quote && previous.is_some() {
                        old("price").unwrap()
                    } else {
                        current
                    };
                    assert_eq!(row.get("price"), Some(price), "{table:?} {id} price");
                    let manual = match step {
                        Some(Step::Manual(line, value)) if table == Line && id == line => {
                            Some(value)
                        }
                        Some(Step::Automatic(line)) if table == Line && id == line => None,
                        _ if previous.is_some_and(|r| r.manual) => old("amount"),
                        _ => None,
                    };
                    assert_eq!(row.manual, manual.is_some());
                    check(
                        "amount",
                        Some(manual.unwrap_or(price * row.input("quantity"))),
                    );
                }
                Vat => {
                    check("base", sum(Line, "amount"));
                    check("tax", row.get("base").map(|v| v * row.input("rate") / 100));
                }
                Invoice => {
                    check("base", sum(Vat, "base"));
                    check("tax", sum(Vat, "tax"));
                    check(
                        "total",
                        row.get("base")
                            .zip(row.get("tax"))
                            .map(|(base, tax)| base + tax),
                    );
                    let paid = sum(Payment, "amount").unwrap_or(0);
                    check("paid", Some(paid));
                    check("unpaid", row.get("total").map(|v| v - paid));
                }
                Customer => check("debt", sum(Invoice, "unpaid")),
                Branch => check("total", sum(Leaf, "value")),
                Root => check("total", sum(Branch, "total")),
            }
        }
    }
}

async fn schema(f: &Fixture) {
    f.define("product", vec![column("price", "int")]).await;
    let mut price = linked_value("price", "product", "price");
    price.linked_value.as_mut().unwrap().mode = LinkMode::Copied.into();
    f.define(
        "quote",
        vec![
            copied("product", "link(product)"),
            price,
            column("quantity", "int"),
            column("amount", "int"),
        ],
    )
    .await;
    f.define(
        "customer",
        vec![column("number", "int"), column("debt", "int")],
    )
    .await;
    f.define(
        "invoice",
        vec![
            column("customer", "link(customer)"),
            column("base", "int"),
            column("tax", "int"),
            column("total", "int"),
            ColumnDefinition {
                quantity_ledger: true,
                ..column("paid", "int")
            },
            column("unpaid", "int"),
        ],
    )
    .await;
    f.define(
        "vat",
        vec![
            column("invoice", "link(invoice)"),
            column("rate", "int"),
            column("base", "int"),
            column("tax", "int"),
        ],
    )
    .await;
    f.define(
        "line",
        vec![
            column("vat", "link(vat)"),
            column("product", "link(product)"),
            linked_value("price", "product", "price"),
            column("quantity", "int"),
            column("amount", "int"),
        ],
    )
    .await;
    f.define(
        "payment",
        vec![
            column("invoice", "link(invoice)"),
            ColumnDefinition {
                ledger_postings: vec![LedgerPostingDefinition {
                    link_column: "invoice".into(),
                    target_column: "paid".into(),
                    direction: LedgerPostingDirection::Add.into(),
                    ..Default::default()
                }],
                ..column("amount", "int")
            },
        ],
    )
    .await;
    f.define(
        "root",
        vec![column("number", "int"), column("total", "int")],
    )
    .await;
    f.define(
        "branch",
        vec![column("root", "link(root)"), column("total", "int")],
    )
    .await;
    f.define(
        "leaf",
        vec![column("branch", "link(branch)"), column("value", "int")],
    )
    .await;
    f.own("leaf", "branch").await;
    let amount =
        r#"(decimal-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#;
    f.formula("quote", "amount", amount).await;
    f.formula_with("line", "amount", amount, ScriptEnforcement::Overridable)
        .await;
    for (table, target, child, input) in [
        ("vat", "base", "line", "amount"),
        ("invoice", "base", "vat", "base"),
        ("invoice", "tax", "vat", "tax"),
        ("customer", "debt", "invoice", "unpaid"),
        ("branch", "total", "leaf", "value"),
        ("root", "total", "branch", "total"),
    ] {
        f.formula(
            table,
            target,
            &format!(r#"(steel_related_aggregate "sum" "{child}" "{input}" "{child}")"#),
        )
        .await;
    }
    f.formula(
        "vat",
        "tax",
        r#"(decimal-div (decimal-mul (steel_get_column "base") (steel_get_column "rate")) 100)"#,
    )
    .await;
    f.formula(
        "invoice",
        "total",
        r#"(decimal-add (steel_get_column "base") (steel_get_column "tax"))"#,
    )
    .await;
    f.formula(
        "invoice",
        "unpaid",
        r#"(decimal-sub (steel_get_column "total") (steel_get_column "paid"))"#,
    )
    .await;
    f.choose("invoice", &["paid", "unpaid"]).await.unwrap();
    let root = f.insert("root", vec![("number", int(1))]).await;
    for i in 1..=3 {
        let product = f.insert("product", vec![("price", int(i * 100))]).await;
        f.insert(
            "quote",
            vec![("product", link(product)), ("quantity", int(i))],
        )
        .await;
        let customer = f.insert("customer", vec![("number", int(i))]).await;
        let invoice = f
            .insert("invoice", vec![("customer", link(customer))])
            .await;
        for rate in [5, 23] {
            let vat = f
                .insert("vat", vec![("invoice", link(invoice)), ("rate", int(rate))])
                .await;
            f.insert(
                "line",
                vec![
                    ("vat", link(vat)),
                    ("product", link(product)),
                    ("quantity", int(i)),
                ],
            )
            .await;
        }
        let branch = f.insert("branch", vec![("root", link(root))]).await;
        f.insert("leaf", vec![("branch", link(branch)), ("value", int(i))])
            .await;
    }
}

async fn recreate_leaf(f: &Fixture, id: i64, version: i64) {
    let table = f.ids("branch").await.1;
    let run = |request, apply| {
        row_restore::run(
            f.pool.pool(),
            request,
            table,
            Uuid::nil(),
            "accountant",
            "SK",
            &f.indexer,
            apply,
        )
    };
    let mut request = RowRestoreRequest {
        profile_name: PROFILE.into(),
        table_name: "branch".into(),
        id,
        version,
        include_owned: true,
        ..Default::default()
    };
    let preview = run(request.clone(), false).await.unwrap();
    assert_eq!(preview.items.len(), 1);
    request.item_decisions.push(RowRestoreDecision {
        key: preview.items[0].decision_key.clone(),
        action: RowRestoreAction::Recreate.into(),
    });
    request.preview_token = run(request.clone(), false).await.unwrap().preview_token;
    run(request, true).await.unwrap();
}

fn generate(rng: &mut Rng, rows: &Rows, missing: &BTreeMap<i64, i64>) -> Step {
    use Step::*;
    let ids = |table| active(rows, table).map(|(id, _)| id).collect::<Vec<_>>();
    let lines = ids(Line);
    let payments = ids(Payment);
    let leaves = ids(Leaf);
    let value = rng.next(9) as i64 + 1;
    let line = rng.pick(&lines);
    let invoice = rng.pick(&ids(Invoice));
    let vat = rng.pick(&ids(Vat));
    let product = rng.pick(&ids(Product));
    let mut steps = vec![
        Edit(Product, product, 100 * value),
        Edit(Quote, rng.pick(&ids(Quote)), value),
        Edit(Line, line, value),
        Edit(Vat, vat, 5 * value),
        Manual(line, 100 * value),
        Pay(invoice, value * 20),
    ];
    if lines.len() < 12 {
        steps.push(AddLine(vat, product, value));
    }
    if lines.len() > 2 && !rows[&(Line, line)].frozen {
        steps.push(Delete(Line, line));
    }
    if !payments.is_empty() {
        let payment = rng.pick(&payments);
        steps.extend([Edit(Payment, payment, 10 * value), Delete(Payment, payment)]);
        if payments.len() > 6 {
            steps.push(Delete(Payment, payment));
        }
    }
    let moves = ids(Vat)
        .into_iter()
        .filter(|v| *v != rows[&(Line, line)].input("vat"))
        .collect::<Vec<_>>();
    steps.push(Move(line, rng.pick(&moves)));
    let candidates = |filter: fn(&Row) -> bool| {
        active(rows, Line)
            .filter(|(_, r)| filter(r))
            .map(|(id, _)| id)
            .collect::<Vec<_>>()
    };
    let manual = candidates(|r| r.manual && !r.frozen);
    if !manual.is_empty() {
        steps.push(Automatic(rng.pick(&manual)));
    }
    let held = candidates(|r| r.held && !r.frozen);
    if !held.is_empty() {
        steps.push(RestoreLookups(rng.pick(&held)));
    }
    for table in [Invoice, Vat, Line, Root] {
        let id = rng.pick(&ids(table));
        steps.push(if rows[&(table, id)].frozen {
            Unlock(table, id)
        } else {
            Lock(table, id)
        });
    }
    if !leaves.is_empty() {
        let leaf = rng.pick(&leaves);
        steps.extend([
            Edit(Leaf, leaf, value),
            RemoveLeaf(leaf, rows[&(Leaf, leaf)].input("branch")),
        ]);
    }
    if !missing.is_empty() {
        let (&id, &version) = missing.iter().nth(rng.next(missing.len())).unwrap();
        steps.push(RestoreLeaf(id, version));
    }
    rng.pick(&steps)
}

async fn apply(f: &Fixture, step: Step, missing: &mut BTreeMap<i64, i64>) -> Result<(), Status> {
    use Step::*;
    match step {
        AddLine(vat, product, n) => {
            f.insert(
                "line",
                vec![
                    ("vat", link(vat)),
                    ("product", link(product)),
                    ("quantity", int(n)),
                ],
            )
            .await;
        }
        Pay(invoice, amount) => {
            f.insert(
                "payment",
                vec![("invoice", link(invoice)), ("amount", int(amount))],
            )
            .await;
        }
        Edit(table, id, value) => {
            let column = match table {
                Product => "price",
                Quote | Line => "quantity",
                Vat => "rate",
                Payment => "amount",
                Leaf => "value",
                _ => unreachable!(),
            };
            f.try_update(table.name(), id, vec![(column, int(value))])
                .await?;
        }
        Move(line, vat) => f.try_update("line", line, vec![("vat", link(vat))]).await?,
        Delete(table, id) => f.delete(table.name(), id).await,
        Lock(table, id) => f.lock(table.name(), id, RowLockLevel::Frozen, vec![]).await,
        Unlock(table, id) => f.unlock(table.name(), id).await,
        RestoreLookups(id) => assert!(f.restore("line", id).await),
        Manual(id, value) => {
            let input = CellWrite {
                ledger_reference: None,
                operation: Some(Operation::Manual(CellValue {
                    kind: Some(Kind::Integer(value)),
                })),
            };
            f.try_update("line", id, vec![("amount", input)]).await?;
        }
        Automatic(id) => {
            let input = CellWrite {
                ledger_reference: None,
                operation: Some(Operation::Automatic(Default::default())),
            };
            f.try_update("line", id, vec![("amount", input)]).await?;
        }
        RemoveLeaf(id, branch) => {
            let version = f.save("branch", branch).await;
            f.delete("leaf", id).await;
            missing.insert(branch, version);
        }
        RestoreLeaf(branch, version) => {
            recreate_leaf(f, branch, version).await;
            missing.remove(&branch);
        }
    }
    Ok(())
}

async fn scenario(pool: sqlx::PgPool, seed: u64) {
    eprintln!("seed {seed}");
    let f = Fixture::new(pool).await;
    schema(&f).await;
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'insert')",
    )
    .bind(rbac::profile_object(PROFILE))
    .execute(f.pool.pool())
    .await
    .unwrap();
    history::editor(&f).await;
    let mut rng = Rng(seed);
    let query = snapshot_query(&f).await;
    let mut rows = snapshot(&f, &query).await;
    verify(&Rows::new(), &rows, None);
    let mut missing = BTreeMap::new();
    for index in 1..=240 {
        let step = generate(&mut rng, &rows, &missing);
        eprintln!("seed {seed} step {index} {step:?}");
        let result = apply(&f, step, &mut missing).await;
        let next = snapshot(&f, &query).await;
        if let Err(error) = result {
            assert_eq!(rows, next, "refused operation changed stored data");
            let expected = match step {
                Step::Edit(table, id, _) => rows[&(table, id)].frozen,
                Step::Move(id, _) => rows[&(Line, id)].held,
                Step::Manual(id, _) => rows[&(Line, id)].frozen,
                _ => false,
            };
            assert!(
                expected && error.code() == Code::FailedPrecondition,
                "unexpected refusal {error}"
            );
            verify(&rows, &next, None);
        } else {
            verify(&rows, &next, Some(step));
        }
        rows = next;
    }
}

#[sqlx::test(migrations = false)]
async fn random_changes(pool: sqlx::PgPool) {
    let seed = std::env::var("LIVE_RESULTS_SEED")
        .map(|s| s.parse().unwrap())
        .unwrap_or(59);
    scenario(pool, seed).await;
}

#[sqlx::test(migrations = false)]
async fn random_changes_second_seed(pool: sqlx::PgPool) {
    scenario(pool, 20261223).await;
}

#[sqlx::test(migrations = false)]
async fn random_changes_third_seed(pool: sqlx::PgPool) {
    scenario(pool, 0xdeadbeef).await;
}
