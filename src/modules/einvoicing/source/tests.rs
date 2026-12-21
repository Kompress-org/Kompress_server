//! Records of ordinary user tables becoming invoices, against a database.

use std::collections::{BTreeMap, HashMap};

use common::proto::kompress::common::Money;
use common::proto::kompress::einvoicing as api;
use common::proto::kompress::einvoicing::{InvoiceField as F, InvoiceProblemKind, InvoiceSection as S};
use common::proto::kompress::table_definition as td;
use common::proto::kompress::tables_data::PutTableDataRequest;
use tokio::sync::mpsc;
use tonic::{Code, Status};

use super::service::{self, Caller};
use crate::auth::rbac;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::{column_mapping, table_resolution, table_source};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::tests::database::{export_blueprint, import_blueprint};
use crate::modules::xml::tests::database::{PROFILE, create_table, insert, setup};

/// The invoice tables as the desktop installs them.
const INVOICE_TABLES: &str = include_str!("tests/invoice_tables.json");

struct Fixture {
    pool: sqlx::PgPool,
    db: DatabaseContext,
    caller: Caller,
    indexer: mpsc::Sender<crate::search::IndexCommand>,
    _indexed: mpsc::Receiver<crate::search::IndexCommand>,
    customer: i64,
    order: i64,
}

impl Fixture {
    async fn new(pool: sqlx::PgPool, customer_mode: td::LinkMode) -> Self {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        // One policy per process. Only the permission test loads its own.
        let _ = rbac::init_rbac(&pool).await;
        import_blueprint(&db, PROFILE, INVOICE_TABLES, writer.actor).await;
        create_table(
            &db,
            "customers",
            &[
                ("company", "text"),
                ("tax no", "text"),
                ("street", "text"),
                ("town", "text"),
                ("zip", "text"),
                ("state", "text"),
                ("credit", "money"),
            ],
        )
        .await;
        let text = |name: &str, field_type: &str| td::ColumnDefinition {
            name: name.into(),
            field_type: field_type.into(),
            ..Default::default()
        };
        crate::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: "orders".into(),
                columns: vec![
                    text("code", "text"),
                    text("ordered", "date"),
                    text("due", "date"),
                    text("paid in", "text"),
                    td::ColumnDefinition { link_mode: customer_mode as i32, ..text("customer", "link(customers)") },
                    text("recipient", "link(customers)"),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        create_table(
            &db,
            "order_items",
            &[
                ("order", "link(orders)"),
                ("product", "text"),
                ("pieces", "numeric"),
                ("measure", "text"),
                ("price", "money"),
                ("vat", "numeric"),
            ],
        )
        .await;
        let customer = insert(
            &db,
            "customers",
            &[
                ("company", "Odberateľ"),
                ("tax no", "2020123456"),
                ("street", "Hlavná 1"),
                ("town", "Košice"),
                ("zip", "04001"),
                ("state", "Slovensko"),
            ],
        )
        .await;
        let (indexer, indexed) = mpsc::channel(1024);
        let mut fixture = Self {
            pool,
            db,
            caller: Caller { role: rbac::SUPERADMIN.into(), actor: writer.actor },
            indexer,
            _indexed: indexed,
            customer,
            order: 0,
        };
        fixture.order = fixture.order("OBJ-1").await;
        fixture
    }

    async fn order(&self, code: &str) -> i64 {
        let customer = self.customer.to_string();
        let order = insert(
            &self.db,
            "orders",
            &[
                ("code", code),
                ("ordered", "2026-12-01"),
                ("due", "2026-12-15"),
                ("paid in", "EUR"),
                ("customer", &customer),
            ],
        )
        .await;
        for (product, pieces, measure, price, vat) in
            [("Stolička", "2", "ks", "10.00", "23"), ("Doprava", "3", "ks", "0.335", "5")]
        {
            let order = order.to_string();
            insert(
                &self.db,
                "order_items",
                &[
                    ("order", &order),
                    ("product", product),
                    ("pieces", pieces),
                    ("measure", measure),
                    ("price", price),
                    ("vat", vat),
                ],
            )
            .await;
        }
        order
    }

    async fn put(&self, source: api::InvoiceSource) -> api::InvoiceSource {
        service::put(&self.db, source).await.unwrap()
    }

    async fn prepare(&self, record_id: i64) -> Result<Result<api::PreparedInvoice, api::InvoiceProblem>, Status> {
        use api::prepare_invoice_response::Result as Outcome;
        let request =
            api::PrepareInvoiceRequest { profile_name: PROFILE.into(), table_name: "orders".into(), record_id };
        Ok(match service::prepare(&self.db, &self.caller, &request).await?.result.unwrap() {
            Outcome::Prepared(prepared) => Ok(prepared),
            Outcome::Problem(problem) => Err(problem),
        })
    }

    async fn create(
        &self,
        record_id: i64,
        draft: Option<api::InvoiceDraft>,
        repeat: bool,
    ) -> Result<api::create_invoice_response::Result, Status> {
        let request = api::CreateInvoiceRequest {
            profile_name: PROFILE.into(),
            table_name: "orders".into(),
            record_id,
            draft,
            repeat,
        };
        Ok(service::create(&self.db, &self.indexer, &self.caller, &request).await?.result.unwrap())
    }

    async fn source(&self, table: &str) -> (i64, table_source::TableSource) {
        let id = table_resolution::resolve_visible_table(&self.db, PROFILE, table)
            .await
            .unwrap()
            .table_definition_id;
        (id, table_source::load(&self.pool, id).await.unwrap())
    }

    /// The filled columns of every row, by public name.
    async fn rows(&self, table: &str) -> Vec<BTreeMap<String, String>> {
        let (id, source) = self.source(table).await;
        let columns = column_mapping::load_table_column_mappings(&self.db, id, &[]).await.unwrap();
        // As text, since a JSON number would lose the scale of an amount.
        let rows: Vec<serde_json::Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT (SELECT jsonb_object_agg(key, value) FROM jsonb_each_text(to_jsonb(entry)))
             FROM {} entry WHERE deleted = FALSE ORDER BY id",
            source.read_sql(),
        )))
        .fetch_all(&self.pool)
        .await
        .unwrap();
        rows.iter()
            .map(|row| {
                columns
                    .iter()
                    .filter_map(|column| {
                        Some((column.display_name.clone(), row[&column.physical_name].as_str()?.to_owned()))
                    })
                    .collect()
            })
            .collect()
    }

    async fn column_id(&self, table: &str, column: &str) -> i64 {
        let (id, _) = self.source(table).await;
        sqlx::query_scalar(
            "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2",
        )
        .bind(id)
        .bind(column)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn revision(&self, table: &str) -> i64 {
        let (id, _) = self.source(table).await;
        sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    /// Renames columns the way the table editor does.
    async fn rename(&self, table: &str, names: &[(&str, &str)]) {
        let (id, _) = self.source(table).await;
        let columns: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, display_name FROM table_definition_columns
             WHERE table_definition_id = $1 ORDER BY ordinal",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await
        .unwrap();
        let columns = columns
            .into_iter()
            .map(|(column_id, name)| td::ColumnPresentation {
                column_id,
                alias: names.iter().find(|(from, _)| *from == name).map_or(name.clone(), |(_, to)| to.to_string()),
            })
            .collect();
        crate::table_definition::set_column_presentation(
            &self.db,
            td::SetColumnPresentationRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                columns,
                expected_row_version: self.revision(table).await,
            },
        )
        .await
        .unwrap();
    }
}

fn bind(section: S, field: F, source: api::invoice_field_binding::Source) -> api::InvoiceFieldBinding {
    api::InvoiceFieldBinding { section: section as i32, field: field as i32, source: Some(source) }
}

fn constant(section: S, field: F, value: &str) -> api::InvoiceFieldBinding {
    bind(section, field, api::invoice_field_binding::Source::Constant(value.into()))
}

fn column(section: S, field: F, link: &str, column: &str, pairs: &[(&str, &str)]) -> api::InvoiceFieldBinding {
    let translations = pairs
        .iter()
        .map(|(from, to)| api::InvoiceValueTranslation { source_value: from.to_string(), invoice_value: to.to_string() })
        .collect();
    let binding = api::InvoiceColumnBinding { column: column.into(), link_column: link.into(), translations };
    bind(section, field, api::invoice_field_binding::Source::Column(binding))
}

/// Everything an order can fill. It has no number of its own to use.
fn source() -> api::InvoiceSource {
    api::InvoiceSource {
        profile_name: PROFILE.into(),
        table_name: "orders".into(),
        line_table: "order_items".into(),
        line_link_column: "order".into(),
        fields: vec![
            column(S::Header, F::IssueDate, "", "ordered", &[]),
            column(S::Header, F::DueDate, "", "due", &[]),
            column(S::Header, F::CurrencyCode, "", "paid in", &[]),
            column(S::Header, F::OrderReference, "", "code", &[]),
            constant(S::Seller, F::Name, "Dodávateľ"),
            constant(S::Seller, F::TaxId, "2020654321"),
            constant(S::Seller, F::VatId, "SK2020654321"),
            constant(S::Seller, F::Street, "Park 1"),
            constant(S::Seller, F::City, "Nitra"),
            constant(S::Seller, F::PostalCode, "94901"),
            constant(S::Seller, F::Country, "SK"),
            column(S::Buyer, F::Name, "customer", "company", &[]),
            column(S::Buyer, F::TaxId, "customer", "tax no", &[]),
            column(S::Buyer, F::Street, "customer", "street", &[]),
            column(S::Buyer, F::City, "customer", "town", &[]),
            column(S::Buyer, F::PostalCode, "customer", "zip", &[]),
            column(S::Buyer, F::Country, "customer", "state", &[("Slovensko", "SK")]),
            constant(S::Payment, F::PaymentMeans, "10"),
            column(S::Line, F::Item, "", "product", &[]),
            column(S::Line, F::Quantity, "", "pieces", &[]),
            column(S::Line, F::Unit, "", "measure", &[("ks", "H87")]),
            column(S::Line, F::UnitPrice, "", "price", &[]),
            constant(S::Line, F::VatCategory, "S"),
            column(S::Line, F::VatRate, "", "vat", &[]),
        ],
    }
}

/// A source that leaves nothing to the operator.
fn complete_source() -> api::InvoiceSource {
    let mut source = source();
    source.fields.push(column(S::Header, F::Number, "", "code", &[]));
    source
}

/// Fills the number, which `source` leaves to the operator.
fn numbered(prepared: &api::PreparedInvoice, number: &str) -> api::InvoiceDraft {
    let mut draft = prepared.draft.clone().unwrap();
    draft.header.retain(|value| value.field != F::Number as i32);
    draft.header.push(api::InvoiceFieldValue {
        field: F::Number as i32,
        value: Some(api::invoice_field_value::Value::Text(number.into())),
    });
    draft
}

fn created(outcome: api::create_invoice_response::Result) -> i64 {
    match outcome {
        api::create_invoice_response::Result::CreatedInvoiceId(id) => id,
        other => panic!("{other:?}"),
    }
}

fn existing(outcome: api::create_invoice_response::Result) -> i64 {
    match outcome {
        api::create_invoice_response::Result::ExistingInvoiceId(id) => id,
        other => panic!("{other:?}"),
    }
}

fn assert_row(row: &BTreeMap<String, String>, expected: &[(&str, &str)]) {
    let expected = expected.iter().map(|(name, value)| (name.to_string(), value.to_string())).collect::<BTreeMap<_, _>>();
    assert_eq!(*row, expected);
}

fn euro(amount: &str) -> Option<Money> {
    Some(Money { amount: amount.into(), currency: "EUR".into() })
}

#[sqlx::test(migrations = false)]
async fn a_record_with_a_customer_and_lines_becomes_an_invoice(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    let saved = fixture.put(source()).await;
    assert_eq!(service::get(&fixture.db, &fixture.caller.role, PROFILE, "orders").await.unwrap(), saved);
    assert_eq!(service::list(&fixture.db, &fixture.caller.role, PROFILE).await.unwrap(), [saved]);

    let prepared = fixture.prepare(fixture.order).await.unwrap().unwrap();
    assert!(prepared.invoice_ids.is_empty());
    // Nothing fills the number, so it is asked for, and the record alone does
    // not make an invoice.
    assert_eq!(prepared.missing.len(), 1);
    assert_eq!(prepared.missing[0].field, F::Number as i32);
    assert_eq!(prepared.missing[0].place.as_ref().unwrap().section, S::Header as i32);
    match fixture.create(fixture.order, None, false).await.unwrap() {
        api::create_invoice_response::Result::Problem(problem) => {
            assert_eq!(problem.kind, InvoiceProblemKind::Missing as i32);
            assert_eq!(problem.field, F::Number as i32);
        }
        other => panic!("{other:?}"),
    }

    let mut draft = numbered(&prepared, "VF1");
    draft.adjustments.push(api::InvoiceAdjustment {
        kind: api::InvoiceAdjustmentKind::Charge as i32,
        values: vec![
            api::InvoiceFieldValue {
                field: F::Amount as i32,
                value: Some(api::invoice_field_value::Value::Money(euro("2").unwrap())),
            },
            api::InvoiceFieldValue {
                field: F::Reason as i32,
                value: Some(api::invoice_field_value::Value::Text("Balné".into())),
            },
            api::InvoiceFieldValue {
                field: F::VatCategory as i32,
                value: Some(api::invoice_field_value::Value::Text("S".into())),
            },
            api::InvoiceFieldValue {
                field: F::VatRate as i32,
                value: Some(api::invoice_field_value::Value::Text("5".into())),
            },
        ],
    });
    let calculated = match service::calculate(&draft).unwrap().result.unwrap() {
        api::calculate_invoice_response::Result::Invoice(invoice) => invoice,
        other => panic!("{other:?}"),
    };
    assert_eq!(calculated.line_amounts, [euro("20.00").unwrap(), euro("1.01").unwrap()]);
    assert_eq!(calculated.payable_amount, euro("27.76"));

    let id = created(fixture.create(fixture.order, Some(draft), false).await.unwrap());
    let parties = fixture.rows("einvoice_parties").await;
    assert_eq!(parties.len(), 2);
    assert_eq!(parties[0]["Name"], "Dodávateľ");
    assert_row(
        &parties[1],
        &[
            ("Name", "Odberateľ"),
            ("Tax ID", "2020123456"),
            ("Street", "Hlavná 1"),
            ("City", "Košice"),
            ("Postal code", "04001"),
            ("Country", "SK"),
        ],
    );
    let invoices = fixture.rows("einvoices").await;
    assert_eq!(invoices.len(), 1);
    for (name, value) in [
        ("Number", "VF1"),
        ("Issue date", "2026-12-01"),
        ("Due date", "2026-12-15"),
        ("Currency code", "EUR"),
        ("Order reference", "OBJ-1"),
        ("Type code", "380"),
        ("Line total", "21.01"),
        ("Charges", "2.00"),
        ("Tax exclusive total", "23.01"),
        ("Tax total", "4.75"),
        ("Tax inclusive total", "27.76"),
        ("Payable amount", "27.76"),
    ] {
        assert_eq!(invoices[0].get(name).map(String::as_str), Some(value), "{name}");
    }
    let invoice = id.to_string();
    let lines = fixture.rows("einvoice_lines").await;
    assert_eq!(lines.len(), 2);
    assert_row(
        &lines[1],
        &[
            ("Invoice", &invoice),
            ("Line ID", "2"),
            ("Item", "Doprava"),
            ("Quantity", "3"),
            ("Unit", "H87"),
            ("Unit price", "0.335"),
            ("VAT category", "S"),
            ("VAT rate", "5"),
            ("Line amount", "1.01"),
        ],
    );
    let vat = fixture.rows("einvoice_vat").await;
    assert_eq!(vat.len(), 2);
    assert_row(
        &vat[1],
        &[
            ("Invoice", &invoice),
            ("VAT category", "S"),
            ("VAT rate", "5"),
            ("Taxable amount", "3.01"),
            ("Tax amount", "0.15"),
        ],
    );
    let adjustments = fixture.rows("einvoice_adjustments").await;
    assert_eq!(adjustments.len(), 1);
    assert_eq!(adjustments[0]["Charge"], "true");
    assert_eq!(fixture.rows("einvoice_payments").await.len(), 1);
    assert!(fixture.rows("einvoice_references").await.is_empty());
    assert_eq!(fixture.prepare(fixture.order).await.unwrap().unwrap().invoice_ids, [id]);
}

#[sqlx::test(migrations = false)]
async fn a_mapping_survives_renames_and_protects_what_it_reads(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    fixture.put(complete_source()).await;
    fixture.rename("order_items", &[("price", "unit cost"), ("order", "for order")]).await;
    fixture.rename("orders", &[("customer", "buyer")]).await;
    let source = service::get(&fixture.db, &fixture.caller.role, PROFILE, "orders").await.unwrap();
    assert_eq!(source.line_link_column, "for order");
    let columns = source
        .fields
        .iter()
        .filter_map(|field| match &field.source {
            Some(api::invoice_field_binding::Source::Column(binding)) => Some((field.field, binding.clone())),
            _ => None,
        })
        .collect::<HashMap<_, _>>();
    assert_eq!(columns[&(F::UnitPrice as i32)].column, "unit cost");
    assert_eq!(columns[&(F::Name as i32)].link_column, "buyer");
    created(fixture.create(fixture.order, None, false).await.unwrap());
}

#[sqlx::test(migrations = false)]
async fn mapped_tables_and_columns_stay_until_the_mapping_is_deleted(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    // Empty tables, as one with rows keeps its structure anyway.
    create_table(&fixture.db, "jobs", &[("code", "text")]).await;
    create_table(&fixture.db, "job_items", &[("job", "link(jobs)"), ("product", "text")]).await;
    fixture
        .put(api::InvoiceSource {
            profile_name: PROFILE.into(),
            table_name: "jobs".into(),
            line_table: "job_items".into(),
            line_link_column: "job".into(),
            fields: vec![
                constant(S::Header, F::CurrencyCode, "EUR"),
                column(S::Line, F::Item, "", "product", &[]),
            ],
        })
        .await;
    for name in ["job", "product"] {
        let refused = crate::table_definition::put_table_definition(
            &fixture.db,
            td::PutTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: "job_items".into(),
                new_table_name: "job_items".into(),
                remove_column_ids: vec![fixture.column_id("job_items", name).await],
                expected_row_version: fixture.revision("job_items").await,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(refused.message().contains("invoice mapping"), "{name}: {refused}");
    }
    let table = |name: &str, revision: i64| {
        crate::table_definition::delete_table(
            &fixture.db,
            td::DeleteTableRequest {
                profile_name: PROFILE.into(),
                table_name: name.into(),
                expected_table_revision: revision,
            },
            false,
        )
    };
    let refused = table("job_items", fixture.revision("job_items").await).await.unwrap_err();
    assert!(refused.message().contains("invoice mapping"), "{refused}");
    service::delete(&fixture.db, PROFILE, "jobs").await.unwrap();
    assert_eq!(service::get(&fixture.db, &fixture.caller.role, PROFILE, "jobs").await.unwrap_err().code(), Code::NotFound);
    table("job_items", fixture.revision("job_items").await).await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn a_mapping_travels_with_blueprints_and_copies(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    let source = fixture.put(source()).await;
    let blueprint = export_blueprint(&fixture.db, PROFILE).await;
    import_blueprint(&fixture.db, "imported", &blueprint, fixture.caller.actor).await;
    crate::table_definition::copy_profile(
        &fixture.db,
        td::CopyProfileRequest {
            source_profile_name: PROFILE.into(),
            target_profile_name: "copied".into(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    for profile in ["imported", "copied"] {
        let arrived = service::get(&fixture.db, &fixture.caller.role, profile, "orders").await.unwrap();
        assert_eq!(arrived, api::InvoiceSource { profile_name: profile.into(), ..source.clone() });
    }
}

#[sqlx::test(migrations = false)]
async fn a_failure_in_the_middle_leaves_no_rows(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    fixture.put(complete_source()).await;
    // The VAT breakdown is written last.
    let (_, vat) = fixture.source("einvoice_vat").await;
    let trigger = format!(
        "CREATE FUNCTION refuse_vat() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse_vat BEFORE INSERT ON {} FOR EACH ROW EXECUTE FUNCTION refuse_vat()",
        vat.physical_relation(),
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(trigger)).execute(&fixture.pool).await.unwrap();
    fixture.create(fixture.order, None, false).await.unwrap_err();
    for table in ["einvoice_parties", "einvoices", "einvoice_lines", "einvoice_payments", "einvoice_vat"] {
        assert!(fixture.rows(table).await.is_empty(), "{table}");
    }
    sqlx::raw_sql("DROP FUNCTION refuse_vat() CASCADE").execute(&fixture.pool).await.unwrap();
    // Nothing remembers the attempt either.
    created(fixture.create(fixture.order, None, false).await.unwrap());
}

#[sqlx::test(migrations = false)]
async fn a_record_is_invoiced_again_only_on_request(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    fixture.put(complete_source()).await;
    let first = created(fixture.create(fixture.order, None, false).await.unwrap());
    assert_eq!(existing(fixture.create(fixture.order, None, false).await.unwrap()), first);
    assert_eq!(fixture.rows("einvoices").await.len(), 1);

    let prepared = fixture.prepare(fixture.order).await.unwrap().unwrap();
    let second = numbered(&prepared, "VF2");
    assert_eq!(existing(fixture.create(fixture.order, Some(second.clone()), false).await.unwrap()), first);
    let second = created(fixture.create(fixture.order, Some(second), true).await.unwrap());
    assert_eq!(fixture.prepare(fixture.order).await.unwrap().unwrap().invoice_ids, [first, second]);
    assert_eq!(existing(fixture.create(fixture.order, None, false).await.unwrap()), second);

    // Another record is free, and deleted invoices do not count.
    created(fixture.create(fixture.order("OBJ-2").await, None, false).await.unwrap());
    let (_, invoices) = fixture.source("einvoices").await;
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET deleted = TRUE", invoices.physical_relation())))
        .execute(&fixture.pool)
        .await
        .unwrap();
    assert!(fixture.prepare(fixture.order).await.unwrap().unwrap().invoice_ids.is_empty());
}

#[sqlx::test(migrations = false)]
async fn concurrent_requests_create_one_invoice(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    fixture.put(source()).await;
    let prepared = fixture.prepare(fixture.order).await.unwrap().unwrap();
    // Different numbers, so that nothing but the claim on the record can stop
    // the second invoice.
    let drafts = ["VF1", "VF2", "VF3"].map(|number| numbered(&prepared, number));
    let [a, b, c] = drafts.map(|draft| fixture.create(fixture.order, Some(draft), false));
    let (a, b, c) = tokio::join!(a, b, c);
    let mut new = Vec::new();
    let mut known = Vec::new();
    for outcome in [a, b, c] {
        match outcome.unwrap() {
            api::create_invoice_response::Result::CreatedInvoiceId(id) => new.push(id),
            api::create_invoice_response::Result::ExistingInvoiceId(id) => known.push(id),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(new.len(), 1);
    assert_eq!(known, [new[0], new[0]]);
    assert_eq!(fixture.rows("einvoices").await.len(), 1);
}

#[sqlx::test(migrations = false)]
async fn links_that_cannot_be_read_are_never_empty(pool: sqlx::PgPool) {
    let fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    let mut mapping = source();
    mapping.fields.push(column(S::Buyer, F::RegistrationId, "recipient", "tax no", &[]));
    fixture.put(mapping.clone()).await;
    // Nobody is linked as the recipient, which an optional field accepts.
    fixture.prepare(fixture.order).await.unwrap().unwrap();

    let problem = async |fixture: &Fixture| fixture.prepare(fixture.order).await.unwrap().unwrap_err();
    let mut foreign = mapping.clone();
    foreign.fields.retain(|field| field.field != F::CurrencyCode as i32);
    foreign.fields.push(constant(S::Header, F::CurrencyCode, "USD"));
    fixture.put(foreign).await;
    assert_eq!(problem(&fixture).await.kind, InvoiceProblemKind::Currency as i32);

    let mut untranslated = mapping.clone();
    for field in &mut untranslated.fields {
        if field.field == F::Unit as i32 {
            *field = column(S::Line, F::Unit, "", "measure", &[("kg", "KGM")]);
        }
    }
    fixture.put(untranslated).await;
    let refused = problem(&fixture).await;
    assert_eq!(refused.kind, InvoiceProblemKind::Untranslated as i32);
    assert_eq!(refused.detail, "measure = ks");

    fixture.put(mapping).await;
    let (_, customers) = fixture.source("customers").await;
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET deleted = TRUE", customers.physical_relation())))
        .execute(&fixture.pool)
        .await
        .unwrap();
    let refused = problem(&fixture).await;
    assert_eq!(refused.kind, InvoiceProblemKind::Unreadable as i32);
    assert_eq!(refused.place.unwrap().section, S::Buyer as i32);
    assert_eq!(fixture.prepare(i64::MAX).await.unwrap_err().code(), Code::NotFound);
}

async fn buyer_after_a_rename(pool: sqlx::PgPool, mode: td::LinkMode) -> String {
    let fixture = Fixture::new(pool, mode).await;
    fixture.put(source()).await;
    let text = common::field_type::FieldType::parse("text").unwrap();
    let company = Cell::parse("Nový názov", &text, None, "company").unwrap().to_proto();
    crate::tables_data::put_table_data(
        &fixture.db,
        PutTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "customers".into(),
            id: fixture.customer,
            data: HashMap::from([("company".to_owned(), company.into())]),
            expected_revision: 1,
        },
        &fixture.indexer,
    )
    .await
    .unwrap();
    let draft = fixture.prepare(fixture.order).await.unwrap().unwrap().draft.unwrap();
    match draft.buyer.into_iter().find(|value| value.field == F::Name as i32).unwrap().value.unwrap() {
        api::invoice_field_value::Value::Text(name) => name,
        other => panic!("{other:?}"),
    }
}

#[sqlx::test(migrations = false)]
async fn a_lookup_link_reads_the_customer_as_it_is(pool: sqlx::PgPool) {
    assert_eq!(buyer_after_a_rename(pool, td::LinkMode::Lookup).await, "Nový názov");
}

#[sqlx::test(migrations = false)]
async fn a_copied_link_reads_the_customer_as_it_was(pool: sqlx::PgPool) {
    assert_eq!(buyer_after_a_rename(pool, td::LinkMode::Copied).await, "Odberateľ");
}

#[sqlx::test(migrations = false)]
async fn every_source_table_has_to_be_readable(pool: sqlx::PgPool) {
    let mut fixture = Fixture::new(pool, td::LinkMode::Lookup).await;
    fixture.put(complete_source()).await;
    fixture.caller.role = "accountant".into();
    let grant = async |fixture: &Fixture, table: &str, action: &str| {
        let object = rbac::resolve_table_object(&fixture.pool, PROFILE, table).await.unwrap().unwrap();
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)")
            .bind(object)
            .bind(action)
            .execute(&fixture.pool)
            .await
            .unwrap();
        rbac::reload(&fixture.pool).await.unwrap();
    };
    rbac::reload(&fixture.pool).await.unwrap();
    for table in ["orders", "order_items", "customers"] {
        assert_eq!(fixture.prepare(fixture.order).await.unwrap_err().code(), Code::PermissionDenied, "{table}");
        let refused = fixture.create(fixture.order, None, false).await.unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied, "{table}");
        // The mapping itself shows columns and constants of these tables.
        let hidden = service::get(&fixture.db, "accountant", PROFILE, "orders").await.unwrap_err();
        assert_eq!(hidden.code(), Code::PermissionDenied, "{table}");
        assert!(service::list(&fixture.db, "accountant", PROFILE).await.unwrap().is_empty(), "{table}");
        grant(&fixture, table, rbac::action::READ).await;
    }
    assert_eq!(service::list(&fixture.db, "accountant", PROFILE).await.unwrap().len(), 1);
    fixture.prepare(fixture.order).await.unwrap().unwrap();
    // Reading is enough to prepare. Creating writes invoice rows, and access
    // to an invoice covers the tables that belong to it.
    for table in ["einvoice_parties", "einvoices"] {
        let refused = fixture.create(fixture.order, None, false).await.unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied, "{table}");
        assert!(fixture.rows("einvoice_parties").await.is_empty());
        grant(&fixture, table, rbac::action::INSERT).await;
    }
    created(fixture.create(fixture.order, None, false).await.unwrap());
}
