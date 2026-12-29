//! A shortened copy of the year that sells goods with the shipped invoice tables.
//! Every test starts where the user does: the invoice address book knows only the
//! customer, and the seller is picked on the order's row in `Fakturacia`.

use super::*;
use crate::auth::rbac;
use crate::capabilities::contracts::{RecordEvent, SealedBy};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::table_resolution::resolve_visible_table;
use crate::db::DatabaseContext;
use crate::modules::einvoicing::tests::database::import_blueprint;
use crate::modules::einvoicing::tests::database::ipostar::{PROFILE as SHARED, profile};
use crate::search::IndexCommand;
use crate::table_definition as definitions;
use crate::tables_data::operations::{owner_move, row_batch::TransactionScope};
use crate::tables_data::{self, row_locks};
use common::proto::kompress::common::CellWrite;
use common::proto::kompress::{table_definition as td, tables_data as rows};
use serde_json::Value;
use sqlx::PgPool;
use std::collections::HashMap;
use tokio::sync::mpsc;
use uuid::Uuid;

const YEAR: &str = "rok_2027";
const DATES: &str = "Stav podľa dátumov";
const INVOICES: &str = "Faktúra zo Zákazky";
const DEBTS: &str = "Evidencia vystavených faktúr";
const IBAN_A: &str = "SK3112000000198742637541";
const IBAN_B: &str = "DE89370400440532013000";

struct Year {
    db: DatabaseContext,
    actor: Uuid,
    indexer: mpsc::Sender<IndexCommand>,
    _indexed: mpsc::Receiver<IndexCommand>,
}

/// A company of the directory and its row in the address book of the year.
#[derive(Clone, Copy)]
struct Firm {
    company: i64,
    address: i64,
}

#[derive(Clone, Copy)]
struct Order {
    id: i64,
    posting: i64,
}

/// The rows one order has in the invoice tables.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Draft {
    invoice: i64,
    account: i64,
    seller: i64,
}

fn text(value: &str) -> Cell {
    Cell::Text(value.into())
}

fn link(id: i64) -> Cell {
    Cell::Link { id, version: None }
}

fn day(value: &str) -> Cell {
    Cell::Temporal(value.into())
}

/// What a person types over a value that is filled in by itself.
fn typed(value: &str) -> CellWrite {
    CellWrite::manual(text(value).to_proto())
}

fn key(error: &Status) -> &str {
    error.metadata().get("kompress-message-key").map_or("", |key| key.to_str().unwrap())
}

fn year() -> Value {
    serde_json::from_str(include_str!("year.json")).unwrap()
}

/// The same connections, saved in the opposite order.
fn reversed() -> Value {
    let mut year = year();
    year["profile"]["table_connections"].as_array_mut().unwrap().reverse();
    year
}

impl Year {
    async fn new(pool: &PgPool, year: Value) -> Self {
        let (db, admin) = profile(pool).await;
        Self::import(pool, db, admin, year).await
    }

    async fn import(pool: &PgPool, db: DatabaseContext, admin: Uuid, year: Value) -> Self {
        import_blueprint(&db, YEAR, &year.to_string(), admin).await;

        sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('accountant', 'data', FALSE) ON CONFLICT DO NOTHING")
            .execute(pool).await.unwrap();
        for action in ["read", "insert", "update", "delete"] {
            sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:*', $1) ON CONFLICT DO NOTHING")
                .bind(action).execute(pool).await.unwrap();
        }
        let actor = sqlx::query_scalar(
            "INSERT INTO users (username, role, phone_country) VALUES ('clerk', 'accountant', 'SK') RETURNING id",
        ).fetch_one(pool).await.unwrap();
        if rbac::init_rbac(pool).await.is_err() {
            rbac::reload(pool).await.unwrap();
        }
        let (indexer, _indexed) = mpsc::channel(4096);
        Self { db, actor, indexer, _indexed }
    }

    async fn insert(&self, profile: &str, table: &str, cells: &[(&str, Cell)]) -> i64 {
        tables_data::post_table_data_idempotent_for_timezone(
            &self.db,
            rows::PostTableDataRequest {
                profile_name: profile.into(),
                table_name: table.into(),
                data: common::cell_input::value_writes(
                    cells.iter().map(|(name, value)| ((*name).into(), value.to_proto())),
                ),
            },
            self.actor,
            Uuid::new_v4(),
            &self.indexer,
            "UTC",
            None,
        ).await.unwrap().inserted_id
    }

    async fn get(&self, profile: &str, table: &str, id: i64) -> HashMap<String, String> {
        tables_data::get_table_data(&self.db, rows::GetTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            id,
        }).await.unwrap().data
    }

    async fn value(&self, profile: &str, table: &str, id: i64, name: &str) -> String {
        self.get(profile, table, id).await.remove(name).unwrap_or_default()
    }

    async fn change(&self, profile: &str, table: &str, id: i64, fields: &[(&str, CellWrite)]) -> rows::PutTableDataRequest {
        rows::PutTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            id,
            expected_revision: self.value(profile, table, id, "row_revision").await.parse().unwrap(),
            data: fields.iter().map(|(name, value)| ((*name).into(), value.clone())).collect(),
        }
    }

    async fn edit(&self, profile: &str, table: &str, id: i64, fields: &[(&str, CellWrite)]) -> Result<(), Status> {
        let request = self.change(profile, table, id, fields).await;
        tables_data::put_table_data_for_actor_timezone(&self.db, request, self.actor, &self.indexer, "UTC", None)
            .await.map(|_| ())
    }

    async fn delete(&self, profile: &str, table: &str, id: i64) -> Result<(), Status> {
        let request = rows::DeleteTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            record_id: id,
            expected_revision: self.value(profile, table, id, "row_revision").await.parse().unwrap(),
        };
        tables_data::delete_table_data(&self.db, request, &self.indexer, Some(self.actor)).await.map(|_| ())
    }

    /// The live rows of a table, and how many it ever had.
    async fn rows(&self, profile: &str, table: &str) -> (Vec<i64>, i64) {
        let id = resolve_visible_table(self.db.pool(), profile, table).await.unwrap().table_definition_id;
        let source = table_source::load(self.db.pool(), id).await.unwrap();
        let live = format!("SELECT id FROM {} WHERE NOT deleted ORDER BY id", source.read_sql());
        let ever = format!("SELECT count(*) FROM {}", source.physical_relation());
        (
            sqlx::query_scalar(sqlx::AssertSqlSafe(live)).fetch_all(self.db.pool()).await.unwrap(),
            sqlx::query_scalar(sqlx::AssertSqlSafe(ever)).fetch_one(self.db.pool()).await.unwrap(),
        )
    }

    async fn firm(&self, name: &str, city: &str, number: &str) -> Firm {
        let company = self.insert(SHARED, "company_directory", &[
            ("name", text(name)), ("city", text(city)), ("street", text("Hlavná 1")), ("postal_code", text("81101")),
            ("country_code", text("SK")), ("registration_number", text(number)),
            ("tax_id", text(&format!("20{number}"))), ("vat_id", text(&format!("SK20{number}"))),
        ]).await;
        let address = self.insert(SHARED, "adresar", &[("Firma", link(company))]).await;
        Firm { company, address }
    }

    /// A row a person entered in the address book of the invoices.
    async fn party(&self, firm: Firm, details: &[(&str, Cell)]) -> i64 {
        let mut cells = vec![("Firma", link(firm.company))];
        cells.extend(details.iter().cloned());
        self.insert(SHARED, "einvoice_adresar", &cells).await
    }

    async fn review(&self, connection: &str, order: Order) -> Option<Value> {
        self.reviewed(connection, order.id).await
    }

    async fn reviewed(&self, connection: &str, order: i64) -> Option<Value> {
        sqlx::query_scalar(
            "SELECT r.taken FROM table_connection_reviews r JOIN table_connections c ON c.id = r.connection_id
             WHERE c.name = $1 AND r.source_id = $2",
        ).bind(connection).bind(order).fetch_optional(self.db.pool()).await.unwrap()
    }

    /// A new order of two chairs for 150 € and one book for 20 €.
    async fn order(&self, number: &str, customer: Firm) -> Order {
        let order = self.empty_order(number, customer).await;
        for (item, rate, count, price) in [("Stolička", 23, 2, "150.00"), ("Kniha", 5, 1, "20.00")] {
            self.insert(YEAR, "Tovar", &[
                ("C.Zakazky", link(order.id)), ("Tovar", text(item)), ("DPH %", Cell::Decimal(rate.into())),
                ("PocetMJ", Cell::Decimal(count.into())),
                ("JPC", Cell::Money(common::iso_money::money_from_strings("EUR", price).unwrap())),
            ]).await;
        }
        order
    }

    async fn empty_order(&self, number: &str, customer: Firm) -> Order {
        let id = self.insert(YEAR, "Zakazka", &[("C.Zakazky", text(number)), ("Odberatel", link(customer.address))]).await;
        let dates = self.reviewed(DATES, id).await.unwrap();
        Order { id, posting: dates["rows"][0]["targets"]["entry"].as_i64().unwrap() }
    }

    /// Picks our own firm. The program asks to confirm what this changes, as it asks a person.
    async fn choose(&self, order: Order, seller: Firm) -> Result<(), Status> {
        let request = self.change(YEAR, "Fakturacia", order.posting, &[("Dodavatel", link(seller.address).to_proto().into())]).await;
        self.confirm(request).await
    }

    async fn confirm(&self, request: rows::PutTableDataRequest) -> Result<(), Status> {
        let mut review = rows::OwnerMoveReview::default();
        for apply in [false, true] {
            let (_, preview) = owner_move::run(
                &self.db, &self.indexer, request.clone(), self.actor, "UTC", None, false, &[], None, review, apply,
            ).await?;
            review = rows::OwnerMoveReview { preview_token: preview.preview_token, ..Default::default() };
        }
        Ok(())
    }

    /// The last dates and the number make the invoice.
    async fn finish(&self, order: Order, number: &str) -> Draft {
        self.edit(YEAR, "Zakazka", order.id, &[
            ("Datum_dodania", day("2027-01-04").to_proto().into()),
            ("Datum_vystavenia", day("2027-01-05").to_proto().into()),
            ("Datum_splatnosti", day("2027-01-19").to_proto().into()),
            ("C.Faktury", text(number).to_proto().into()),
        ]).await.unwrap();
        assert_eq!(self.value(YEAR, "Zakazka", order.id, "Stav").await, "k");
        self.draft(order).await
    }

    async fn draft(&self, order: Order) -> Draft {
        let taken = self.review(INVOICES, order).await.unwrap();
        let row = |key: &str| taken["rows"][0]["targets"][key].as_i64().unwrap();
        Draft { invoice: row("invoice"), account: row("account"), seller: row("seller") }
    }

    /// The columns of an invoice in which a typed value stands over the filled one.
    async fn typed_over(&self, invoice: i64) -> Vec<String> {
        let table = resolve_visible_table(self.db.pool(), SHARED, "einvoices").await.unwrap().table_definition_id;
        sqlx::query_scalar(
            "SELECT col.display_name FROM table_row_value_overrides typed
             JOIN table_definition_columns col ON col.table_definition_id = typed.table_definition_id AND col.physical_name = typed.target_column
             WHERE typed.table_definition_id = $1 AND typed.row_id = $2 ORDER BY col.display_name",
        ).bind(table).bind(invoice).fetch_all(self.db.pool()).await.unwrap()
    }
}

#[test]
fn a_place_is_found_below_its_element_and_in_any_of_several() {
    assert!(within("cac:PayeeParty/cac:PartyName/cbc:Name", "cac:PayeeParty"));
    assert!(within("cac:PaymentMeans[2]/cac:PayeeFinancialAccount/cbc:ID", "cac:PaymentMeans/cac:PayeeFinancialAccount"));
    assert!(within("cac:PaymentMeans/cac:PaymentMandate/cbc:ID", "cac:PaymentMeans/cac:PaymentMandate/cbc:ID"));
    assert!(!within("cac:PaymentMeans/cac:PaymentMandate/cac:PayerFinancialAccount/cbc:ID", "cac:PaymentMeans/cac:PaymentMandate/cbc:ID"));
    assert!(!within("cac:PayeePartyName/cbc:Name", "cac:PayeeParty"));
    assert!(!within("cac:PaymentMeans", "cac:PaymentMeans/cac:PayeeFinancialAccount"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_same_draft_follows_the_seller_there_and_back(pool: PgPool) {
    let f = Year::new(&pool, year()).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let buyer = f.party(customer, &[]).await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    let c = f.firm("Gama", "Košice", "10000004").await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    assert!(f.review(INVOICES, order).await.is_none());
    let first = f.finish(order, "2700001").await;
    assert_ne!(first.seller, buyer);
    assert_eq!(f.value(SHARED, "einvoice_adresar", first.seller, "Firma").await, a.company.to_string());
    f.edit(SHARED, "einvoices", first.invoice, &[("Note", text("Nechať").to_proto().into())]).await.unwrap();

    // Nobody else uses this row, and only the person knows what is in it now.
    f.edit(SHARED, "einvoice_adresar", first.seller, &[
        ("Ucet", text(IBAN_A).to_proto().into()), ("Banka", text("Tatra banka").to_proto().into()),
        ("Kontakt", text("Eva").to_proto().into()),
    ]).await.unwrap();
    let seller_b = f.party(b, &[("Ucet", text(IBAN_B)), ("Currency code", text("CZK"))]).await;

    let debt = f.review(DEBTS, order).await.unwrap()["rows"][0]["targets"]["issued_invoice"].as_i64().unwrap();
    let payment = f.insert(SHARED, "Uhrada", &[
        ("Datum", day("2027-01-06")), ("Faktura", link(debt)),
        ("Suma", Cell::Money(common::iso_money::money_from_strings("EUR", "100.00").unwrap())),
    ]).await;
    let below = async || {
        let mut found = Vec::new();
        for table in ["einvoice_lines", "einvoice_vat", "einvoice_accounts", "einvoices"] {
            found.push(f.rows(SHARED, table).await);
        }
        found
    };
    let before = below().await;
    let expect = async |seller: i64, name: &str, city: &str, number: &str, contact: &str, iban: &str| {
        assert_eq!(f.draft(order).await, Draft { seller, ..first });
        let header = f.get(SHARED, "einvoices", first.invoice).await;
        let read = |name: &str| header.get(name).cloned().unwrap_or_default();
        assert_eq!((read("Seller"), read("Buyer")), (seller.to_string(), buyer.to_string()));
        assert_eq!((read("Seller name"), read("Seller city")), (name.into(), city.into()));
        assert_eq!(read("Seller vat id"), format!("SK20{number}"));
        assert_eq!(read("Seller electronic address"), format!("20{number}"));
        assert_eq!(read("Seller contact"), contact);
        // A seller without a currency, or with another one, does not decide about these amounts.
        assert_eq!((read("Currency code"), read("Tax inclusive total")), ("EUR".into(), "390.00".into()));
        assert_eq!((read("Buyer name"), read("Note")), ("Kupec".into(), "Nechať".into()));
        assert_eq!(f.value(SHARED, "einvoice_accounts", first.account, "IBAN").await, iban);
        assert_eq!(f.value(SHARED, "Evidencia_faktur", debt, "Spolu").await, "390.00");
        assert_eq!(f.value(SHARED, "Uhrada", payment, "Faktura").await, debt.to_string());
        assert_eq!(f.value(SHARED, "Evidencia_faktur", debt, "Uhradene").await, "100.00");
        assert_eq!(f.value(SHARED, "Evidencia_faktur", debt, "Zostava").await, "290.00");
        // The lines, the rates and the account are the rows from before, not new ones.
        assert_eq!(below().await, before);
    };
    let kept = async |row: i64| {
        let details = f.get(SHARED, "einvoice_adresar", row).await;
        assert_eq!((details["Ucet"].as_str(), details["Banka"].as_str(), details["Kontakt"].as_str()), (IBAN_A, "Tatra banka", "Eva"));
        let table = resolve_visible_table(f.db.pool(), SHARED, "einvoice_adresar").await.unwrap().table_definition_id;
        let locks: i64 = sqlx::query_scalar("SELECT count(*) FROM table_row_locks WHERE table_definition_id = $1 AND row_id = $2")
            .bind(table).bind(row).fetch_one(f.db.pool()).await.unwrap();
        assert_eq!(locks, 0);
        let taken = f.review(INVOICES, order).await.unwrap();
        assert!(!taken["created"].as_array().unwrap().contains(&serde_json::json!(["seller", row])), "{taken}");
    };
    f.choose(order, b).await.unwrap();
    expect(seller_b, "Beta", "Trnava", "10000003", "", IBAN_B).await;
    kept(first.seller).await;
    f.choose(order, a).await.unwrap();
    expect(first.seller, "Alfa", "Nitra", "10000002", "Eva", IBAN_A).await;
    kept(first.seller).await;

    // The program adds the third firm. It has no account, and nobody entered anything in it.
    f.choose(order, c).await.unwrap();
    let seller_c = f.draft(order).await.seller;
    expect(seller_c, "Gama", "Košice", "10000004", "", "").await;
    f.choose(order, b).await.unwrap();
    expect(seller_b, "Beta", "Trnava", "10000003", "", IBAN_B).await;
    assert!(!f.rows(SHARED, "einvoice_adresar").await.0.contains(&seller_c));
    f.choose(order, a).await.unwrap();
    expect(first.seller, "Alfa", "Nitra", "10000002", "Eva", IBAN_A).await;
    assert_eq!(f.rows(SHARED, "einvoice_adresar").await.0, [buyer, first.seller, seller_b]);

    // While it is being sent, and once it is issued, the seller stays.
    let table = resolve_visible_table(f.db.pool(), SHARED, "einvoices").await.unwrap().table_definition_id;
    let source = table_source::load(f.db.pool(), table).await.unwrap();
    let mut tx = f.db.begin().await.unwrap();
    row_locks::acquire_row_lock(&mut tx, &source, source.schema_id, table, first.invoice, row_locks::RowLockSpec {
        owner_module: crate::modules::einvoicing::ID.into(), owner_ref: "pending".into(),
        lock_level: row_locks::RowLockLevel::Frozen, locked_columns: vec![], locked_by: Some(f.actor),
        reason: "Sending".into(),
    }).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(f.choose(order, b).await.unwrap_err().code(), Code::FailedPrecondition);
    expect(first.seller, "Alfa", "Nitra", "10000002", "Eva", IBAN_A).await;
    let mut tx = f.db.begin().await.unwrap();
    row_locks::release_row_lock(
        &mut tx, &source, source.schema_id, table, first.invoice, crate::modules::einvoicing::ID, "pending", Some(f.actor),
    ).await.unwrap();
    crate::capabilities::registry().record_event(&mut TransactionScope::Borrowed(&mut tx), table, first.invoice, RecordEvent::Sealed {
        pool: f.db.pool(), at: jiff::Timestamp::now(), by: SealedBy::Document,
    }).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(f.value(YEAR, "Zakazka", order.id, "Stav").await, "fv");
    assert_eq!(f.choose(order, b).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(f.value(YEAR, "Fakturacia", order.posting, "Dodavatel").await, a.address.to_string());
    expect(first.seller, "Alfa", "Nitra", "10000002", "Eva", IBAN_A).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn exported_invoice_routes_from_the_current_seller_to_the_same_buyer(pool: PgPool) {
    use crate::modules::einvoicing::{postman::routing::Metadata, received::CAC, ubl::Node};
    use crate::modules::xml;

    let f = Year::new(&pool, year()).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    f.party(a, &[("Ucet", text(IBAN_A))]).await;
    f.party(b, &[("Ucet", text(IBAN_B))]).await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    let mapping = xml::service::template(&f.db, SHARED, "Peppol invoice").await.unwrap();
    let exported = async |seller: &str, former: &str, iban: &str| {
        let body = xml::service::export(&f.db, SHARED, &mapping, draft.invoice).await.unwrap();
        let document = xml::parse(&body).unwrap();
        let now = jiff::Timestamp::now();
        let route = Metadata::for_sender(&document, now, &format!("0245:{seller}")).unwrap();
        assert_eq!(route.document_id, "2700001");
        assert_eq!(route.sender_participant_id, format!("0245:{seller}"));
        assert_eq!(route.receiver_participant_id, "0245:2010000001");
        assert!(Metadata::for_sender(&document, now, &format!("0245:{former}")).is_err());
        let root = Node(&document);
        let supplier = root.one(CAC, "AccountingSupplierParty").unwrap().one(CAC, "Party").unwrap();
        assert_eq!(supplier.one(CAC, "PartyTaxScheme").unwrap().value("CompanyID").unwrap(), format!("SK{seller}"));
        let payment = root.one(CAC, "PaymentMeans").unwrap();
        assert_eq!(payment.one(CAC, "PayeeFinancialAccount").unwrap().value("ID").unwrap(), iban);
        assert_eq!(root.children(CAC, "PayeeParty").count(), 0);
    };
    exported("2010000002", "2010000003", IBAN_A).await;
    f.choose(order, b).await.unwrap();
    exported("2010000003", "2010000002", IBAN_B).await;
    f.choose(order, a).await.unwrap();
    exported("2010000002", "2010000003", IBAN_A).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_interrupted_delivery_still_prevents_switching_sellers(pool: PgPool) {
    use crate::modules::einvoicing::{service, storage, tests::database::{CHANNEL, ipostar::configure}};

    let f = Year::new(&pool, year()).await;
    configure(&f.db, "0245:2010000002", "fixture").await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    f.party(a, &[("Ucet", text(IBAN_A))]).await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    let blocked = async || {
        let error = f.choose(order, b).await.unwrap_err();
        assert_eq!(key(&error), "server-connect-sending", "{error}");
        assert_eq!(f.draft(order).await, draft);
        assert_eq!(f.value(YEAR, "Fakturacia", order.posting, "Dodavatel").await, a.address.to_string());
        assert_eq!(f.value(SHARED, "einvoice_accounts", draft.account, "IBAN").await, IBAN_A);
    };
    // Reserve locally, then simulate losing the worker before a reply arrives.
    let reservation = service::reserve_for_test(&f.db, SHARED, CHANNEL, draft.invoice, true).await;
    blocked().await;
    drop(reservation);
    storage::release_abandoned(&f.db, SHARED).await;
    let history = service::list_deliveries(&f.db, SHARED, CHANNEL, draft.invoice).await.unwrap();
    assert_eq!(history[0].submission_advice, crate::i18n::text("server-postman-uncertain"));
    blocked().await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn values_typed_over_the_former_seller_do_not_stay(pool: PgPool) {
    let f = Year::new(&pool, year()).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    let seller_b = f.party(b, &[("Ucet", text(IBAN_B)), ("tel.", text("+421900000003"))]).await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    f.edit(SHARED, "einvoices", draft.invoice, &[
        ("Seller name", typed("Alfa v konkurze")), ("Seller vat id", typed("SK9999999999")),
        ("Seller telephone", typed("+421900000002")), ("Seller electronic address", typed("9999999999")),
        ("Buyer telephone", typed("+421900000001")),
    ]).await.unwrap();
    f.edit(SHARED, "einvoice_accounts", draft.account, &[("IBAN", text(IBAN_A).to_proto().into())]).await.unwrap();

    // Another change of the order leaves them alone, also the account.
    f.edit(YEAR, "Zakazka", order.id, &[("C.Faktury", text("2700002").to_proto().into())]).await.unwrap();
    let header = f.get(SHARED, "einvoices", draft.invoice).await;
    assert_eq!((header["Number"].as_str(), header["Seller name"].as_str()), ("2700002", "Alfa v konkurze"));
    assert_eq!(header["Seller electronic address"], "9999999999");
    assert_eq!(f.value(SHARED, "einvoice_accounts", draft.account, "IBAN").await, IBAN_A);
    assert_eq!(f.typed_over(draft.invoice).await.len(), 5);

    f.choose(order, b).await.unwrap();
    assert_eq!(f.draft(order).await, Draft { seller: seller_b, ..draft });
    let header = f.get(SHARED, "einvoices", draft.invoice).await;
    for (name, value) in [
        ("Seller name", "Beta"), ("Seller vat id", "SK2010000003"), ("Seller telephone", "+421900000003"),
        ("Seller electronic address", "2010000003"), ("Buyer telephone", "+421900000001"),
    ] {
        assert_eq!(header[name], value, "{name}");
    }
    assert_eq!(f.typed_over(draft.invoice).await, ["Buyer telephone"]);
    assert_eq!(f.value(SHARED, "einvoice_accounts", draft.account, "IBAN").await, IBAN_B);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_seller_name_copied_through_a_second_link_follows_the_switch(pool: PgPool) {
    let mut preset: Value = serde_json::from_str(crate::modules::einvoicing::presets::SK_EFAKTURA).unwrap();
    let invoice = preset["tables"].as_array_mut().unwrap().iter_mut().find(|table| table["name"] == "einvoices").unwrap();
    let columns = invoice["columns"].as_array_mut().unwrap();
    let index = columns.iter().position(|column| column["name"] == "Seller name").unwrap();
    columns[index]["linked_value"] = serde_json::json!({
        "link_column": "Seller company", "source_column": "name", "mode": "Copied", "overridable": true
    });
    columns.insert(index, serde_json::json!({
        "name": "Seller company",
        "linked_value": {"link_column": "Seller", "source_column": "Firma", "mode": "Copied"}
    }));
    let (db, writer) = crate::modules::xml::tests::database::setup(&pool, &[]).await;
    import_blueprint(&db, SHARED, &preset.to_string(), writer.actor).await;
    let f = Year::import(&pool, db, writer.actor, year()).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    f.edit(SHARED, "einvoices", draft.invoice, &[("Seller name", typed("Alfa v konkurze"))]).await.unwrap();
    f.choose(order, b).await.unwrap();
    assert_eq!(f.value(SHARED, "einvoices", draft.invoice, "Seller name").await, "Beta");
    assert!(f.typed_over(draft.invoice).await.is_empty());
    f.choose(order, a).await.unwrap();
    assert_eq!(f.value(SHARED, "einvoices", draft.invoice, "Seller name").await, "Alfa");
}

/// Gives a column another name. The mapping of the invoice keeps pointing at it.
async fn rename(f: &Year, table: &str, from: &str, to: &str) {
    let id = resolve_visible_table(f.db.pool(), SHARED, table).await.unwrap().table_definition_id;
    let columns: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(id).fetch_all(f.db.pool()).await.unwrap();
    assert!(columns.iter().any(|(_, name)| name == from));
    definitions::set_column_presentation(&f.db, td::SetColumnPresentationRequest {
        profile_name: SHARED.into(),
        table_name: table.into(),
        expected_row_version: crate::catalog::repo::tables::row_revision_by_id(f.db.pool(), id).await.unwrap().unwrap(),
        columns: columns.into_iter().map(|(column_id, name)| td::ColumnPresentation {
            column_id,
            alias: if name == from { to.into() } else { name },
        }).collect(),
    }).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_seller_stays_while_the_draft_would_still_pay_the_former_one(pool: PgPool) {
    let f = Year::new(&pool, year()).await;
    rename(&f, "einvoices", "Payee name", "Komu zaplatiť").await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    let seller_b = f.party(b, &[("Ucet", text(IBAN_B))]).await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    let refused = async |name: &str| {
        let error = f.choose(order, b).await.unwrap_err();
        assert_eq!(key(&error), "server-invoice-former-seller", "{error}");
        assert!(error.message().contains("2700001"), "{error}");
        assert!(error.message().contains(name), "{error}");
        assert_eq!(f.draft(order).await, draft);
        assert_eq!(f.value(YEAR, "Fakturacia", order.posting, "Dodavatel").await, a.address.to_string());
        assert_eq!(f.value(SHARED, "einvoices", draft.invoice, "Seller name").await, "Alfa");
    };
    for (table, row, name) in [
        ("einvoices", draft.invoice, "Komu zaplatiť"), ("einvoices", draft.invoice, "Payee identifier"),
        ("einvoices", draft.invoice, "SEPA creditor ID"), ("einvoice_accounts", draft.account, "Account name"),
        ("einvoice_accounts", draft.account, "Payment provider ID"), ("einvoice_accounts", draft.account, "Mandate reference"),
    ] {
        f.edit(SHARED, table, row, &[(name, text("Alfa").to_proto().into())]).await.unwrap();
        refused(name).await;
        f.edit(SHARED, table, row, &[(name, Cell::Empty.to_proto().into())]).await.unwrap();
    }
    // The connection knows nothing about an account that somebody added.
    let extra = f.insert(SHARED, "einvoice_accounts", &[("Invoice", link(draft.invoice)), ("IBAN", text(IBAN_A))]).await;
    refused("IBAN").await;
    f.delete(SHARED, "einvoice_accounts", extra).await.unwrap();

    // Its own account gets the new number, also over one that was typed.
    f.edit(SHARED, "einvoice_accounts", draft.account, &[("IBAN", text(IBAN_A).to_proto().into())]).await.unwrap();
    f.choose(order, b).await.unwrap();
    assert_eq!(f.draft(order).await, Draft { seller: seller_b, ..draft });
    assert_eq!(f.rows(SHARED, "einvoice_accounts").await.0, [draft.account]);
    assert_eq!(f.value(SHARED, "einvoice_accounts", draft.account, "IBAN").await, IBAN_B);

    // Only a change of the seller asks for this. The draft can still be taken back.
    f.edit(SHARED, "einvoices", draft.invoice, &[("Komu zaplatiť", text("Beta").to_proto().into())]).await.unwrap();
    let buyer = f.firm("Nový kupec", "Prešov", "10000004").await;
    let request = f.change(YEAR, "Zakazka", order.id, &[("Odberatel", link(buyer.address).to_proto().into())]).await;
    f.confirm(request).await.unwrap();
    assert_eq!(f.value(SHARED, "einvoices", draft.invoice, "Buyer name").await, "Nový kupec");
    assert_eq!(f.value(SHARED, "einvoices", draft.invoice, "Komu zaplatiť").await, "Beta");
    f.edit(YEAR, "Zakazka", order.id, &[("C.Faktury", text("2700002").to_proto().into())]).await.unwrap();
    f.edit(YEAR, "Zakazka", order.id, &[("Datum_splatnosti", Cell::Empty.to_proto().into())]).await.unwrap();
    assert!(f.review(INVOICES, order).await.is_none());
    assert!(f.rows(SHARED, "einvoices").await.0.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_firm_entered_twice_stops_the_change_and_gets_no_third_row(pool: PgPool) {
    let f = Year::new(&pool, year()).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    let used = f.party(b, &[("Ucet", text(IBAN_B))]).await;
    let twice = f.party(b, &[]).await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    let parties = f.rows(SHARED, "einvoice_adresar").await;

    let error = f.choose(order, b).await.unwrap_err();
    assert_eq!(key(&error), "server-connect-ambiguous", "{error}");
    assert!([INVOICES, "einvoice_adresar", "Firma"].iter().all(|name| error.message().contains(name)), "{error}");
    assert_eq!(f.rows(SHARED, "einvoice_adresar").await, parties);
    assert_eq!(f.draft(order).await, draft);
    assert_eq!(f.value(YEAR, "Fakturacia", order.posting, "Dodavatel").await, a.address.to_string());

    // A retired row is no choice any more.
    let revision = f.value(SHARED, "einvoice_adresar", twice, "row_revision").await.parse().unwrap();
    tables_data::retire_row(&f.db, SHARED, "einvoice_adresar", twice, revision, Some(f.actor), "", &f.indexer).await.unwrap();
    f.choose(order, b).await.unwrap();
    let draft = Draft { seller: used, ..draft };
    assert_eq!(f.draft(order).await, draft);

    // The draft keeps its row when another one is added later, even if it does not
    // remember by what it had been found.
    f.party(b, &[]).await;
    let parties = f.rows(SHARED, "einvoice_adresar").await;
    for number in ["2700002", "2700003"] {
        f.edit(YEAR, "Zakazka", order.id, &[("C.Faktury", text(number).to_proto().into())]).await.unwrap();
        assert_eq!(f.value(SHARED, "einvoices", draft.invoice, "Number").await, number);
        assert_eq!(f.draft(order).await, draft);
        assert_eq!(f.rows(SHARED, "einvoice_adresar").await, parties);
        let forgotten = sqlx::query(
            "UPDATE table_connection_reviews SET taken = taken #- '{rows,0,keys,seller}' WHERE source_id = $1 AND taken #> '{rows,0,keys,seller}' IS NOT NULL",
        ).bind(order.id).execute(f.db.pool()).await.unwrap();
        assert_eq!(forgotten.rows_affected(), 1);
    }
}

async fn leave_retired_seller(pool: &PgPool, shared: bool) {
    let f = Year::new(pool, year()).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    f.party(customer, &[]).await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let b = f.firm("Beta", "Trnava", "10000003").await;
    let seller_b = f.party(b, &[("Ucet", text(IBAN_B))]).await;
    let table = resolve_visible_table(f.db.pool(), SHARED, "einvoice_adresar").await.unwrap().table_definition_id;

    // Each time only retired rows for Alfa remain, the connection creates a fresh one.
    let prepare = async |number: i64| {
        let order = f.empty_order(&number.to_string(), customer).await;
        f.choose(order, a).await.unwrap();
        let draft = f.finish(order, &format!("270000{number}")).await;
        let other = if shared {
            let second = f.empty_order(&(number + 3).to_string(), customer).await;
            f.choose(second, a).await.unwrap();
            let same = f.finish(second, &format!("270000{}", number + 3)).await;
            assert_eq!(same.seller, draft.seller);
            Some((second, same))
        } else {
            None
        };
        let revision = f.value(SHARED, "einvoice_adresar", draft.seller, "row_revision").await.parse().unwrap();
        tables_data::retire_row(&f.db, SHARED, "einvoice_adresar", draft.seller, revision, Some(f.actor), "", &f.indexer).await.unwrap();
        (order, draft, other)
    };
    let retained = async |seller: i64, other: Option<(Order, Draft)>| {
        assert!(f.rows(SHARED, "einvoice_adresar").await.0.contains(&seller));
        let locks: Vec<String> = sqlx::query_scalar("SELECT lock_level FROM table_row_locks WHERE table_definition_id = $1 AND row_id = $2")
            .bind(table).bind(seller).fetch_all(pool).await.unwrap();
        assert_eq!(locks, ["frozen"]);
        if let Some((order, draft)) = other {
            assert_eq!(f.draft(order).await, draft);
            let taken = f.review(INVOICES, order).await.unwrap();
            assert!(!taken["created"].as_array().unwrap().contains(&serde_json::json!(["seller", seller])));
        }
    };

    let (order, draft, other) = prepare(1).await;
    f.edit(YEAR, "Fakturacia", order.posting, &[("Stav", typed("s"))]).await.unwrap();
    assert!(f.review(INVOICES, order).await.is_none());
    retained(draft.seller, other).await;

    let (order, draft, other) = prepare(2).await;
    f.delete(YEAR, "Zakazka", order.id).await.unwrap();
    assert!(f.review(INVOICES, order).await.is_none());
    retained(draft.seller, other).await;

    let (order, draft, other) = prepare(3).await;
    let replacement = f.party(a, &[("Ucet", text(IBAN_A))]).await;
    f.choose(order, b).await.unwrap();
    assert_eq!(f.draft(order).await, Draft { seller: seller_b, ..draft });
    f.choose(order, a).await.unwrap();
    assert_eq!(f.draft(order).await, Draft { seller: replacement, ..draft });
    assert_eq!(f.value(SHARED, "einvoice_accounts", draft.account, "IBAN").await, IBAN_A);
    retained(draft.seller, other).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_retired_seller_survives_switch_cancel_and_delete(pool: PgPool) {
    leave_retired_seller(&pool, false).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_retired_seller_is_not_transferred_to_another_draft(pool: PgPool) {
    leave_retired_seller(&pool, true).await;
}

/// The program can read a deleted row until its delete is through. Nothing made from it comes back.
async fn delete_a_line(pool: &PgPool, year: Value) {
    let f = Year::new(pool, year).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let order = f.order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    let (goods, _) = f.rows(YEAR, "Tovar").await;
    let tables = [(SHARED, "einvoice_lines"), (SHARED, "einvoice_vat"), (YEAR, "DPH_zakazky"), (YEAR, "DPH_polozka")];
    let mut before = Vec::new();
    for (profile, table) in tables {
        before.push(f.rows(profile, table).await);
    }
    f.delete(YEAR, "Tovar", goods[1]).await.unwrap();
    for ((profile, table), (live, ever)) in tables.into_iter().zip(before) {
        assert_eq!(live.len(), 2, "{table}");
        assert_eq!(f.rows(profile, table).await, (live[..1].to_vec(), ever), "{table}");
    }
    assert_eq!(f.draft(order).await, draft);
    assert_eq!(f.value(SHARED, "einvoices", draft.invoice, "Tax inclusive total").await, "369.00");
    assert_eq!(f.value(YEAR, "Zakazka", order.id, "Spolu s DPH").await, "369.00");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_deleted_line_is_not_made_again(pool: PgPool) {
    delete_a_line(&pool, year()).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_deleted_line_is_not_made_again_by_reversed_connections(pool: PgPool) {
    delete_a_line(&pool, reversed()).await;
}

/// The order still reads as complete while the first connection takes away its row in `Fakturacia`.
async fn delete_a_complete_order(pool: &PgPool, year: Value) {
    let f = Year::new(pool, year).await;
    let customer = f.firm("Kupec", "Bratislava", "10000001").await;
    let buyer = f.party(customer, &[]).await;
    let a = f.firm("Alfa", "Nitra", "10000002").await;
    let order = f.empty_order("1", customer).await;
    f.choose(order, a).await.unwrap();
    let draft = f.finish(order, "2700001").await;
    let tables = [(SHARED, "einvoices"), (SHARED, "einvoice_accounts"), (SHARED, "Evidencia_faktur"), (YEAR, "Fakturacia"), (YEAR, "Zakazka")];
    let mut ever = Vec::new();
    for (profile, table) in tables {
        let (live, count) = f.rows(profile, table).await;
        assert_eq!(live.len(), 1, "{table}");
        ever.push(count);
    }
    let parties = f.rows(SHARED, "einvoice_adresar").await;
    assert_eq!(parties.0, [buyer, draft.seller]);

    f.delete(YEAR, "Zakazka", order.id).await.unwrap();
    for ((profile, table), ever) in tables.into_iter().zip(ever) {
        assert_eq!(f.rows(profile, table).await, (vec![], ever), "{table}");
    }
    assert_eq!(f.rows(SHARED, "einvoice_adresar").await, (vec![buyer], parties.1));
    let reviews: i64 = sqlx::query_scalar("SELECT count(*) FROM table_connection_reviews").fetch_one(pool).await.unwrap();
    assert_eq!(reviews, 0);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_complete_order_without_goods_can_be_deleted(pool: PgPool) {
    delete_a_complete_order(&pool, year()).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_complete_order_without_goods_can_be_deleted_with_reversed_connections(pool: PgPool) {
    delete_a_complete_order(&pool, reversed()).await;
}
