//! Standard documents printed from the XML of an invoice. A draft may still
//! miss anything, so an absent value only leaves out its place on the page and
//! is named in a warning beside the PDF.

mod gaps;

use common::iso_money::{IsoMoney, money_from_strings, money_text};
use common::proto::kompress::einvoicing::{DocumentLanguage, StandardDocument};
use fluent_templates::{LanguageIdentifier, langid};
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tonic::{Code, Status};

use crate::documents::autogenerate::frozen::Printable;
use crate::modules::einvoicing::presets::SELF_BILLING_PROCESS;
use crate::modules::einvoicing::received::{CAC, CBC};
use crate::modules::einvoicing::ubl::Node;
use crate::modules::xml::XmlElement;

const LAYOUT: &str = include_str!("standard.typ");

const SELLER: &str = "AccountingSupplierParty";
const BUYER: &str = "AccountingCustomerParty";

// The properties of an item that have a place of their own in the table.
const BATCH: &str = "Šarža";
const EXPIRY: &str = "Expirácia";
const CARTON: &str = "Ks v kartóne";

/// Slovak law wants the tax in this currency, whatever the invoice is in.
const TAX_CURRENCY: &str = "EUR";

fn unknown() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-printed-template")
}

fn language(value: DocumentLanguage) -> Result<LanguageIdentifier, Status> {
    Ok(match value {
        DocumentLanguage::Unspecified => return Err(unknown()),
        DocumentLanguage::English => langid!("en"),
        DocumentLanguage::Slovak => langid!("sk"),
        DocumentLanguage::Czech => langid!("cs"),
        DocumentLanguage::Hungarian => langid!("hu"),
    })
}

fn part<'a>(node: Option<Node<'a>>, path: &[&'static str]) -> Option<Node<'a>> {
    path.iter()
        .try_fold(node?, |parent, name| parent.children(CAC, name).next())
}

fn parts<'a>(node: Option<Node<'a>>, name: &'static str) -> impl Iterator<Item = Node<'a>> {
    node.into_iter()
        .flat_map(move |parent| parent.children(CAC, name))
}

fn field<'a>(node: Option<Node<'a>>, name: &'static str) -> Option<Node<'a>> {
    node?
        .children(CBC, name)
        .find(|child| !child.0.text.trim().is_empty())
}

fn text(node: Option<Node<'_>>, name: &'static str) -> String {
    field(node, name)
        .map(|child| child.0.text.trim().to_owned())
        .unwrap_or_default()
}

fn attribute(node: Option<Node<'_>>, name: &str) -> String {
    node.and_then(|node| {
        node.0
            .attributes
            .iter()
            .find(|(key, _)| key.namespace.is_none() && key.local == name)
    })
    .map(|(_, value)| value.trim().to_owned())
    .unwrap_or_default()
}

/// The day without the time zone XML may add to it. Anything else stays as it is.
fn date(node: Option<Node<'_>>, name: &'static str) -> String {
    let written = text(node, name);
    let day = written.get(..10).and_then(|day| day.parse::<Date>().ok());
    day.map_or(written, |day| day.to_string())
}

fn decimal(node: Option<Node<'_>>, name: &'static str) -> Option<Decimal> {
    text(node, name).parse().ok()
}

/// `20.00` reads as `20`. What is no number stays as it is.
fn plain(node: Option<Node<'_>>, name: &'static str) -> String {
    decimal(node, name).map_or_else(|| text(node, name), |number| number.normalize().to_string())
}

/// Without a currency it is no money, so it is left out.
fn money(node: Option<Node<'_>>, name: &'static str) -> Option<IsoMoney> {
    let amount = field(node, name);
    let currency = attribute(amount, "currencyID");
    money_from_strings(&currency, amount?.0.text.trim()).ok()
}

fn amount(node: Option<Node<'_>>, name: &'static str) -> String {
    money(node, name).as_ref().map(money_text).unwrap_or_default()
}

/// Money taken off the total. The minus is written once, also when the XML has one.
fn deducted(money: &IsoMoney) -> String {
    format!("-{}", money_text(money).trim_start_matches('-'))
}

fn joined(values: impl IntoIterator<Item = String>, separator: &str) -> String {
    values
        .into_iter()
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>()
        .join(separator)
}

/// `SK3112000000198742637541` reads as `SK31 1200 0000 1987 4263 7541`. An
/// account that is no IBAN stays as it is.
fn account_number(written: &str) -> String {
    let iban = written.split_whitespace().collect::<String>().to_uppercase();
    let letters = iban.as_bytes();
    let known = letters.len() >= 12
        && letters[..2].iter().all(u8::is_ascii_uppercase)
        && letters[2..4].iter().all(u8::is_ascii_digit)
        && letters.iter().all(u8::is_ascii_alphanumeric);
    if !known {
        return written.to_owned();
    }
    letters
        .chunks(4)
        .map(String::from_utf8_lossy)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Whether a text already says it, in any case and with or without the full stop.
fn says(text: &str, wording: &str) -> bool {
    let wording = wording.trim_end_matches('.').to_lowercase();
    text.to_lowercase().contains(&wording)
}

fn name(party: Option<Node<'_>>) -> String {
    let registered = text(part(party, &["PartyLegalEntity"]), "RegistrationName");
    if registered.is_empty() {
        text(part(party, &["PartyName"]), "Name")
    } else {
        registered
    }
}

fn is_vat(tax: Node<'_>) -> bool {
    text(part(Some(tax), &["TaxScheme"]), "ID") == "VAT"
}

fn vat_id(party: Option<Node<'_>>) -> String {
    parts(party, "PartyTaxScheme")
        .find(|tax| is_vat(*tax))
        .map(|tax| text(Some(tax), "CompanyID"))
        .unwrap_or_default()
}

fn delivered(root: Option<Node<'_>>) -> String {
    date(part(root, &["Delivery"]), "ActualDeliveryDate")
}

fn period(node: Option<Node<'_>>) -> Value {
    let period = part(node, &["InvoicePeriod"]);
    let dates = [date(period, "StartDate"), date(period, "EndDate")];
    if dates.iter().all(String::is_empty) {
        Value::Null
    } else {
        json!(dates)
    }
}

fn quantity(line: Option<Node<'_>>) -> Option<Decimal> {
    decimal(line, "InvoicedQuantity").or_else(|| decimal(line, "CreditedQuantity"))
}

/// The value of a property. An item with two batches has two of them.
fn property(item: Option<Node<'_>>, name: &str) -> String {
    let values = parts(item, "AdditionalItemProperty")
        .map(Some)
        .filter(|property| text(*property, "Name") == name)
        .map(|property| text(property, "Value"));
    joined(values, ", ")
}

fn type_code(root: Option<Node<'_>>) -> String {
    let code = text(root, "InvoiceTypeCode");
    if code.is_empty() {
        text(root, "CreditNoteTypeCode")
    } else {
        code
    }
}

/// What a tax document is, as its heading says.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Invoice,
    Correction,
    DebitNote,
    CreditNote,
    Advance,
}

impl Kind {
    fn of(root: Option<Node<'_>>) -> Self {
        if root.is_some_and(|root| root.0.name.local == "CreditNote") {
            return Self::CreditNote;
        }
        match type_code(root).as_str() {
            "381" | "261" | "396" => Self::CreditNote,
            "384" => Self::Correction,
            "80" | "84" | "383" | "527" => Self::DebitNote,
            "386" => Self::Advance,
            // The tax invoice for a payment that came before the goods.
            "388" if delivered(root).is_empty() => Self::Advance,
            _ => Self::Invoice,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Invoice => "invoice",
            Self::Correction => "correction",
            Self::DebitNote => "debit-note",
            Self::CreditNote => "credit-note",
            Self::Advance => "prepayment",
        }
    }
}

/// The VAT categories that need words or a number of the buyer.
#[derive(Clone, Copy, PartialEq)]
enum Vat {
    Exempt,
    ReverseCharge,
    Union,
    Export,
    Outside,
    Other,
}

impl Vat {
    fn of(category: Option<Node<'_>>) -> Self {
        match text(category, "ID").as_str() {
            "E" => Self::Exempt,
            "AE" => Self::ReverseCharge,
            "K" => Self::Union,
            "G" => Self::Export,
            "O" => Self::Outside,
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Payment {
    Cash,
    Transfer,
    Card,
    DirectDebit,
}

impl Payment {
    fn of(means: Node<'_>) -> Option<Self> {
        let account = part(Some(means), &["PayeeFinancialAccount"]);
        match text(Some(means), "PaymentMeansCode").as_str() {
            "10" => Some(Self::Cash),
            "30" | "42" | "58" => Some(Self::Transfer),
            "48" | "54" | "55" => Some(Self::Card),
            "49" | "59" => Some(Self::DirectDebit),
            // No method, or code 1 for an undefined one: an account to pay to says enough.
            "" | "1" if field(account, "ID").is_some() => Some(Self::Transfer),
            _ => None,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Cash => "payment-cash",
            Self::Transfer => "payment-transfer",
            Self::Card => "payment-card",
            Self::DirectDebit => "payment-debit",
        }
    }
}

struct Address {
    street: String,
    city: String,
    country: String,
}

impl Address {
    fn of(node: Option<Node<'_>>) -> Self {
        let street = [
            text(node, "StreetName"),
            text(node, "AdditionalStreetName"),
            text(part(node, &["AddressLine"]), "Line"),
        ];
        let city = joined([text(node, "PostalZone"), text(node, "CityName")], " ");
        Self {
            street: joined(street, ", "),
            city: joined([city, text(node, "CountrySubentity")], ", "),
            country: text(part(node, &["Country"]), "IdentificationCode"),
        }
    }

    fn unfinished(&self) -> bool {
        self.street.is_empty() || self.city.is_empty()
    }

    /// The country is written only when it is not the one of the seller.
    fn city_seen_from(&self, home: &str) -> String {
        let country = if self.country == home { "" } else { self.country.as_str() };
        joined([self.city.clone(), country.to_owned()], ", ")
    }
}

/// The wording and structure shared by all standard documents.
struct Writer<'a> {
    language: LanguageIdentifier,
    document: StandardDocument,
    root: Option<Node<'a>>,
    kind: Kind,
    /// The buyer issues the invoice in the name of the seller.
    self_billed: bool,
    /// The seller pays no VAT, so the invoice says nothing about it.
    untaxed: bool,
}

impl<'a> Writer<'a> {
    fn new(language: LanguageIdentifier, document: StandardDocument, root: Node<'a>) -> Self {
        let root = Some(root);
        let mut writer = Self {
            language,
            document,
            root,
            kind: Kind::of(root),
            self_billed: text(root, "ProfileID") == SELF_BILLING_PROCESS
                || matches!(type_code(root).as_str(), "389" | "527" | "261"),
            untaxed: false,
        };
        let outside = |subtotal| Vat::of(part(Some(subtotal), &["TaxCategory"])) == Vat::Outside;
        writer.untaxed = writer.subtotals().next().is_some()
            && writer.subtotals().all(outside)
            && vat_id(writer.party(SELLER)).is_empty();
        writer
    }

    fn label(&self, key: &str) -> String {
        crate::i18n::text_in(&self.language, &format!("standard-{key}"))
    }

    fn heading(&self, key: &str) -> String {
        format!("{}:", self.label(key))
    }

    /// A value behind its label. Without the value the label is left out too.
    fn labelled(&self, key: &str, value: String) -> String {
        if value.is_empty() {
            value
        } else {
            format!("{}: {value}", self.label(key))
        }
    }

    fn priced(&self) -> bool {
        self.document != StandardDocument::DeliveryNote
    }

    /// An invoice has a seller and a buyer, a delivery a supplier and a customer.
    fn role(&self, sold: &'static str, delivered: &'static str) -> &'static str {
        if self.priced() { sold } else { delivered }
    }

    fn title(&self) -> String {
        self.label(match self.document {
            StandardDocument::DeliveryNote => "delivery-note",
            StandardDocument::Proforma => "proforma",
            _ => self.kind.label(),
        })
    }

    fn number(&self) -> String {
        let own = text(part(self.root, &["DespatchDocumentReference"]), "ID");
        if self.document == StandardDocument::DeliveryNote && !own.is_empty() {
            own
        } else {
            text(self.root, "ID")
        }
    }

    fn payment_reference(&self) -> String {
        parts(self.root, "PaymentMeans")
            .map(|means| text(Some(means), "PaymentID"))
            .find(|reference| !reference.is_empty())
            .unwrap_or_default()
    }

    /// What stands beside the number of the document.
    fn reference(&self) -> String {
        if self.priced() {
            return self.labelled("reference", self.payment_reference());
        }
        let invoice = text(self.root, "ID");
        if invoice == self.number() {
            String::new()
        } else {
            self.labelled("invoice-number", invoice)
        }
    }

    fn originals(&self) -> Vec<Value> {
        parts(self.root, "BillingReference")
            .filter(|_| self.document == StandardDocument::Invoice)
            .map(|reference| part(Some(reference), &["InvoiceDocumentReference"]))
            .map(|original| (text(original, "ID"), date(original, "IssueDate")))
            .filter(|(number, _)| !number.is_empty())
            .map(|(number, date)| {
                json!({"text": self.labelled("original-invoice", number), "date": date})
            })
            .collect()
    }

    fn party(&self, role: &'static str) -> Option<Node<'a>> {
        part(self.root, &[role, "Party"])
    }

    fn address(&self, role: &'static str) -> Address {
        Address::of(part(self.party(role), &["PostalAddress"]))
    }

    fn destination(&self) -> Address {
        Address::of(part(self.root, &["Delivery", "DeliveryLocation", "Address"]))
    }

    fn company_id(&self, party: Option<Node<'_>>) -> String {
        let legal = part(party, &["PartyLegalEntity"]);
        self.labelled("company-id", text(legal, "CompanyID"))
    }

    /// The tax number first, the VAT number behind it.
    fn tax_ids(&self, party: Option<Node<'_>>) -> Vec<String> {
        let mut schemes: Vec<_> = parts(party, "PartyTaxScheme").collect();
        schemes.sort_by_key(|tax| is_vat(*tax));
        schemes
            .into_iter()
            .map(|tax| {
                let key = if is_vat(tax) { "vat-id" } else { "tax-id" };
                self.labelled(key, text(Some(tax), "CompanyID"))
            })
            .filter(|number| !number.is_empty())
            .collect()
    }

    /// Every account once, however many payment methods lead to it.
    fn accounts(&self) -> Vec<String> {
        let mut numbers = Vec::new();
        let mut accounts = Vec::new();
        for means in parts(self.root, "PaymentMeans") {
            let account = part(Some(means), &["PayeeFinancialAccount"]);
            let number = account_number(&text(account, "ID"));
            if number.is_empty() || numbers.contains(&number) {
                continue;
            }
            let bank = text(part(account, &["FinancialInstitutionBranch"]), "ID");
            accounts.push(joined(
                [
                    self.labelled("account", number.clone()),
                    self.labelled("bank", bank),
                    text(account, "Name"),
                ],
                ", ",
            ));
            numbers.push(number);
        }
        accounts
    }

    fn seller(&self) -> Value {
        let party = self.party(SELLER);
        let address = self.address(SELLER);
        let abroad = [self.address(BUYER).country, self.destination().country]
            .iter()
            .any(|country| !country.is_empty() && *country != address.country);
        let country = if abroad {
            address.country
        } else {
            String::new()
        };
        let seat = joined([name(party), address.street, address.city, country], ", ");
        let mut lines = vec![
            format!("{} {seat}", self.heading("seat")),
            text(part(party, &["PartyLegalEntity"]), "CompanyLegalForm"),
        ];
        if self.priced() {
            let payee = text(part(self.root, &["PayeeParty", "PartyName"]), "Name");
            lines.extend(self.accounts());
            lines.push(self.labelled("payee", payee));
        }
        let contact = part(party, &["Contact"]);
        lines.push(joined(
            [
                self.labelled("phone", text(contact, "Telephone")),
                self.labelled("email", text(contact, "ElectronicMail")),
            ],
            ", ",
        ));
        lines.retain(|line| !line.is_empty());
        json!({
            "label": self.heading(self.role("seller", "supplier")),
            "company": self.company_id(party),
            "numbers": self.tax_ids(party),
            "lines": lines,
        })
    }

    fn buyer(&self) -> Value {
        let party = self.party(BUYER);
        let address = self.address(BUYER);
        let city = address.city_seen_from(&self.address(SELLER).country);
        let mut lines = vec![name(party), address.street, city];
        lines.retain(|line| !line.is_empty());
        json!({
            "label": self.heading(self.role("buyer", "customer")),
            "company": self.company_id(party),
            "numbers": self.tax_ids(party),
            "postal": self.heading(self.role("postal-buyer", "postal-customer")),
            "address": lines,
        })
    }

    fn delivery(&self) -> Value {
        let address = self.destination();
        let city = address.city_seen_from(&self.address(SELLER).country);
        let place = joined([address.street, city], ", ");
        let name = text(part(self.root, &["Delivery", "DeliveryParty", "PartyName"]), "Name");
        let name = if name.is_empty() && place.is_empty() {
            String::new()
        } else {
            format!("{} {name}", self.heading(self.role("store-buyer", "store-customer")))
        };
        json!({"name": name, "address": place})
    }

    fn contact(&self) -> String {
        let contact = part(self.party(BUYER), &["Contact"]);
        joined(
            [
                text(contact, "Name"),
                text(contact, "Telephone"),
                text(contact, "ElectronicMail"),
            ],
            ", ",
        )
    }

    fn issued(&self) -> String {
        date(self.root, "IssueDate")
    }

    /// The day the tax arose. Without it the day of delivery counts, never the day of issue.
    fn tax_point(&self) -> String {
        let point = date(self.root, "TaxPointDate");
        if point.is_empty() {
            delivered(self.root)
        } else {
            point
        }
    }

    fn paid_ahead(&self) -> bool {
        self.kind == Kind::Advance && delivered(self.root).is_empty()
    }

    fn facts(&self) -> Vec<Value> {
        let (issued, delivered) = (self.issued(), delivered(self.root));
        let fact = |key: &str, date: String| json!({"label": self.heading(key), "date": date});
        let known = |key: &str, date: String| (!date.is_empty()).then(|| fact(key, date));
        match self.document {
            StandardDocument::DeliveryNote => std::iter::once(fact("delivered", delivered))
                .chain(known("issued", issued))
                .collect(),
            StandardDocument::Proforma => std::iter::once(fact("issued", issued))
                .chain(known("planned-delivery", delivered))
                .collect(),
            _ => {
                let point = if self.paid_ahead() { "paid" } else { "tax-point" };
                [fact(point, self.tax_point()), fact("issued", issued)]
                    .into_iter()
                    .chain(known("delivered", delivered))
                    .collect()
            }
        }
    }

    fn due_date(&self) -> String {
        let payments =
            parts(self.root, "PaymentMeans").map(|means| date(Some(means), "PaymentDueDate"));
        std::iter::once(date(self.root, "DueDate"))
            .chain(payments)
            .find(|date| !date.is_empty())
            .unwrap_or_default()
    }

    fn due(&self) -> Value {
        let due = self.due_date();
        // Nobody has to pay a delivery note, and a credit note only when it says so.
        if !self.priced() || (due.is_empty() && self.kind == Kind::CreditNote) {
            return Value::Null;
        }
        let days = match (self.issued().parse::<Date>(), due.parse::<Date>()) {
            (Ok(issued), Ok(due)) => Some((due - issued).get_days()),
            _ => None,
        };
        let text = match days {
            Some(days) => {
                let word = self.label(match days.abs() {
                    1 => "day-one",
                    2..=4 => "day-few",
                    _ => "day-many",
                });
                format!("{} {days} {word}", self.label("due-in"))
            }
            None => self.label("due"),
        };
        json!({"text": text, "until": self.label("until"), "date": due})
    }

    /// The currency of the document when it is not the euro.
    fn foreign_currency(&self) -> Option<String> {
        Some(text(self.root, "DocumentCurrencyCode"))
            .filter(|currency| !currency.is_empty() && currency != TAX_CURRENCY)
    }

    fn currency(&self) -> String {
        let foreign = self.foreign_currency().filter(|_| self.priced());
        self.labelled("currency", foreign.unwrap_or_default())
    }

    /// The number the seller gave the order, behind it the one of the buyer, `SO-1/PO-1`.
    fn order(&self) -> String {
        let reference = part(self.root, &["OrderReference"]);
        let sales_order = text(reference, "SalesOrderID");
        let mut buyer_order = text(reference, "ID");
        // UBL demands an ID, so `N/A` stands there when the buyer gave no number.
        if buyer_order.eq_ignore_ascii_case("N/A") || buyer_order == sales_order {
            buyer_order.clear();
        }
        joined([sales_order, buyer_order], "/")
    }

    fn orders(&self) -> Vec<String> {
        let mut orders = vec![self.labelled("order", self.order())];
        if self.document == StandardDocument::Invoice {
            let note = text(part(self.root, &["DespatchDocumentReference"]), "ID");
            orders.push(self.labelled("delivery-note", note));
        }
        orders.retain(|order| !order.is_empty());
        orders
    }

    fn payments(&self) -> Vec<Payment> {
        let mut payments = Vec::new();
        for payment in parts(self.root, "PaymentMeans").filter_map(Payment::of) {
            if !payments.contains(&payment) {
                payments.push(payment);
            }
        }
        payments
    }

    fn payment(&self) -> String {
        if !self.priced() {
            return String::new();
        }
        let names = self
            .payments()
            .into_iter()
            .map(|payment| self.label(payment.label()));
        self.labelled("payment", joined(names, ", "))
    }

    fn unit(&self, code: &str) -> String {
        match code {
            "H87" | "C62" | "EA" | "PCE" | "NAR" | "XPP" => self.label("pieces"),
            "KGM" => "kg".into(),
            "GRM" => "g".into(),
            "TNE" => "t".into(),
            "LTR" => "l".into(),
            "MLT" => "ml".into(),
            "MTR" => "m".into(),
            "KMT" => "km".into(),
            "MTK" => "m²".into(),
            "MTQ" => "m³".into(),
            "HUR" => "h".into(),
            "KWH" => "kWh".into(),
            "DAY" => self.label("day"),
            "SET" => self.label("set"),
            "PR" => self.label("pair"),
            "XPK" => self.label("pack"),
            "XBX" => self.label("box"),
            "XCT" => self.label("carton"),
            "XPX" => self.label("pallet"),
            other => other.into(),
        }
    }

    /// Discounts and charges: the word, the reason and the signed amount.
    fn adjustments(&self, node: Option<Node<'_>>) -> Vec<[String; 3]> {
        parts(node, "AllowanceCharge")
            .map(Some)
            .filter_map(|item| {
                let amount = money(item, "Amount").filter(|amount| !amount.is_zero())?;
                let (key, amount) = match text(item, "ChargeIndicator").as_str() {
                    "true" | "1" => ("charge", money_text(&amount)),
                    _ => ("discount", deducted(&amount)),
                };
                Some([self.label(key), text(item, "AllowanceChargeReason"), amount])
            })
            .collect()
    }

    fn lines(&self) -> impl Iterator<Item = Node<'a>> {
        self.root.into_iter().flat_map(|root| {
            root.children(CAC, "InvoiceLine")
                .chain(root.children(CAC, "CreditNoteLine"))
        })
    }

    /// A price may count for more pieces than one, `500.00/100`.
    fn price(&self, line: Option<Node<'_>>) -> String {
        let price = part(line, &["Price"]);
        let mut written = amount(price, "PriceAmount");
        let base = decimal(price, "BaseQuantity").filter(|base| *base != Decimal::ONE);
        if let Some(base) = base.filter(|_| !written.is_empty()) {
            written.push_str(&format!("/{}", base.normalize()));
        }
        written
    }

    fn item(&self, line: Node<'_>) -> Value {
        let line = Some(line);
        let item = part(line, &["Item"]);
        let priced = self.priced();
        let mut texts = vec![text(item, "Name"), text(item, "Description")];
        let others = parts(item, "AdditionalItemProperty")
            .map(|property| (text(Some(property), "Name"), text(Some(property), "Value")))
            .filter(|(name, _)| ![BATCH, EXPIRY, CARTON].contains(&name.as_str()));
        texts.extend(others.map(|(name, value)| joined([name, value], ": ")));
        texts.push(text(line, "Note"));
        if priced {
            for [label, reason, amount] in self.adjustments(line) {
                texts.push(joined([format!("{label} {amount}"), reason], ", "));
            }
        }
        texts.retain(|text| !text.is_empty());
        let quantity = field(line, "InvoicedQuantity").or_else(|| field(line, "CreditedQuantity"));
        let count = quantity.map(|quantity| quantity.0.text.trim()).unwrap_or_default();
        let count = count
            .parse::<Decimal>()
            .map_or_else(|_| count.to_owned(), |count| count.normalize().to_string());
        let unit = self.unit(&attribute(quantity, "unitCode"));
        let rate = if priced {
            plain(part(item, &["ClassifiedTaxCategory"]), "Percent")
        } else {
            String::new()
        };
        json!({
            "code": text(part(item, &["SellersItemIdentification"]), "ID"),
            "rate": rate,
            "texts": texts,
            "period": if priced { period(line) } else { Value::Null },
            "batch": property(item, BATCH),
            "expiry": property(item, EXPIRY),
            "unit": joined([unit, property(item, CARTON)], "/"),
            "price": if priced { self.price(line) } else { String::new() },
            "count": count,
        })
    }

    /// Both lines of every heading. A column without one is not printed.
    fn columns(&self) -> Value {
        let head = |key: &str| [self.label(key), String::new()];
        let any = |name: &str| {
            self.lines()
                .any(|line| !property(part(Some(line), &["Item"]), name).is_empty())
        };
        let priced = self.priced();
        json!({
            "code": head("code"),
            "rate": priced.then(|| [self.label("vat"), "%".to_owned()]),
            "name": head("goods"),
            "batch": head("batch"),
            "expiry": any(EXPIRY).then(|| head("expiry")),
            "unit": head(if any(CARTON) { "unit-carton" } else { "unit" }),
            "price": priced.then(|| [self.label("unit-price"), self.label("unit-price-net")]),
            "count": head("count"),
        })
    }

    /// The total in the currency of the document. A second one repeats the tax in euros.
    fn tax_total(&self) -> Option<Node<'a>> {
        let currency = text(self.root, "DocumentCurrencyCode");
        parts(self.root, "TaxTotal").find(|total| {
            let own = attribute(field(Some(*total), "TaxAmount"), "currencyID");
            currency.is_empty() || own.is_empty() || own == currency
        })
    }

    fn tax_in_euros(&self) -> Option<IsoMoney> {
        self.foreign_currency()?;
        parts(self.root, "TaxTotal")
            .filter_map(|total| money(Some(total), "TaxAmount"))
            .find(|tax| tax.currency().iso_alpha_code == TAX_CURRENCY)
    }

    fn subtotals(&self) -> impl Iterator<Item = Node<'a>> {
        parts(self.tax_total(), "TaxSubtotal")
    }

    /// The lowest rate first, a row without one last.
    fn vat_rows(&self) -> Vec<[String; 3]> {
        let mut rows: Vec<_> = self
            .subtotals()
            .map(|subtotal| {
                let subtotal = Some(subtotal);
                let category = part(subtotal, &["TaxCategory"]);
                let code = text(category, "ID");
                let rate = decimal(category, "Percent");
                let label = match rate {
                    // What stands behind 0 % decides which words the invoice needs.
                    Some(rate) if rate.is_zero() && code != "S" => format!("0% {code}"),
                    Some(rate) => format!("{}%", rate.normalize()),
                    None => code,
                };
                let amounts = (amount(subtotal, "TaxableAmount"), amount(subtotal, "TaxAmount"));
                ((rate.is_none(), rate), [label, amounts.0, amounts.1])
            })
            .collect();
        rows.sort_by_key(|(rate, _)| *rate);
        rows.into_iter().map(|(_, row)| row).collect()
    }

    fn summary(&self) -> Value {
        let total = part(self.root, &["LegalMonetaryTotal"]);
        let proforma = self.document == StandardDocument::Proforma;
        // A proforma is no tax document and may not name any amount of tax.
        let taxed = !proforma && !self.untaxed;
        let blank = String::new;
        // The VAT base already counts these in, so they stand above it.
        let changes: Vec<[String; 2]> = self
            .adjustments(self.root)
            .into_iter()
            .map(|[label, reason, amount]| [joined([label, reason], ", "), amount])
            .collect();
        let mut rows = if taxed { self.vat_rows() } else { Vec::new() };
        let net = amount(total, "TaxExclusiveAmount");
        if proforma {
            rows.push([self.label("without-vat"), net, blank()]);
        } else if taxed {
            let tax = amount(self.tax_total(), "TaxAmount");
            rows.push([self.label("together"), net, tax]);
            if let Some(tax) = self.tax_in_euros() {
                rows.push([self.label("vat-in-euros"), blank(), money_text(&tax)]);
            }
            let gross = amount(total, "TaxInclusiveAmount");
            if !gross.is_empty() {
                rows.push([self.label("with-vat"), gross, blank()]);
            }
        } else {
            rows.push([self.label("together"), net, blank()]);
        }
        let known = |name| money(total, name).filter(|amount| !amount.is_zero());
        if let Some(prepaid) = known("PrepaidAmount") {
            rows.push([self.label("prepaid"), deducted(&prepaid), blank()]);
        }
        if let Some(rounding) = known("PayableRoundingAmount") {
            rows.push([self.label("rounding"), money_text(&rounding), blank()]);
        }
        let credit = !proforma && self.kind == Kind::CreditNote;
        let payable = money(total, "PayableAmount");
        let currency = payable.map_or("", |payable| payable.currency().iso_alpha_code);
        let taxable = |line| {
            decimal(part(Some(line), &["Item", "ClassifiedTaxCategory"]), "Percent")
                .is_some_and(|rate| rate > Decimal::ZERO)
        };
        let included = proforma && self.lines().any(taxable);
        json!({
            "changes": changes,
            "heads": taxed.then(|| [self.label("base"), self.label("vat")]),
            "rows": rows,
            "payable": {
                "label": self.label(if credit { "credit-note-total" } else { "payable" }),
                "amount": payable.as_ref().map(money_text).unwrap_or_default(),
                "currency": currency,
            },
            "remark": if included { self.label("vat-included") } else { blank() },
        })
    }

    /// What the law wants in words, in front of what the invoice says itself.
    fn statements(&self) -> Vec<String> {
        let mut statements = Vec::new();
        if self.untaxed {
            statements.push(self.label("non-payer"));
        }
        for subtotal in self.subtotals() {
            let category = part(Some(subtotal), &["TaxCategory"]);
            let reason = text(category, "TaxExemptionReason");
            let coded = field(category, "TaxExemptionReasonCode").is_some();
            let key = match Vat::of(category) {
                Vat::ReverseCharge => Some("vat-reverse"),
                Vat::Union | Vat::Export => Some("vat-exempt"),
                Vat::Exempt if coded => Some("vat-exempt"),
                Vat::Outside if !self.untaxed && reason.is_empty() => Some("vat-outside"),
                _ => None,
            };
            let wording = key
                .map(|key| self.label(key))
                .filter(|wording| !says(&reason, wording));
            statements.push(reason);
            statements.extend(wording);
        }
        let self_billing = self.label("self-billing");
        if self.self_billed && !says(&text(self.root, "Note"), &self_billing) {
            statements.push(self_billing);
        }
        statements
    }

    fn notes(&self) -> Vec<String> {
        if !self.priced() {
            return Vec::new();
        }
        let mut written = if self.document == StandardDocument::Invoice {
            self.statements()
        } else {
            Vec::new()
        };
        written.push(text(part(self.root, &["PaymentTerms"]), "Note"));
        written.push(text(self.root, "Note"));
        let mut notes: Vec<String> = Vec::new();
        for line in written.iter().flat_map(|note| note.lines()) {
            let line = line.trim();
            if !line.is_empty() && !notes.iter().any(|note| note == line) {
                notes.push(line.to_owned());
            }
        }
        notes
    }

    /// Whoever issues the document signs it.
    fn author(&self) -> String {
        let contact = |role| text(part(self.party(role), &["Contact"]), "Name");
        let mut author = if self.self_billed { contact(BUYER) } else { String::new() };
        if author.is_empty() {
            author = contact(SELLER);
        }
        format!("{} {author}", self.heading("issued-by"))
    }

    /// The proof that the goods arrived, which a delivery to another EU country needs.
    fn handover(&self) -> Value {
        let blank = |key: &str, hint: &str| {
            let hint = if hint.is_empty() { String::new() } else { self.label(hint) };
            json!({"label": self.heading(key), "hint": hint})
        };
        let nothing = json!({"label": "", "hint": ""});
        json!({
            "defects": self.heading("goods-received"),
            "blanks": [
                [blank("handed-over", "name-signature"), blank("received", "printed-name-signature")],
                [blank("vehicle", ""), blank("received-on", "")],
                [blank("driver", "printed-name"), blank("received-at", "")],
                [blank("driver-signature", ""), nothing],
            ],
        })
    }

    fn data(&self) -> Value {
        let invoice = self.document == StandardDocument::Invoice;
        let priced = self.priced();
        let notice = if self.document == StandardDocument::Proforma {
            self.label("proforma-notice")
        } else {
            String::new()
        };
        let signature = if invoice && self.self_billed { "stamp-buyer" } else { "stamp-seller" };
        let words = json!({
            "number": self.heading("number"),
            "page": self.label("page"),
            "continued": self.label("continued"),
            "dated": self.label("dated"),
            "period": self.heading("period"),
        });
        json!({
            "title": self.title(),
            "number": self.number(),
            "reference": self.reference(),
            "originals": self.originals(),
            "notice": notice,
            "words": words,
            "seller": self.seller(),
            "facts": self.facts(),
            "currency": self.currency(),
            "due": self.due(),
            "buyer": self.buyer(),
            "delivery": self.delivery(),
            "contact": self.contact(),
            "orders": self.orders(),
            "payment": self.payment(),
            "period": if priced { period(self.root) } else { Value::Null },
            "columns": self.columns(),
            "items": self.lines().map(|line| self.item(line)).collect::<Vec<_>>(),
            "notes": self.notes(),
            "summary": priced.then(|| self.summary()),
            "author": priced.then(|| self.author()),
            "signature": priced.then(|| self.heading(signature)),
            "copy": if invoice { self.label("readable-copy") } else { String::new() },
            "handover": (!priced).then(|| self.handover()),
            "warning": self.warning(),
        })
    }
}

pub(in crate::modules::einvoicing) fn printable(
    document: StandardDocument,
    wording: DocumentLanguage,
    invoice: &XmlElement,
) -> Result<Printable, Status> {
    if document == StandardDocument::Unspecified {
        return Err(unknown());
    }
    let writer = Writer::new(language(wording)?, document, Node(invoice));
    Ok(Printable::Typst(LAYOUT.into(), writer.data()))
}
