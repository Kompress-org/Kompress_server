//! Standard documents printed from the XML of an invoice. A draft may still
//! miss anything, so an absent value only leaves out its place on the page.

use common::iso_money::{money_from_strings, money_text};
use common::proto::kompress::einvoicing::{DocumentLanguage, StandardDocument};
use fluent_templates::{LanguageIdentifier, langid};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tonic::{Code, Status};

use crate::documents::autogenerate::frozen::Printable;
use crate::modules::einvoicing::presets::SELF_BILLING_PROCESS;
use crate::modules::einvoicing::received::{CAC, CBC};
use crate::modules::einvoicing::ubl::Node;
use crate::modules::xml::XmlElement;

const LAYOUT: &str = include_str!("standard.typ");

type Pair = [String; 2];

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

/// Without a currency it is no money, so it is left out.
fn money(node: Option<Node<'_>>, name: &'static str) -> String {
    let amount = field(node, name);
    let currency = attribute(amount, "currencyID");
    amount
        .and_then(|amount| money_from_strings(&currency, amount.0.text.trim()).ok())
        .map(|money| format!("{} {currency}", money_text(&money)))
        .unwrap_or_default()
}

fn joined(values: impl IntoIterator<Item = String>, separator: &str) -> String {
    values
        .into_iter()
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>()
        .join(separator)
}

/// The wording and structure shared by all standard documents.
struct Writer<'a> {
    language: LanguageIdentifier,
    document: StandardDocument,
    root: Option<Node<'a>>,
}

impl<'a> Writer<'a> {
    fn label(&self, key: &str) -> String {
        crate::i18n::text_in(&self.language, &format!("standard-{key}"))
    }

    fn pairs<const N: usize>(&self, values: [(&str, String); N]) -> Vec<Pair> {
        values
            .into_iter()
            .filter(|(_, value)| !value.is_empty())
            .map(|(key, value)| [self.label(key), value])
            .collect()
    }

    fn priced(&self) -> bool {
        self.document != StandardDocument::DeliveryNote
    }

    fn title(&self) -> String {
        let root = self.root;
        self.label(match self.document {
            StandardDocument::DeliveryNote => "delivery-note",
            StandardDocument::Proforma => "proforma",
            _ if root.is_some_and(|root| root.0.name.local == "CreditNote") => "credit-note",
            _ if text(root, "InvoiceTypeCode") == "386" => "prepayment",
            _ => "invoice",
        })
    }

    fn notice(&self) -> Option<String> {
        match self.document {
            StandardDocument::Proforma => Some(self.label("proforma-notice")),
            StandardDocument::Invoice if text(self.root, "ProfileID") == SELF_BILLING_PROCESS => {
                Some(self.label("self-billing"))
            }
            _ => None,
        }
    }

    fn number(&self) -> String {
        let own = text(part(self.root, &["DespatchDocumentReference"]), "ID");
        if self.document == StandardDocument::DeliveryNote && !own.is_empty() {
            own
        } else {
            text(self.root, "ID")
        }
    }

    fn address(&self, node: Option<Node<'_>>) -> Vec<String> {
        [
            text(node, "StreetName"),
            text(node, "AdditionalStreetName"),
            text(part(node, &["AddressLine"]), "Line"),
            joined([text(node, "PostalZone"), text(node, "CityName")], " "),
            text(node, "CountrySubentity"),
            text(part(node, &["Country"]), "IdentificationCode"),
        ]
        .into_iter()
        .filter(|line| !line.is_empty())
        .collect()
    }

    fn party(&self, key: &str, role: &'static str) -> Value {
        let party = part(self.root, &[role, "Party"]);
        let legal = part(party, &["PartyLegalEntity"]);
        let trade = text(part(party, &["PartyName"]), "Name");
        let registered = text(legal, "RegistrationName");
        let name = if registered.is_empty() {
            trade
        } else {
            registered
        };
        let mut lines = self.address(part(party, &["PostalAddress"]));
        let mut line = |key: &str, value: String| {
            if !value.is_empty() {
                lines.push(format!("{}: {value}", self.label(key)))
            }
        };
        line("company-id", text(legal, "CompanyID"));
        for tax in parts(party, "PartyTaxScheme") {
            let vat = text(part(Some(tax), &["TaxScheme"]), "ID") == "VAT";
            line(
                if vat { "vat-id" } else { "tax-id" },
                text(Some(tax), "CompanyID"),
            );
        }
        let contact = part(party, &["Contact"]);
        let reached = joined(
            [
                text(contact, "Name"),
                text(contact, "Telephone"),
                text(contact, "ElectronicMail"),
            ],
            ", ",
        );
        if !reached.is_empty() {
            lines.push(reached);
        }
        let legal_form = text(legal, "CompanyLegalForm");
        if !legal_form.is_empty() {
            lines.push(legal_form);
        }
        json!({"label": self.label(key), "name": name, "lines": lines})
    }

    fn parties(&self) -> Vec<Value> {
        let mut parties = vec![
            self.party("supplier", "AccountingSupplierParty"),
            self.party("customer", "AccountingCustomerParty"),
        ];
        let delivery = part(self.root, &["Delivery"]);
        let lines = self.address(part(delivery, &["DeliveryLocation", "Address"]));
        let name = text(part(delivery, &["DeliveryParty", "PartyName"]), "Name");
        if !lines.is_empty() || !name.is_empty() {
            parties.push(json!({"label": self.label("deliver-to"), "name": name, "lines": lines}));
        }
        parties
    }

    fn period(&self, node: Option<Node<'_>>) -> String {
        let period = part(node, &["InvoicePeriod"]);
        joined([text(period, "StartDate"), text(period, "EndDate")], " / ")
    }

    fn facts(&self) -> Vec<Pair> {
        let root = self.root;
        let delivered = text(part(root, &["Delivery"]), "ActualDeliveryDate");
        let order = text(part(root, &["OrderReference"]), "ID");
        if !self.priced() {
            return self.pairs([
                ("delivered", delivered),
                ("order", order),
                ("invoice-number", text(root, "ID")),
            ]);
        }
        let due = parts(root, "PaymentMeans").map(|means| text(Some(means), "PaymentDueDate"));
        let due = std::iter::once(text(root, "DueDate"))
            .chain(due)
            .find(|date| !date.is_empty())
            .unwrap_or_default();
        let originals = parts(root, "BillingReference").map(|reference| {
            let original = part(Some(reference), &["InvoiceDocumentReference"]);
            joined([text(original, "ID"), text(original, "IssueDate")], " · ")
        });
        self.pairs([
            ("issued", text(root, "IssueDate")),
            ("delivered", delivered),
            ("tax-point", text(root, "TaxPointDate")),
            ("due", due),
            ("period", self.period(root)),
            ("order", order),
            (
                "delivery-note",
                text(part(root, &["DespatchDocumentReference"]), "ID"),
            ),
            ("original-invoice", joined(originals, ", ")),
        ])
    }

    fn unit(&self, code: &str) -> String {
        match code {
            "H87" | "C62" | "EA" | "PCE" | "NAR" | "XPP" => self.label("pieces"),
            "KGM" => "kg".into(),
            "GRM" => "g".into(),
            "TNE" => "t".into(),
            "LTR" => "l".into(),
            "MTR" => "m".into(),
            "KMT" => "km".into(),
            "MTK" => "m²".into(),
            "MTQ" => "m³".into(),
            "HUR" => "h".into(),
            "KWH" => "kWh".into(),
            other => other.into(),
        }
    }

    fn measured(&self, quantity: Option<Node<'_>>) -> String {
        let Some(amount) = quantity else {
            return String::new();
        };
        joined(
            [
                amount.0.text.trim().to_owned(),
                self.unit(&attribute(quantity, "unitCode")),
            ],
            " ",
        )
    }

    fn vat(&self, category: Option<Node<'_>>) -> String {
        match text(category, "ID").as_str() {
            "AE" => self.label("vat-reverse"),
            "E" => self.label("vat-exempt"),
            "G" => self.label("vat-export"),
            "K" => self.label("vat-union"),
            "O" => self.label("vat-outside"),
            _ => Some(text(category, "Percent"))
                .filter(|rate| !rate.is_empty())
                .map(|rate| format!("{rate} %"))
                .unwrap_or_default(),
        }
    }

    /// Discounts and charges with their reason, each as a label and an amount.
    fn adjustments(&self, node: Option<Node<'_>>) -> Vec<Pair> {
        parts(node, "AllowanceCharge")
            .map(Some)
            .filter_map(|item| {
                let amount = Some(money(item, "Amount")).filter(|amount| !amount.is_empty())?;
                let (key, sign) = if text(item, "ChargeIndicator") == "true" {
                    ("charge", "")
                } else {
                    ("discount", "-")
                };
                let label = joined(
                    [self.label(key), text(item, "AllowanceChargeReason")],
                    " · ",
                );
                Some([label, format!("{sign}{amount}")])
            })
            .collect()
    }

    fn row(&self, line: Node<'_>) -> Value {
        let line = Some(line);
        let item = part(line, &["Item"]);
        let quantity = field(line, "InvoicedQuantity").or_else(|| field(line, "CreditedQuantity"));
        let mut detail = vec![text(item, "Description")];
        detail.push(joined(
            parts(item, "AdditionalItemProperty").map(|property| {
                joined(
                    [text(Some(property), "Name"), text(Some(property), "Value")],
                    ": ",
                )
            }),
            ", ",
        ));
        let code = text(part(item, &["SellersItemIdentification"]), "ID");
        if !code.is_empty() {
            detail.push(format!("{}: {code}", self.label("item-code")));
        }
        detail.push(text(line, "Note"));
        let mut cells = vec![self.measured(quantity)];
        if self.priced() {
            detail.push(self.period(line));
            detail.extend(
                self.adjustments(line)
                    .into_iter()
                    .map(|[label, amount]| format!("{label} {amount}")),
            );
            let price = part(line, &["Price"]);
            let base = field(price, "BaseQuantity").filter(|base| {
                base.0
                    .text
                    .trim()
                    .parse::<Decimal>()
                    .is_ok_and(|base| base != Decimal::ONE)
            });
            cells.push(joined(
                [money(price, "PriceAmount"), self.measured(base)],
                " / ",
            ));
            cells.push(self.vat(part(item, &["ClassifiedTaxCategory"])));
            cells.push(money(line, "LineExtensionAmount"));
        }
        detail.retain(|text| !text.is_empty());
        json!({"item": text(item, "Name"), "detail": detail, "cells": cells})
    }

    fn vat_rows(&self) -> Vec<[String; 3]> {
        parts(self.root, "TaxTotal")
            .flat_map(|total| parts(Some(total), "TaxSubtotal"))
            .map(|subtotal| {
                let category = part(Some(subtotal), &["TaxCategory"]);
                [
                    joined(
                        [self.vat(category), text(category, "TaxExemptionReason")],
                        " · ",
                    ),
                    money(Some(subtotal), "TaxableAmount"),
                    money(Some(subtotal), "TaxAmount"),
                ]
            })
            .collect()
    }

    fn totals(&self) -> Vec<Pair> {
        let total = part(self.root, &["LegalMonetaryTotal"]);
        let mut rows = self.adjustments(self.root);
        rows.extend(self.pairs([("without-vat", money(total, "TaxExclusiveAmount"))]));
        // The second total repeats the tax in the currency of the tax office.
        for tax in parts(self.root, "TaxTotal") {
            rows.extend(self.pairs([("vat", money(Some(tax), "TaxAmount"))]));
        }
        rows.extend(self.pairs([
            ("with-vat", money(total, "TaxInclusiveAmount")),
            ("prepaid", money(total, "PrepaidAmount")),
            ("rounding", money(total, "PayableRoundingAmount")),
        ]));
        rows
    }

    fn sections(&self) -> Vec<Value> {
        let mut sections = Vec::new();
        if self.priced() {
            for means in parts(self.root, "PaymentMeans") {
                let account = part(Some(means), &["PayeeFinancialAccount"]);
                let pairs = self.pairs([
                    ("account", text(account, "ID")),
                    (
                        "bank",
                        text(part(account, &["FinancialInstitutionBranch"]), "ID"),
                    ),
                    ("reference", text(Some(means), "PaymentID")),
                ]);
                if !pairs.is_empty() {
                    sections
                        .push(json!({"label": self.label("payment"), "pairs": pairs, "texts": []}));
                }
            }
        }
        let terms = if self.priced() {
            text(part(self.root, &["PaymentTerms"]), "Note")
        } else {
            String::new()
        };
        let notes: Vec<_> = [terms, text(self.root, "Note")]
            .into_iter()
            .filter(|note| !note.is_empty())
            .collect();
        if !notes.is_empty() {
            sections.push(json!({"label": self.label("notes"), "pairs": [], "texts": notes}));
        }
        sections
    }

    fn data(&self) -> Value {
        let lines = self.root.into_iter().flat_map(|root| {
            root.children(CAC, "InvoiceLine")
                .chain(root.children(CAC, "CreditNoteLine"))
        });
        let labels = |keys: &[&str]| keys.iter().map(|key| self.label(key)).collect::<Vec<_>>();
        let payable = money(part(self.root, &["LegalMonetaryTotal"]), "PayableAmount");
        let priced = self.priced();
        json!({
            "title": self.title(),
            "notice": self.notice(),
            "number": self.number(),
            "parties": self.parties(),
            "facts": self.facts(),
            "columns": labels(if priced { &["item", "quantity", "price", "vat", "without-vat"] } else { &["item", "quantity"] }),
            "rows": lines.map(|line| self.row(line)).collect::<Vec<_>>(),
            "vat_columns": labels(&["vat-rate", "base", "vat-amount"]),
            "vat": if priced { self.vat_rows() } else { Vec::new() },
            "totals": if priced { self.totals() } else { Vec::new() },
            "payable": (priced && !payable.is_empty()).then(|| [self.label("payable"), payable]),
            "sections": self.sections(),
            "signatures": if priced { Vec::new() } else { labels(&["handed-over", "received"]) },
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
    let writer = Writer {
        language: language(wording)?,
        document,
        root: Some(Node(invoice)),
    };
    Ok(Printable::Typst(LAYOUT.into(), writer.data()))
}
