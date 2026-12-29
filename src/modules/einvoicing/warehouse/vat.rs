//! Check the IDs chosen on this invoice. The directory's IČ DPH does not
//! establish whether the party can use it for this particular supply.

use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::PgPool;

use super::{Issue, Node, Output, Severity, CAC};
use crate::modules::einvoicing::{prepared, presets::DocumentType};

#[derive(Debug, PartialEq, Eq)]
enum Registration {
    Payer,
    IntraCommunityOnly,
    Unknown,
}

#[derive(sqlx::FromRow)]
struct Entry {
    item: serde_json::Value,
    through: jiff_sqlx::Date,
}

impl Entry {
    fn registration(&self, supply: Date) -> Registration {
        use Registration::*;
        // Finančná správa publishes the date fields in ds_dphs.zip as DD.MM.YYYY.
        let field = |key: &str| self.item[key].as_str().unwrap_or("").trim();
        let effective = |key| Date::strptime("%d.%m.%Y", field(key)).is_ok_and(|date| date <= supply);
        if supply > self.through.to_jiff() || !effective("DATUM_REG")
            || (!field("DATUM_ZMENY_DRUHU_REG").is_empty() && !effective("DATUM_ZMENY_DRUHU_REG"))
        {
            return Unknown;
        }
        match field("DRUH_REG_DPH").replace(' ', "").as_str() {
            "§7" | "§7a" if field("PLAT_DPH_OD").is_empty() => IntraCommunityOnly,
            "§4" | "§4b" | "§5" if effective("PLAT_DPH_OD") => Payer,
            _ => Unknown,
        }
    }
}

struct Party<'a> {
    role: &'static str,
    ico: Option<&'a str>,
    vat: &'a str,
}

impl<'a> Party<'a> {
    fn read(root: Node<'a>, role: &'static str) -> Option<Self> {
        let party = root.one(CAC, role).ok()?.one(CAC, "Party").ok()?;
        let ico = party.one(CAC, "PartyLegalEntity").ok().and_then(|legal| legal.value("CompanyID").ok());
        let vat = party.children(CAC, "PartyTaxScheme").find_map(|scheme| {
            let code = scheme.one(CAC, "TaxScheme").ok()?.value("ID").ok()?;
            code.eq_ignore_ascii_case("VAT").then(|| scheme.value("CompanyID").ok()).flatten()
        })?;
        Some(Self { role, ico, vat })
    }

    fn issue(&self, root: Node<'_>, severity: Severity, key: &'static str) -> Issue {
        Issue {
            severity,
            path: format!("cac:{}/cac:Party/cac:PartyTaxScheme/cbc:CompanyID", self.role),
            message: crate::i18n::text_args(key, &[
                ("name", prepared::name(root, self.role).into()),
                ("vat", self.vat.into()),
            ]),
        }
    }

    fn registration(&self, entries: &[Entry], date: Option<Date>) -> Registration {
        let (Some(ico), Some(date)) = (self.ico, date) else { return Registration::Unknown };
        let mut matches = entries.iter().filter(|entry| {
            entry.item["ICO"] == ico && entry.item["IC_DPH"] == self.vat
        });
        match (matches.next(), matches.next()) {
            (Some(entry), None) => entry.registration(date),
            _ => Registration::Unknown,
        }
    }
}

// One offline read for both parties. The lookup excludes ambiguous IČOs.
// An unavailable mirror leaves the decision with the person issuing the invoice.
async fn registrations(pool: &PgPool, parties: &[Party<'_>], supply: Date) -> Vec<Entry> {
    let ids: Vec<_> = parties.iter().filter_map(|party| party.ico).collect();
    if ids.is_empty() {
        return Vec::new();
    }
    sqlx::query_as(
        "SELECT i.item, s.applied_through AS through
         FROM sk_sync s
         JOIN sk_vat v ON v.ico = ANY($1)
         JOIN sk_vat_items i ON i.item->>'ICO' = v.ico AND i.item->>'IC_DPH' = v.vat_id
         WHERE s.feed = 'vat' AND s.applied_through >= $2 AND s.succeeded_at IS NOT NULL",
    ).bind(ids).bind(supply.to_sqlx()).fetch_all(pool).await.unwrap_or_default()
}

fn supply_date(root: Node<'_>) -> Option<Date> {
    // A credit or correction may concern a much earlier supply.
    if !matches!(DocumentType::of(root.0), Some(DocumentType::CommercialInvoice | DocumentType::TaxInvoice
        | DocumentType::FactoredInvoice | DocumentType::SelfBilledInvoice))
    {
        return None;
    }
    root.value("TaxPointDate")
        .or_else(|_| root.one(CAC, "Delivery")?.value("ActualDeliveryDate"))
        .or_else(|_| root.value("IssueDate")).ok()?.parse().ok()
}

fn categories<'a>(root: Node<'a>) -> impl Iterator<Item = &'a str> {
    root.children(CAC, "InvoiceLine").chain(root.children(CAC, "CreditNoteLine"))
        .flat_map(|line| line.children(CAC, "Item"))
        .flat_map(|item| item.children(CAC, "ClassifiedTaxCategory"))
        .chain(root.children(CAC, "AllowanceCharge").flat_map(|entry| entry.children(CAC, "TaxCategory")))
        .chain(root.children(CAC, "TaxTotal").flat_map(|total| total.children(CAC, "TaxSubtotal"))
            .flat_map(|subtotal| subtotal.children(CAC, "TaxCategory")))
        .filter_map(|category| category.value("ID").ok())
}

pub(super) async fn review(pool: Option<&PgPool>, root: Node<'_>, output: Output, issues: &mut Vec<Issue>) {
    let roles = ["AccountingSupplierParty", "AccountingCustomerParty"];
    let parties: Vec<_> = roles.into_iter().filter_map(|role| Party::read(root, role)).collect();
    if parties.is_empty() {
        return;
    }
    // Peppol BR-O-02, BR-O-03 and BR-O-04. Paper keeps its own rules.
    if output == Output::Electronic && categories(root).any(|category| category == "O") {
        issues.extend(parties.iter().map(|party| party.issue(root, Severity::Error, "server-invoice-outside-vat")));
        return;
    }
    let domestic = roles.into_iter().all(|role| {
        root.one(CAC, role).and_then(|node| node.one(CAC, "Party"))
            .and_then(|party| party.one(CAC, "PostalAddress"))
            .and_then(|address| address.one(CAC, "Country"))
            .and_then(|country| country.value("IdentificationCode"))
            .is_ok_and(|country| country.eq_ignore_ascii_case("SK"))
    });
    let abroad = root.children(CAC, "Delivery").any(|delivery| {
        delivery.one(CAC, "DeliveryLocation").and_then(|location| location.one(CAC, "Address"))
            .and_then(|address| address.one(CAC, "Country"))
            .and_then(|country| country.value("IdentificationCode"))
            .is_ok_and(|country| !country.eq_ignore_ascii_case("SK"))
    });
    if !domestic || abroad || categories(root).any(|category| matches!(category, "K" | "G")) {
        return;
    }
    let date = supply_date(root);
    let entries = match (pool, date) {
        (Some(pool), Some(date)) => registrations(pool, &parties, date).await,
        _ => Vec::new(),
    };
    for party in parties {
        let (severity, key) = match party.registration(&entries, date) {
            Registration::Payer => continue,
            Registration::IntraCommunityOnly => (Severity::Error, "server-invoice-domestic-vat"),
            Registration::Unknown => (Severity::Warning, "server-invoice-confirm-vat"),
        };
        issues.push(party.issue(root, severity, key));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::{einvoicing::tests::database::EXPECTED, xml};
    use jiff::civil::date;

    #[test]
    fn only_a_dated_unambiguous_registration_covers_the_supply() {
        let party = Party { role: "AccountingCustomerParty", ico: Some("12345678"), vat: "SK2020123456" };
        let supply = Some(date(2027, 1, 5));
        let entry = |kind: &str| Entry {
            item: serde_json::json!({
                "ICO": "12345678", "IC_DPH": "SK2020123456",
                "DRUH_REG_DPH": kind, "DATUM_REG": "05.01.2027"
            }),
            through: date(2027, 1, 6).to_sqlx(),
        };
        use Registration::*;
        assert_eq!(party.registration(&[entry("§ 7")], supply), IntraCommunityOnly);
        assert_eq!(party.registration(&[entry("§7a")], supply), IntraCommunityOnly);
        assert_eq!(party.registration(&[entry("§7a")], Some(date(2027, 1, 4))), Unknown);
        assert_eq!(party.registration(&[entry("§7a")], Some(date(2027, 1, 7))), Unknown);
        assert_eq!(party.registration(&[entry("§7"), entry("§4")], supply), Unknown);
        let mut payer = entry("§4");
        assert_eq!(payer.registration(supply.unwrap()), Unknown);
        payer.item["PLAT_DPH_OD"] = "05.01.2027".into();
        assert_eq!(payer.registration(supply.unwrap()), Payer);
        payer.item["DATUM_ZMENY_DRUHU_REG"] = "06.01.2027".into();
        assert_eq!(payer.registration(supply.unwrap()), Unknown);
    }

    #[sqlx::test(migrations = false)]
    async fn domestic_vat_review_uses_the_local_registration_and_the_invoice_choices(pool: PgPool) {
        sqlx::migrate!("./migrations/data").run(&pool).await.unwrap();
        sqlx::query("INSERT INTO sk_sync (feed, applied_through, succeeded_at) VALUES ('vat', $1, CURRENT_TIMESTAMP)")
            .bind(date(2027, 1, 5).to_sqlx()).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO sk_vat (ico, vat_id) VALUES ('12345678', 'SK2020123456'), ('87654321', 'SK2020654321')")
            .execute(&pool).await.unwrap();
        sqlx::query(
            r#"INSERT INTO sk_vat_items (item) VALUES
               ('{"ICO":"12345678","IC_DPH":"SK2020123456","DRUH_REG_DPH":"§4","DATUM_REG":"01.01.2015","PLAT_DPH_OD":"01.01.2015"}'),
               ('{"ICO":"87654321","IC_DPH":"SK2020654321","DRUH_REG_DPH":"§7a","DATUM_REG":"01.01.2015"}')"#,
        ).execute(&pool).await.unwrap();
        let both = EXPECTED.replace(
            "<cac:AccountingCustomerParty>\n    <cac:Party>",
            "<cac:AccountingCustomerParty><cac:Party><cac:PartyTaxScheme><cbc:CompanyID>SK2020654321</cbc:CompanyID>
             <cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>",
        );
        let findings = async |text: &str, output: Output, data: Option<&PgPool>| {
            let document = xml::parse(text).unwrap();
            let mut issues = Vec::new();
            review(data, Node(&document), output, &mut issues).await;
            issues
        };
        for output in [Output::Electronic, Output::Paper] {
            let blocked = findings(&both, output, Some(&pool)).await;
            assert_eq!(blocked.len(), 1);
            assert_eq!(blocked[0].severity, Severity::Error);
            assert!(blocked[0].path.contains("AccountingCustomerParty"));
            assert!(blocked[0].message.contains("SK2020654321"));
            assert!(findings(EXPECTED, output, Some(&pool)).await.is_empty());
            let unknown = findings(&both, output, None).await;
            assert_eq!(unknown.len(), 2);
            assert!(unknown.iter().all(|issue| issue.severity == Severity::Warning));
            let foreign = both.replacen(">SK</cbc:IdentificationCode>", ">CZ</cbc:IdentificationCode>", 1);
            assert!(findings(&foreign, output, Some(&pool)).await.is_empty());
            let intra = both.replace(">S</cbc:ID>", ">K</cbc:ID>");
            assert!(findings(&intra, output, Some(&pool)).await.is_empty());
        }
        let outside = both.replace(">S</cbc:ID>", ">O</cbc:ID>");
        let excluded = findings(&outside, Output::Electronic, None).await;
        assert_eq!(excluded.len(), 2);
        assert!(excluded.iter().all(|issue| issue.severity == Severity::Error));
        assert!(findings(&outside, Output::Paper, None).await.iter().all(|issue| issue.severity == Severity::Warning));
    }
}
