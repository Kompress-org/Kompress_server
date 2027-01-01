use crate::column_types::money as amounts;

use common::proto::kompress::bank_reconciliation as api;
use tonic::Status;

use super::model;
use crate::column_types::money::{IsoMoney, money_to_proto};
use crate::modules::xml::{
    Conformance, Declarations, Namespaces, Rules, XmlElement, XmlError, parse_with,
};

pub(super) const PARSER_VERSION: &str = "camt053-v1";
pub(super) const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
const NAMESPACES: [&str; 2] = [
    "urn:iso:std:iso:20022:tech:xsd:camt.053.001.02",
    "urn:iso:std:iso:20022:tech:xsd:camt.053.001.08",
];

const RULES: Rules = Rules {
    max_bytes: MAX_FILE_BYTES,
    max_depth: 64,
    max_elements: 200_000,
    namespaces: Namespaces::OneOf(&NAMESPACES),
    declarations: Declarations::Checked,
    // A control character in a note or an undeclared `xsi:schemaLocation`
    // is no reason to refuse the statement of a bank.
    conformance: Conformance::Tolerant,
};

/// An element of the statement. All of them are in the one camt namespace,
/// so the local name is enough to find it.
#[derive(Clone, Copy)]
struct Node<'a>(&'a XmlElement);

impl<'a> Node<'a> {
    fn children(self, name: &str) -> impl Iterator<Item = Self> {
        self.0
            .children
            .iter()
            .filter(move |child| child.name.local == name)
            .map(Self)
    }

    fn attribute(self, name: &str) -> Option<&'a str> {
        self.0
            .attributes
            .iter()
            .find(|(attribute, _)| attribute.namespace.is_none() && attribute.local == name)
            .map(|(_, value)| value.as_str())
    }

    fn at(self, path: &str) -> Option<Self> {
        let mut node = self;
        for segment in path.split('/') {
            let mut children = node.children(segment);
            node = children.next()?;
            if children.next().is_some() {
                return None;
            }
        }
        Some(node)
    }

    fn text(self, path: &str) -> &'a str {
        self.at(path).map_or("", |node| node.0.text.trim())
    }

    fn required(self, path: &str) -> Result<&'a str, Status> {
        let value = self.text(path);
        if value.is_empty() {
            Err(invalid(crate::i18n::text_args(
                "server-template-e999da3092e1",
                &[("v0", format!("{}", path))],
            )))
        } else {
            Ok(value)
        }
    }
}

fn invalid(message: impl Into<String>) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-970c310ce9f3",
        &[("detail0", format!("{}", message.into()))],
    )
}

/// Says why the shared parser refused the file in the words of this module.
fn refused(error: XmlError) -> Status {
    let key = match error {
        XmlError::Syntax(_) | XmlError::Forbidden { .. } => return invalid(error.to_string()),
        XmlError::TooLarge => "server-extra-62cc51d41bca",
        XmlError::Empty | XmlError::NoRoot => "server-extra-00fab9544c99",
        XmlError::TooComplex => "server-extra-d9e6eb8fe144",
        XmlError::NameNotUtf8 => "server-extra-0a511f089778",
        XmlError::NoNamespace | XmlError::UndeclaredPrefix(_) => "server-extra-c62a488193fd",
        XmlError::UnacceptedNamespace(_) => "server-extra-07201b174a4b",
        XmlError::MixedNamespaces => "server-extra-7fb1d378b78d",
        XmlError::UnmatchedEnd => "server-extra-d97016cb42d0",
        XmlError::TextOutsideRoot => "server-extra-59a300c83420",
        XmlError::CdataOutsideRoot => "server-extra-b1ab4dec2e36",
        XmlError::ReferenceOutsideRoot => "server-extra-cb6b09289709",
        XmlError::UnknownEntity(_) => "server-extra-1b4cd00f9206",
        XmlError::Doctype => "server-extra-60e4b9e320a3",
        XmlError::NotUtf8 => "server-extra-807ae9a35b53",
        XmlError::Unclosed => "server-extra-1744a8885cbf",
        XmlError::TwoRoots => "server-extra-ac74cbe71939",
    };
    invalid(crate::i18n::text(key))
}

fn xml(contents: &[u8]) -> Result<XmlElement, Status> {
    if contents.is_empty() || contents.len() > MAX_FILE_BYTES {
        return Err(invalid(
            crate::i18n::text("server-extra-62cc51d41bca").as_str(),
        ));
    }
    let input = std::str::from_utf8(contents)
        .map_err(|_| invalid(crate::i18n::text("server-extra-cc0fa65a8848").as_str()))?;
    let root = parse_with(input, &RULES).map_err(refused)?;
    if root.name.local != "Document" {
        return Err(invalid(
            crate::i18n::text("server-extra-54869ae55930").as_str(),
        ));
    }
    Ok(root)
}

fn amount(node: Node<'_>, currency: &str) -> Result<IsoMoney, Status> {
    if node.attribute("Ccy") != Some(currency) {
        return Err(invalid(
            crate::i18n::text("server-extra-336bd04466be").as_str(),
        ));
    }
    let value = amounts::money(node.0.text.trim(), currency)?;
    if value.is_negative() {
        return Err(invalid(
            crate::i18n::text("server-extra-72e14a84cdbb").as_str(),
        ));
    }
    Ok(value)
}

fn direction(node: Node<'_>, amount: IsoMoney) -> Result<IsoMoney, Status> {
    match node.required("CdtDbtInd")? {
        "CRDT" => Ok(amount),
        "DBIT" => Ok(-amount),
        _ => Err(invalid(
            crate::i18n::text("server-extra-d06c6cb4d109").as_str(),
        )),
    }
}

fn calendar(node: Node<'_>, path: &str) -> Result<String, Status> {
    let date = node.text(&format!("{path}/Dt"));
    let value = if date.is_empty() {
        let timestamp = node.required(&format!("{path}/DtTm"))?;
        if timestamp.len() <= 10 || timestamp.as_bytes()[10] != b'T' {
            return Err(invalid(
                crate::i18n::text("server-extra-d16643d91b47").as_str(),
            ));
        }
        timestamp
            .get(..10)
            .ok_or_else(|| invalid(crate::i18n::text("server-extra-d16643d91b47").as_str()))?
    } else {
        date
    };
    Ok(model::date(value)?.to_string())
}

fn balance(statement: Node<'_>, code: &str, currency: &str) -> Result<(IsoMoney, String), Status> {
    let mut balances = statement
        .children("Bal")
        .filter(|node| node.text("Tp/CdOrPrtry/Cd") == code);
    let balance = balances.next().ok_or_else(|| {
        invalid(crate::i18n::text_args(
            "server-template-dd912317e8d6",
            &[("v0", format!("{}", code))],
        ))
    })?;
    if balances.next().is_some() {
        return Err(invalid(crate::i18n::text_args(
            "server-extra-2b3addce010a",
            &[("v0", format!("{}", code))],
        )));
    }
    let value = amount(
        balance
            .at("Amt")
            .ok_or_else(|| invalid(crate::i18n::text("server-extra-fdcbdddf4da6").as_str()))?,
        currency,
    )?;
    Ok((direction(balance, value)?, calendar(balance, "Dt")?))
}

fn reference(node: Node<'_>) -> String {
    let structured = node.text("RmtInf/Strd/CdtrRefInf/Ref");
    if !structured.is_empty() {
        return structured.into();
    }
    let end_to_end = node.text("Refs/EndToEndId");
    if !end_to_end.is_empty() && end_to_end != "NOTPROVIDED" {
        return end_to_end.into();
    }
    node.children("RmtInf")
        .flat_map(|rmt| rmt.children("Ustrd"))
        .map(|text| text.0.text.trim())
        .collect::<Vec<_>>()
        .join(" ")
}

fn datetime(value: &str) -> Result<jiff::civil::DateTime, Status> {
    let suffix = value
        .get(19..)
        .ok_or_else(|| invalid(crate::i18n::text("server-extra-f143fd23a008").as_str()))?;
    let zone = suffix.find(['Z', '+', '-']).map(|index| index + 19);
    if zone.is_some() && value.parse::<jiff::Timestamp>().is_err() {
        return Err(invalid(
            crate::i18n::text("server-extra-e9da2b76dcaf").as_str(),
        ));
    }
    value
        .get(..zone.unwrap_or(value.len()))
        .ok_or_else(|| invalid(crate::i18n::text("server-extra-f143fd23a008").as_str()))?
        .parse::<jiff::civil::DateTime>()
        .map_err(|_| invalid(crate::i18n::text("server-extra-f143fd23a008").as_str()))
}

fn period_dates(from: &str, to: &str) -> Result<(String, String, bool), Status> {
    let from = datetime(from)?;
    let to = datetime(to)?;
    if to < from {
        return Err(invalid(
            crate::i18n::text("server-extra-ae251d33770a").as_str(),
        ));
    }
    let midnight = |value: jiff::civil::DateTime| {
        value.hour() == 0
            && value.minute() == 0
            && value.second() == 0
            && value.subsec_nanosecond() == 0
    };
    let whole_days = midnight(from)
        && ((to.hour() == 23 && to.minute() == 59 && to.second() == 59)
            || (midnight(to) && to.date() > from.date()));
    let end = if whole_days && midnight(to) {
        to.date()
            .yesterday()
            .map_err(|_| invalid(crate::i18n::text("server-extra-b0f0d66d27ed").as_str()))?
    } else {
        to.date()
    };
    Ok((from.date().to_string(), end.to_string(), whole_days))
}

pub(super) fn parse(contents: &[u8]) -> Result<Vec<api::PreviewStatement>, Status> {
    let root = xml(contents)?;
    let message = Node(&root)
        .at("BkToCstmrStmt")
        .ok_or_else(|| invalid(crate::i18n::text("server-extra-c8c7eba3ce9b").as_str()))?;
    let mut result = Vec::new();
    for statement in message.children("Stmt") {
        if result.len() >= 100 {
            return Err(invalid(
                crate::i18n::text("server-extra-3700e2f09f81").as_str(),
            ));
        }
        let iban = model::iban(statement.required("Acct/Id/IBAN")?)?;
        let currency = statement.required("Acct/Ccy")?;
        crate::column_types::money::require_iso_currency_code(currency).map_err(invalid)?;
        let (opening, opening_date) = balance(statement, "OPBD", currency)?;
        let (closing, closing_date) = balance(statement, "CLBD", currency)?;
        let mut issues = Vec::new();
        let period = statement.at("FrToDt");
        let (from_date, to_date) = if let Some(period) = period {
            let from = period.required("FrDtTm")?;
            let to = period.required("ToDtTm")?;
            let (from, to, complete) = period_dates(from, to)?;
            if !complete {
                issues.push(model::issue(
                    api::IssueKind::IncompleteCoverage,
                    crate::i18n::text("server-31501f81db6c"),
                    false,
                ));
            }
            if opening_date > from || closing_date != to {
                issues.push(model::issue(
                    api::IssueKind::IncompleteCoverage,
                    crate::i18n::text("server-c5438fe6f699"),
                    false,
                ));
            }
            (from, to)
        } else {
            issues.push(model::issue(
                api::IssueKind::IncompleteCoverage,
                crate::i18n::text("server-ae1cb91f1531"),
                false,
            ));
            (opening_date, closing_date)
        };
        if from_date > to_date {
            return Err(invalid(
                crate::i18n::text("server-extra-ae251d33770a").as_str(),
            ));
        }
        let mut entries = Vec::new();
        let mut total = amounts::zero(currency)?;
        for entry in statement.children("Ntry") {
            let status = if entry.text("Sts/Cd").is_empty() {
                entry.text("Sts")
            } else {
                entry.text("Sts/Cd")
            };
            if status != "BOOK" {
                return Err(invalid(
                    crate::i18n::text("server-extra-00b9f88394b5").as_str(),
                ));
            }
            let entry_amount = direction(
                entry,
                amount(
                    entry.at("Amt").ok_or_else(|| {
                        invalid(crate::i18n::text("server-extra-0e9909c6d855").as_str())
                    })?,
                    currency,
                )?,
            )?;
            let booking_date = calendar(entry, "BookgDt")?;
            if booking_date < from_date || booking_date > to_date {
                return Err(invalid(
                    crate::i18n::text("server-extra-4cc5f4e1d1ec").as_str(),
                ));
            }
            let value_date = if entry.at("ValDt").is_some() {
                calendar(entry, "ValDt")?
            } else {
                String::new()
            };
            let details: Vec<_> = entry
                .children("NtryDtls")
                .flat_map(|node| node.children("TxDtls"))
                .collect();
            let mut normalized = Vec::new();
            let mut normalized_total = amounts::zero(currency)?;
            let items: Vec<Option<Node>> = if details.is_empty() {
                vec![None]
            } else {
                details.into_iter().map(Some).collect()
            };
            for detail in &items {
                let value = if items.len() == 1 {
                    entry_amount
                } else {
                    let detail = detail.ok_or_else(|| {
                        invalid(crate::i18n::text("server-extra-e5d07d6c5ef7").as_str())
                    })?;
                    let value = amount(
                        detail
                            .at("AmtDtls/TxAmt/Amt")
                            .or_else(|| detail.at("Amt"))
                            .ok_or_else(|| {
                                invalid(crate::i18n::text("server-extra-6da2509ab617").as_str())
                            })?,
                        currency,
                    )?;
                    if detail.at("CdtDbtInd").is_some() {
                        direction(detail, value)?
                    } else if entry_amount.is_negative() {
                        -value
                    } else {
                        value
                    }
                };
                let node = detail.unwrap_or(entry);
                let bank_reference = if items.len() > 1 {
                    node.text("Refs/AcctSvcrRef")
                } else {
                    let reference = entry.text("AcctSvcrRef");
                    if reference.is_empty() {
                        node.text("Refs/AcctSvcrRef")
                    } else {
                        reference
                    }
                };
                normalized_total = amounts::add(normalized_total, value)?;
                let party = if value.is_negative() {
                    "Cdtr"
                } else {
                    "Dbtr"
                };
                let name = node.text(&format!("RltdPties/{party}/Nm"));
                let counterparty = if name.is_empty() {
                    node.text(&format!("RltdPties/{party}/Pty/Nm"))
                } else {
                    name
                };
                let mut description = node
                    .children("RmtInf")
                    .flat_map(|rmt| rmt.children("Ustrd"))
                    .map(|text| text.0.text.trim())
                    .collect::<Vec<_>>()
                    .join(" ");
                if !entry.text("AddtlNtryInf").is_empty() {
                    if !description.is_empty() {
                        description.push(' ');
                    }
                    description.push_str(entry.text("AddtlNtryInf"));
                }
                normalized.push(api::Entry {
                    bank_reference: if matches!(bank_reference, "NOTPROVIDED" | "NONREF") {
                        String::new()
                    } else {
                        bank_reference.into()
                    },
                    booking_date: booking_date.clone(),
                    value_date: value_date.clone(),
                    amount: Some(common::iso_money::money_to_proto(&value)),
                    reference: detail.map(reference).unwrap_or_default(),
                    counterparty: counterparty.into(),
                    counterparty_iban: node.text(&format!("RltdPties/{party}Acct/Id/IBAN")).into(),
                    description,
                    reversal: match entry.text("RvslInd") {
                        "" | "false" | "0" => false,
                        "true" | "1" => true,
                        _ => {
                            return Err(invalid(
                                crate::i18n::text("server-extra-0582a03abc0d").as_str(),
                            ));
                        }
                    },
                    bank_transaction_code: [
                        entry.text("BkTxCd/Domn/Cd"),
                        entry.text("BkTxCd/Domn/Fmly/Cd"),
                        entry.text("BkTxCd/Domn/Fmly/SubFmlyCd"),
                        entry.text("BkTxCd/Prtry/Cd"),
                    ]
                    .join("/"),
                    ..Default::default()
                });
            }
            if !normalized_total
                .eq(&entry_amount)
                .map_err(crate::error::money)?
            {
                return Err(invalid(
                    crate::i18n::text("server-extra-42ca4c23f0dd").as_str(),
                ));
            }
            total = amounts::add(total, normalized_total)?;
            entries.extend(normalized);
            if entries.len() > 20_000 {
                return Err(invalid(
                    crate::i18n::text("server-extra-ac7167ba3bec").as_str(),
                ));
            }
        }
        if !amounts::add(opening, total)?
            .eq(&closing)
            .map_err(crate::error::money)?
        {
            return Err(invalid(
                crate::i18n::text("server-extra-3a2f20be1521").as_str(),
            ));
        }
        result.push(api::PreviewStatement {
            statement: Some(api::Statement {
                bank_reference: statement.required("Id")?.into(),
                iban,
                currency: currency.into(),
                from_date,
                to_date,
                opening_balance: Some(money_to_proto(&opening)),
                closing_balance: Some(money_to_proto(&closing)),
                parser_version: PARSER_VERSION.into(),
                ..Default::default()
            }),
            entries,
            issues,
        });
    }
    if result.is_empty() {
        return Err(invalid(
            crate::i18n::text("server-extra-69dfe18b1be4").as_str(),
        ));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(version: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<Document xmlns="urn:iso:std:iso:20022:tech:xsd:camt.053.001.{version}"><BkToCstmrStmt><Stmt>
<Id>synthetic-001</Id><FrToDt><FrDtTm>2026-09-01T00:00:00</FrDtTm><ToDtTm>2026-09-01T23:59:59</ToDtTm></FrToDt>
<Acct><Id><IBAN>SK3112000000198742637541</IBAN></Id><Ccy>EUR</Ccy></Acct>
<Bal><Tp><CdOrPrtry><Cd>OPBD</Cd></CdOrPrtry></Tp><Amt Ccy="EUR">100.00</Amt><CdtDbtInd>CRDT</CdtDbtInd><Dt><Dt>2026-09-01</Dt></Dt></Bal>
<Bal><Tp><CdOrPrtry><Cd>CLBD</Cd></CdOrPrtry></Tp><Amt Ccy="EUR">112.50</Amt><CdtDbtInd>CRDT</CdtDbtInd><Dt><Dt>2026-09-01</Dt></Dt></Bal>
<Ntry><Amt Ccy="EUR">12.50</Amt><CdtDbtInd>CRDT</CdtDbtInd><Sts>BOOK</Sts><BookgDt><Dt>2026-09-01</Dt></BookgDt>
<AcctSvcrRef>bank-001</AcctSvcrRef><NtryDtls><TxDtls><Refs><EndToEndId>00123</EndToEndId></Refs>
<RltdPties><Dbtr><Nm>A &amp; B</Nm></Dbtr></RltdPties><RmtInf><Ustrd>Invoice &#49;</Ustrd></RmtInf></TxDtls></NtryDtls></Ntry>
</Stmt></BkToCstmrStmt></Document>"#
        )
    }

    #[test]
    fn parses_supported_versions_without_losing_references_or_decimals() {
        for version in ["02", "08"] {
            let xml = fixture(version);
            let xml = if version == "08" {
                xml.replace("<Sts>BOOK</Sts>", "<Sts><Cd>BOOK</Cd></Sts>")
            } else {
                xml
            };
            let statements = parse(xml.as_bytes()).unwrap();
            assert_eq!(statements.len(), 1);
            assert_eq!(statements[0].entries[0].amount.as_ref().unwrap().amount, "12.50");
            assert_eq!(statements[0].entries[0].reference, "00123");
            assert_eq!(statements[0].entries[0].counterparty, "A & B");
            assert_eq!(statements[0].entries[0].description, "Invoice 1");
        }
    }

    #[test]
    fn rejects_inconsistent_or_unsafe_documents() {
        let valid = fixture("02");
        for invalid in [
            valid.replace("112.50", "112.51"),
            valid.replace("BOOK", "PDNG"),
            valid.replace("Ccy=\"EUR\">12.50", "Ccy=\"USD\">12.50"),
            valid.replace("12.50</Amt>", "12.50000000000000000000000000001</Amt>"),
            valid.replace("12.50</Amt>", "-12.50</Amt>"),
            valid.replace("<BkToCstmrStmt>", "<BkToCstmrStmt xmlns=\"urn:other\">"),
            valid.replace(
                "<Document ",
                "<!DOCTYPE Document [<!ENTITY x SYSTEM 'file:///etc/passwd'>]><Document ",
            ),
            valid.replace("A &amp; B", "&external;"),
            fixture("99"),
            valid.replace("2026-09-01T00:00:00", "ééééééééééé"),
        ] {
            assert!(parse(invalid.as_bytes()).is_err());
        }
    }

    fn refusal(contents: &[u8]) -> String {
        parse(contents).unwrap_err().message().to_owned()
    }

    #[test]
    fn refusals_keep_their_localized_reason() {
        let valid = fixture("02");
        let camt = r#"<Document xmlns="urn:iso:std:iso:20022:tech:xsd:camt.053.001.02">"#;
        for (contents, key) in [
            (String::new(), "server-extra-62cc51d41bca"),
            (" ".repeat(MAX_FILE_BYTES + 1), "server-extra-62cc51d41bca"),
            (" \n".into(), "server-extra-00fab9544c99"),
            ("<Document/>".into(), "server-extra-c62a488193fd"),
            ("<x:Document/>".into(), "server-extra-c62a488193fd"),
            (fixture("99"), "server-extra-07201b174a4b"),
            (
                valid.replace("<BkToCstmrStmt>", "<BkToCstmrStmt xmlns=\"urn:other\">"),
                "server-extra-7fb1d378b78d",
            ),
            (
                valid.replace("<Document ", "<!DOCTYPE Document><Document "),
                "server-extra-60e4b9e320a3",
            ),
            (valid.replace("A &amp; B", "&external;"), "server-extra-1b4cd00f9206"),
            (valid.replace("UTF-8", "ISO-8859-1"), "server-extra-807ae9a35b53"),
            (format!("{valid}text"), "server-extra-59a300c83420"),
            (format!("{valid}<![CDATA[x]]>"), "server-extra-b1ab4dec2e36"),
            (format!("{valid}&amp;"), "server-extra-cb6b09289709"),
            (format!("{camt}</Document>{camt}</Document>"), "server-extra-ac74cbe71939"),
            (camt.into(), "server-extra-1744a8885cbf"),
            (
                valid.replace("<Document ", "<Other ").replace("</Document>", "</Other>"),
                "server-extra-54869ae55930",
            ),
        ] {
            assert_eq!(
                refusal(contents.as_bytes()),
                invalid(crate::i18n::text(key)).message(),
            );
        }
        assert_eq!(
            refusal(b"\xff"),
            invalid(crate::i18n::text("server-extra-cc0fa65a8848")).message(),
        );
    }

    #[test]
    fn statements_keep_their_own_depth_and_element_limits() {
        let too_complex = invalid(crate::i18n::text("server-extra-d9e6eb8fe144"));
        let valid = fixture("02");
        let nested = |levels: usize| {
            let inside = format!("{}{}", "<X>".repeat(levels), "</X>".repeat(levels));
            valid.replace("</Stmt>", &format!("{inside}</Stmt>"))
        };
        // Document, BkToCstmrStmt and Stmt are the first three levels.
        assert!(parse(nested(61).as_bytes()).is_ok());
        assert_eq!(refusal(nested(62).as_bytes()), too_complex.message());

        let used = valid.matches('<').count() - valid.matches("</").count() - 1;
        let filled = |elements: usize| {
            valid.replace("</Stmt>", &format!("{}</Stmt>", "<X/>".repeat(elements - used)))
        };
        assert!(parse(filled(200_000).as_bytes()).is_ok());
        assert_eq!(refusal(filled(200_001).as_bytes()), too_complex.message());
    }

    #[test]
    fn a_prefix_for_the_namespace_reads_the_same_and_a_prefixed_currency_does_not_count() {
        let plain = fixture("02");
        let (declaration, document) = plain.split_once('\n').unwrap();
        let prefixed = document
            .replace('<', "<c:")
            .replace("<c:/", "</c:")
            .replace("xmlns=", "xmlns:c=");
        let prefixed = format!("{declaration}\n{prefixed}");
        assert_eq!(
            parse(prefixed.as_bytes()).unwrap(),
            parse(plain.as_bytes()).unwrap()
        );
        assert_eq!(
            refusal(prefixed.replace(" Ccy=", " c:Ccy=").as_bytes()),
            invalid(crate::i18n::text("server-extra-336bd04466be")).message()
        );
    }

    #[test]
    fn control_characters_and_undeclared_attribute_prefixes_do_not_refuse_a_statement() {
        let xml = fixture("02")
            .replace("Invoice &#49;", "Invoice \u{1}&#2;")
            .replace("<Document ", "<Document xsi:schemaLocation=\"urn:a a.xsd\" ");
        let statements = parse(xml.as_bytes()).unwrap();
        assert_eq!(statements[0].entries[0].description, "Invoice \u{1}\u{2}");
    }

    #[test]
    fn a_broken_entity_in_a_namespace_declaration_refuses_a_statement() {
        let valid = fixture("02");
        for (value, detail) in [
            ("http://bank.example/?a=1&b=2", "Cannot find ';' after '&'"),
            ("&bank;", "unrecognized entity `bank`"),
            ("&#0;", "invalid character reference"),
        ] {
            for element in ["BkToCstmrStmt", "Ntry"] {
                let with = |attribute: &str| {
                    valid.replace(
                        &format!("<{element}>"),
                        &format!("<{element} {attribute}=\"{value}\">"),
                    )
                };
                let status = parse(with("xmlns:b").as_bytes()).unwrap_err();
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                assert_eq!(
                    status.metadata().get("kompress-message-key").unwrap().to_str().unwrap(),
                    "server-template-970c310ce9f3"
                );
                assert!(status.message().contains(detail), "{}", status.message());
                // The same words as for the value of any other attribute.
                assert_eq!(status.message(), refusal(with("note").as_bytes()));
            }
        }
    }

    #[test]
    fn an_escaped_namespace_declaration_changes_nothing_in_a_statement() {
        let valid = fixture("02");
        let declared = valid
            .replace(
                "<BkToCstmrStmt>",
                "<BkToCstmrStmt xmlns:b=\"http://bank.example/?a=1&amp;b=2\">",
            )
            .replace("<Ntry>", "<Ntry xmlns:c=\"http://bank.example/?a=1&#38;b=2\">");
        assert_eq!(
            parse(declared.as_bytes()).unwrap(),
            parse(valid.as_bytes()).unwrap()
        );
    }

    #[test]
    fn missing_period_is_not_evidence_of_continuous_coverage() {
        let xml = fixture("02").replace("<FrToDt><FrDtTm>2026-09-01T00:00:00</FrDtTm><ToDtTm>2026-09-01T23:59:59</ToDtTm></FrToDt>", "");
        let parsed = parse(xml.as_bytes()).unwrap();
        assert_eq!(
            parsed[0].issues[0].kind,
            api::IssueKind::IncompleteCoverage as i32
        );
    }

    #[test]
    fn coverage_requires_whole_days_and_handles_exclusive_midnight() {
        assert_eq!(
            period_dates("2026-09-01T00:00:00", "2026-09-02T00:00:00").unwrap(),
            ("2026-09-01".into(), "2026-09-01".into(), true)
        );
        assert!(
            !period_dates("2026-09-01T12:00:00", "2026-09-01T23:59:59")
                .unwrap()
                .2
        );
        assert!(period_dates("2026-09-01T25:00:00", "2026-09-02T00:00:00").is_err());
        assert!(period_dates("2026-09-02T00:00:00", "2026-09-01T00:00:00").is_err());
    }

    #[test]
    fn batch_details_must_reconcile_to_the_booked_amount() {
        let xml = fixture("02");
        let original = "<Refs><EndToEndId>00123</EndToEndId></Refs>";
        let xml = xml.replace(
            original,
            "<AmtDtls><TxAmt><Amt Ccy=\"EUR\">2.50</Amt></TxAmt></AmtDtls>",
        );
        let xml = xml.replace("</TxDtls></NtryDtls>", "</TxDtls><TxDtls><AmtDtls><TxAmt><Amt Ccy=\"EUR\">10</Amt></TxAmt></AmtDtls></TxDtls></NtryDtls>");
        let entries = parse(xml.as_bytes()).unwrap().remove(0).entries;
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|entry| entry.bank_reference.is_empty()));
        assert!(parse(xml.replace(">10</Amt>", ">11</Amt>").as_bytes()).is_err());
    }
}
