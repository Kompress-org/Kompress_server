use std::collections::HashMap;

use common::proto::komp_ac::bank_reconciliation as api;
use quick_xml::{NsReader, escape::resolve_xml_entity, events::Event, name::ResolveResult};
use rust_decimal::Decimal;
use tonic::Status;

use super::model;
use crate::column_types::money::format_decimal;

pub(super) const PARSER_VERSION: &str = "camt053-v1";
pub(super) const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
const NAMESPACES: [&str; 2] = [
    "urn:iso:std:iso:20022:tech:xsd:camt.053.001.02",
    "urn:iso:std:iso:20022:tech:xsd:camt.053.001.08",
];

#[derive(Default)]
struct Node {
    name: String,
    text: String,
    attributes: HashMap<String, String>,
    children: Vec<Node>,
}

impl Node {
    fn children<'a>(&'a self, name: &str) -> impl Iterator<Item = &'a Node> {
        self.children.iter().filter(move |node| node.name == name)
    }

    fn at(&self, path: &str) -> Option<&Node> {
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

    fn text(&self, path: &str) -> &str {
        self.at(path).map_or("", |node| node.text.trim())
    }

    fn required(&self, path: &str) -> Result<&str, Status> {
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

fn xml(contents: &[u8]) -> Result<Node, Status> {
    if contents.is_empty() || contents.len() > MAX_FILE_BYTES {
        return Err(invalid(
            crate::i18n::text("server-extra-62cc51d41bca").as_str(),
        ));
    }
    let input = std::str::from_utf8(contents)
        .map_err(|_| invalid(crate::i18n::text("server-extra-cc0fa65a8848").as_str()))?;
    let mut reader = NsReader::from_str(input);
    let mut stack: Vec<Node> = Vec::new();
    let mut root = None;
    let mut namespace = String::new();
    let mut count = 0;
    loop {
        let (resolved, event) = reader
            .read_resolved_event()
            .map_err(|error| invalid(error.to_string()))?;
        match event {
            Event::Start(ref tag) | Event::Empty(ref tag) => {
                let ResolveResult::Bound(ns) = resolved else {
                    return Err(invalid(
                        crate::i18n::text("server-extra-c62a488193fd").as_str(),
                    ));
                };
                let ns = std::str::from_utf8(ns.as_ref()).map_err(|_| {
                    invalid(crate::i18n::text("server-extra-f40b916ce7ea").as_str())
                })?;
                if namespace.is_empty() {
                    if !NAMESPACES.contains(&ns) {
                        return Err(invalid(
                            crate::i18n::text("server-extra-07201b174a4b").as_str(),
                        ));
                    }
                    namespace = ns.into();
                }
                if ns != namespace {
                    return Err(invalid(
                        crate::i18n::text("server-extra-7fb1d378b78d").as_str(),
                    ));
                }
                count += 1;
                if stack.len() >= 64 || count > 200_000 {
                    return Err(invalid(
                        crate::i18n::text("server-extra-d9e6eb8fe144").as_str(),
                    ));
                }
                let mut node = Node {
                    name: String::from_utf8(tag.local_name().as_ref().to_vec()).map_err(|_| {
                        invalid(crate::i18n::text("server-extra-0a511f089778").as_str())
                    })?,
                    ..Default::default()
                };
                for attribute in tag.attributes() {
                    let attribute = attribute.map_err(|error| invalid(error.to_string()))?;
                    let key = std::str::from_utf8(attribute.key.as_ref()).map_err(|_| {
                        invalid(crate::i18n::text("server-extra-3a31cd8a4371").as_str())
                    })?;
                    let value = attribute
                        .unescape_value()
                        .map_err(|error| invalid(error.to_string()))?;
                    node.attributes.insert(key.into(), value.into_owned());
                }
                if matches!(event, Event::Empty(_)) {
                    append(&mut stack, &mut root, node)?;
                } else {
                    stack.push(node);
                }
            }
            Event::End(_) => {
                let node = stack.pop().ok_or_else(|| {
                    invalid(crate::i18n::text("server-extra-d97016cb42d0").as_str())
                })?;
                append(&mut stack, &mut root, node)?;
            }
            Event::Text(text) => {
                let value = text
                    .xml_content()
                    .map_err(|error| invalid(error.to_string()))?;
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&value);
                } else if !value.trim().is_empty() {
                    return Err(invalid(
                        crate::i18n::text("server-extra-59a300c83420").as_str(),
                    ));
                }
            }
            Event::CData(text) => {
                let node = stack.last_mut().ok_or_else(|| {
                    invalid(crate::i18n::text("server-extra-b1ab4dec2e36").as_str())
                })?;
                node.text.push_str(
                    &text
                        .xml_content()
                        .map_err(|error| invalid(error.to_string()))?,
                );
            }
            Event::GeneralRef(reference) => {
                let node = stack.last_mut().ok_or_else(|| {
                    invalid(crate::i18n::text("server-extra-cb6b09289709").as_str())
                })?;
                if let Some(ch) = reference
                    .resolve_char_ref()
                    .map_err(|error| invalid(error.to_string()))?
                {
                    node.text.push(ch);
                } else {
                    let name = reference
                        .decode()
                        .map_err(|error| invalid(error.to_string()))?;
                    node.text.push_str(resolve_xml_entity(&name).ok_or_else(|| {
                        invalid(crate::i18n::text("server-extra-1b4cd00f9206").as_str())
                    })?);
                }
            }
            Event::DocType(_) => {
                return Err(invalid(
                    crate::i18n::text("server-extra-60e4b9e320a3").as_str(),
                ));
            }
            Event::Decl(decl) => {
                if let Some(encoding) = decl.encoding() {
                    if !encoding
                        .map_err(|error| invalid(error.to_string()))?
                        .eq_ignore_ascii_case(b"UTF-8")
                    {
                        return Err(invalid(
                            crate::i18n::text("server-extra-807ae9a35b53").as_str(),
                        ));
                    }
                }
            }
            Event::Eof => break,
            Event::Comment(_) | Event::PI(_) => {}
        }
    }
    if !stack.is_empty() {
        return Err(invalid(
            crate::i18n::text("server-extra-1744a8885cbf").as_str(),
        ));
    }
    let root =
        root.ok_or_else(|| invalid(crate::i18n::text("server-extra-00fab9544c99").as_str()))?;
    if root.name != "Document" {
        return Err(invalid(
            crate::i18n::text("server-extra-54869ae55930").as_str(),
        ));
    }
    Ok(root)
}

fn append(stack: &mut [Node], root: &mut Option<Node>, node: Node) -> Result<(), Status> {
    if let Some(parent) = stack.last_mut() {
        parent.children.push(node);
    } else if root.replace(node).is_some() {
        return Err(invalid(
            crate::i18n::text("server-extra-ac74cbe71939").as_str(),
        ));
    }
    Ok(())
}

fn amount(node: &Node, currency: &str) -> Result<Decimal, Status> {
    if node.attributes.get("Ccy").map(String::as_str) != Some(currency) {
        return Err(invalid(
            crate::i18n::text("server-extra-336bd04466be").as_str(),
        ));
    }
    let value = model::decimal(node.text.trim())?;
    if model::money(value, currency)?.is_negative() {
        return Err(invalid(
            crate::i18n::text("server-extra-72e14a84cdbb").as_str(),
        ));
    }
    Ok(value)
}

fn direction(node: &Node, amount: Decimal, currency: &str) -> Result<Decimal, Status> {
    match node.required("CdtDbtInd")? {
        "CRDT" => Ok(amount),
        "DBIT" => Ok(*model::money(amount, currency)?.negated().amount()),
        _ => Err(invalid(
            crate::i18n::text("server-extra-d06c6cb4d109").as_str(),
        )),
    }
}

fn calendar(node: &Node, path: &str) -> Result<String, Status> {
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

fn balance(statement: &Node, code: &str, currency: &str) -> Result<(Decimal, String), Status> {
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
    Ok((
        direction(balance, value, currency)?,
        calendar(balance, "Dt")?,
    ))
}

fn reference(node: &Node) -> String {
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
        .map(|text| text.text.trim())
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
    let message = root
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
                currency,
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
            let items: Vec<Option<&Node>> = if details.is_empty() {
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
                        direction(detail, value, currency)?
                    } else if model::money(entry_amount, currency)?.is_negative() {
                        *model::money(value, currency)?.negated().amount()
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
                let party = if model::money(value, currency)?.is_negative() {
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
                    .map(|text| text.text.trim())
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
                    amount: format_decimal(&value),
                    currency: currency.into(),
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
            if !model::money(
                model::sum(
                    currency,
                    normalized
                        .iter()
                        .map(|entry| model::decimal(&entry.amount))
                        .collect::<Result<Vec<_>, _>>()?,
                )?,
                currency,
            )?
            .eq(&model::money(entry_amount, currency)?)
            .map_err(Status::out_of_range)?
            {
                return Err(invalid(
                    crate::i18n::text("server-extra-42ca4c23f0dd").as_str(),
                ));
            }
            entries.extend(normalized);
            if entries.len() > 20_000 {
                return Err(invalid(
                    crate::i18n::text("server-extra-ac7167ba3bec").as_str(),
                ));
            }
        }
        let total = model::sum(
            currency,
            entries
                .iter()
                .map(|entry| model::decimal(&entry.amount))
                .collect::<Result<Vec<_>, _>>()?,
        )?;
        if !model::money(model::sum(currency, [opening, total])?, currency)?
            .eq(&model::money(closing, currency)?)
            .map_err(Status::out_of_range)?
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
                opening_balance: format_decimal(&opening),
                closing_balance: format_decimal(&closing),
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
            assert_eq!(statements[0].entries[0].amount, "12.5");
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
