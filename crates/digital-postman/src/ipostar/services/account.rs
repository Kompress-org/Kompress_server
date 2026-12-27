//! The company guide names the resources but gives no row schemas. Project
//! only known concepts, preserving number tokens until currency is established.
use crate::{Failure, Provider};
use jiff::Timestamp;
use serde_json::{Value, value::RawValue};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccountSection {
    Credit,
    Movements,
    Monthly,
    Notifications,
}

#[derive(Debug)]
pub struct AccountPage {
    pub entries: Vec<AccountEntry>,
    pub has_more: bool,
    pub incomplete: bool,
    pub fields: BTreeSet<String>,
}

#[derive(Debug, Default)]
pub struct AccountEntry {
    pub at: Option<Timestamp>,
    pub title: Option<String>,
    pub message: Option<String>,
    pub state: Option<String>,
    pub price: Option<ReportedAmount>,
    pub balance: Option<ReportedAmount>,
    pub amount: Option<ReportedAmount>,
    pub threshold: Option<u8>,
    pub month: Option<String>,
    pub count: Option<u64>,
    pub sent: Option<u64>,
    pub received: Option<u64>,
    pub remaining: Option<u64>,
    pub used: Option<u64>,
    pub low_credit: Option<bool>,
    pub exhausted: Option<bool>,
}

/// Uninterpreted provider input. Never calculate with a currencyless token.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct ReportedAmount {
    pub literal: String,
    pub currency: Option<String>,
    pub cents: bool,
}

type Row = BTreeMap<String, Box<RawValue>>;

impl Provider<'_> {
    /// Validate the identity and read billing from the same answer.
    pub async fn credit_profile(&self, participant: &str) -> Result<(crate::Test, AccountPage), Failure> {
        let provider = self.native()?;
        let body = provider.get(&["account"]).await?;
        let profile = provider.read_profile(Some(participant), &body).await?;
        let mut page = decode(AccountSection::Credit, &body);
        page.fields.retain(|name| !name.contains(provider.api_key));
        Ok((profile, page))
    }

    pub async fn account_page(&self, section: AccountSection) -> Result<AccountPage, Failure> {
        let path: &[&str] = match section {
            AccountSection::Credit => &["account"],
            AccountSection::Movements => &["credit", "transactions"],
            AccountSection::Monthly => &["stats"],
            AccountSection::Notifications => &["notifications"],
        };
        let provider = self.native()?;
        let body = provider.get(path).await?;
        let mut page = decode(section, &body);
        page.fields.retain(|name| !name.contains(provider.api_key));
        Ok(page)
    }
}

pub(in crate::ipostar) fn shape(value: &Value, fields: &mut BTreeSet<String>, depth: usize) {
    if depth > 4 || fields.len() >= 80 {
        return;
    }
    match value {
        Value::Array(rows) => {
            for row in rows.iter().take(5) {
                shape(row, fields, depth + 1)
            }
        }
        Value::Object(row) => {
            for (name, value) in row.iter().take(80) {
                if name.len() > 64
                    || !name.bytes().all(|c| c.is_ascii_alphabetic() || c == b'_')
                    || name.starts_with("ipk_")
                    || name.starts_with("agk_")
                {
                    continue;
                }
                let kind = match value {
                    Value::Null => "null",
                    Value::Bool(_) => "boolean",
                    Value::Number(_) => "number",
                    Value::String(_) => "string",
                    Value::Array(_) => "array",
                    Value::Object(_) => "object",
                };
                fields.insert(format!("{name}: {kind}"));
                shape(value, fields, depth + 1);
            }
        }
        _ => (),
    }
}

fn decode(section: AccountSection, body: &str) -> AccountPage {
    use AccountSection::*;
    let mut page = AccountPage {
        entries: vec![],
        has_more: false,
        incomplete: false,
        fields: BTreeSet::new(),
    };
    let value = serde_json::from_str::<Value>(body).unwrap_or_default();
    shape(&value, &mut page.fields, 0);
    let list = match section {
        Credit => "account",
        Movements => "transactions",
        Monthly => "months",
        Notifications => "notifications",
    };
    let outer = serde_json::from_str::<Row>(body).ok();
    let inner = outer
        .as_ref()
        .and_then(|row| row.get(list).or_else(|| row.get("items")));
    if inner.is_some() && section != Credit {
        // A final page can still have a checkpoint. Only use the cursor as
        // a hint when the provider did not explicitly say whether more exist.
        let more = value.get("hasMore");
        let cursor = value.get("nextCursor");
        page.incomplete |= more.is_some_and(|v| !v.is_boolean())
            || cursor.is_some_and(|v| !v.is_null() && !v.is_string());
        page.has_more = more.and_then(Value::as_bool).unwrap_or_else(|| {
            cursor.and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty())
        });
    }
    let envelope_currency = outer.as_ref().and_then(|row| row.get("currency"))
        .and_then(|v| serde_json::from_str::<String>(v.get()).ok());
    let payload = inner.map_or(body, |v| v.get());
    let rows = serde_json::from_str::<Vec<Box<RawValue>>>(payload).unwrap_or_else(|_| {
        if matches!(section, Credit | Monthly) {
            serde_json::from_str::<Box<RawValue>>(payload)
                .into_iter()
                .collect()
        } else {
            page.incomplete = true;
            vec![]
        }
    });
    if rows.is_empty() && matches!(section, Credit | Monthly) {
        page.incomplete = true
    }
    for raw in rows {
        let Ok(row) = serde_json::from_str::<Row>(raw.get()) else {
            page.incomplete = true;
            continue;
        };
        let mut entry = AccountEntry::default();
        let mut currency = envelope_currency.clone();
        let mut numbers = Vec::new();
        for (key, raw) in &row {
            let input = raw.get();
            let text = || {
                serde_json::from_str::<String>(input)
                    .ok()
                    .filter(|s| !s.contains('\0') && !s.trim().is_empty())
            };
            let name = key.replace('_', "").to_ascii_lowercase();
            if input == "null" {
                page.incomplete = true;
                continue;
            }
            let read = match name.as_str() {
                "currency" => {
                    currency = text();
                    currency.is_some()
                }
                "state" | "accountstate" | "status" => {
                    entry.state = text();
                    entry.state.is_some()
                }
                "title" | "subject" | "type" => {
                    entry.title = text();
                    entry.title.is_some()
                }
                "message" | "description" | "body" | "note" => {
                    entry.message = text();
                    entry.message.is_some()
                }
                "at" | "createdat" | "timestamp" | "sentat" => {
                    entry.at = text().and_then(|s| s.parse().ok());
                    entry.at.is_some()
                }
                "pct" | "notifythresholdpct" | "notifythreshold" => {
                    entry.threshold = input.parse::<u8>().ok().filter(|n| *n <= 100);
                    entry.threshold.is_some()
                }
                "lowcredit" => {
                    entry.low_credit = input.parse().ok();
                    entry.low_credit.is_some()
                }
                "creditexhausted" => {
                    entry.exhausted = input.parse().ok();
                    entry.exhausted.is_some()
                }
                "month" => {
                    entry.month = text();
                    entry.month.is_some()
                }
                "count" => {
                    entry.count = input.parse().ok();
                    entry.count.is_some()
                }
                "sent" | "sentcount" => {
                    entry.sent = input.parse().ok();
                    entry.sent.is_some()
                }
                "received" | "receivedcount" => {
                    entry.received = input.parse().ok();
                    entry.received.is_some()
                }
                "remaining" | "remainingthismonth" => {
                    entry.remaining = input.parse().ok();
                    entry.remaining.is_some()
                }
                "used" | "usedthismonth" => {
                    entry.used = input.parse().ok();
                    entry.used.is_some()
                }
                "balance"
                | "balancecents"
                | "credit"
                | "creditcents"
                | "amount"
                | "amountcents"
                | "price"
                | "pricecents"
                | "priceperdocument"
                | "priceperdocumentcents"
                | "consumption"
                | "consumptioncents" => {
                    let literal = text().unwrap_or_else(|| input.to_owned());
                    if literal.len() <= 128 && literal.parse::<serde_json::Number>().is_ok() {
                        numbers.push((name, literal));
                        true
                    } else {
                        false
                    }
                }
                "name" | "peppolid" => text().is_some(),
                "ico" | "dic" | "id" => text().is_some() || input.parse::<u64>().is_ok(),
                "sandbox" => input.parse::<bool>().is_ok(),
                _ => false,
            };
            page.incomplete |= !read;
        }
        for (name, literal) in numbers {
            let amount = Some(ReportedAmount {
                literal,
                currency: currency.clone(),
                cents: name.ends_with("cents"),
            });
            if name.starts_with("price") {
                entry.price = amount
            } else if name.starts_with("balance") || name.starts_with("credit") {
                entry.balance = amount
            } else {
                entry.amount = amount
            }
        }
        page.incomplete |= match section {
            Credit => {
                entry.price.is_none()
                    || entry.state.is_none()
                    || entry.balance.is_none()
                    || entry.threshold.is_none()
            }
            Movements => entry.amount.is_none() || entry.at.is_none(),
            Monthly => {
                entry.count.is_none()
                    && entry.used.is_none()
                    && entry.sent.is_none()
                    && entry.received.is_none()
            }
            Notifications => entry.at.is_none() || entry.message.is_none(),
        };
        page.entries.push(entry);
    }
    page.entries.sort_by_key(|row| std::cmp::Reverse(row.at));
    page
}

/// Only keep recognized billing facts. The submission answer can carry
/// account data, including an opaque plan label, but never a raw response.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SubmissionBilling {
    pub plan: Option<String>,
    pub price: Option<ReportedAmount>,
    pub balance: Option<ReportedAmount>,
    pub used: Option<u64>,
    pub remaining: Option<u64>,
    pub replayed: bool,
}

pub(crate) fn submission_billing(body: &str, replayed: bool) -> Option<SubmissionBilling> {
    let mut fields = serde_json::from_str::<Row>(body).ok()?;
    let billing = fields.remove("billing");
    let label = |raw: &Box<RawValue>| {
        serde_json::from_str::<String>(raw.get()).ok()
            .filter(|text| !text.trim().is_empty() && text.len() <= 256 && !text.contains('\0'))
    };
    let mut plan = billing.as_ref().and_then(label);
    if let Some(raw) = billing && let Ok(details) = serde_json::from_str::<Row>(raw.get()) {
        for (name, value) in details {
            fields.entry(name).or_insert(value);
        }
    }
    plan = plan.or_else(|| fields.get("plan").and_then(label));
    // Keep number tokens exactly as written, even when currency is absent.
    fields.remove("items");
    fields.remove("account");
    let input = serde_json::to_string(&fields).ok()?;
    let entry = decode(AccountSection::Credit, &input).entries.pop()?;
    let price = entry.price;
    if !replayed && plan.is_none() && price.is_none() && entry.balance.is_none()
        && entry.used.is_none() && entry.remaining.is_none()
    {
        return None;
    }
    Some(SubmissionBilling {
        plan, price, balance: entry.balance, used: entry.used, remaining: entry.remaining, replayed,
    })
}
