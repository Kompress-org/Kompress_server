use super::{current::Current, provider_failed};
use crate::{auth::rbac, db::DatabaseContext};
use common::iso_money::{money_from_decimal, money_to_proto, parse_decimal_exact};
use common::proto::kompress::einvoicing::{self as api, account_amount::Value};
use digital_postman::{AccountSection, ReportedAmount};
use tonic::Status;

fn amount(input: Option<ReportedAmount>, incomplete: &mut bool) -> Option<api::AccountAmount> {
    let input = input?;
    let value = if let Some(currency) = input.currency {
        let money = parse_decimal_exact(&input.literal)
            .ok()
            .and_then(|mut value| {
                if input.cents {
                    value.set_scale(value.scale() + 2).ok()?;
                }
                money_from_decimal(value, &currency).ok()
            });
        let Some(money) = money else {
            *incomplete = true;
            return None;
        };
        Value::Money(money_to_proto(&money))
    } else {
        *incomplete = true;
        if input.cents {
            Value::MissingCurrencyCents(input.literal)
        } else {
            Value::MissingCurrency(input.literal)
        }
    };
    Some(api::AccountAmount { value: Some(value) })
}

pub(in crate::modules::einvoicing) fn submission(value: serde_json::Value) -> Option<api::SubmissionBilling> {
    let entry = serde_json::from_value::<digital_postman::SubmissionBilling>(value).ok()?;
    let mut incomplete = false;
    Some(api::SubmissionBilling {
        plan: entry.plan,
        price: amount(entry.price, &mut incomplete),
        balance: amount(entry.balance, &mut incomplete),
        used: entry.used,
        remaining: entry.remaining,
        replayed: entry.replayed,
    })
}

pub(in crate::modules::einvoicing) async fn page(
    db: &DatabaseContext,
    role: &str,
    input: &api::GetAccountPageRequest,
) -> Result<api::AccountPage, Status> {
    let section = match input.section() {
        api::AccountSection::Notifications => AccountSection::Notifications,
        api::AccountSection::Credit => AccountSection::Credit,
        api::AccountSection::Monthly => AccountSection::Monthly,
        api::AccountSection::Movements => AccountSection::Movements,
        api::AccountSection::Unspecified => {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-section"));
        }
    };
    let capability = match section {
        AccountSection::Notifications => api::ProviderCapability::Notifications,
        _ => api::ProviderCapability::Credit,
    };
    let current = Current::load(db, input.account.as_ref(), capability).await?;
    if !rbac::may_manage_area(role, rbac::area::TABLE)? {
        current.authorize_reader(db, role).await?;
    }
    let page = if section == AccountSection::Credit {
        current.credit(db).await?
    } else {
        let (provider, _) = current.provider(db).await?;
        provider.account_page(section).await.map_err(provider_failed)?
    };
    let mut incomplete = page.incomplete;
    let entries = page
        .entries
        .into_iter()
        .map(|row| api::AccountEntry {
            at: row.at.map(|at| at.to_string()),
            title: row.title,
            message: row.message,
            state: row.state,
            price: amount(row.price, &mut incomplete),
            balance: amount(row.balance, &mut incomplete),
            amount: amount(row.amount, &mut incomplete),
            threshold: row.threshold.map(u32::from),
            month: row.month,
            count: row.count,
            sent: row.sent,
            received: row.received,
            remaining: row.remaining,
            used: row.used,
            low_credit: row.low_credit,
            exhausted: row.exhausted,
        })
        .collect();
    if incomplete {
        tracing::warn!(fields=?page.fields, "Partial postman account answer");
    }
    let mut result = api::AccountPage { entries, incomplete, has_more: page.has_more, ..Default::default() };
    if section == AccountSection::Credit {
        let last = sqlx::query_as::<_, (serde_json::Value, jiff_sqlx::Timestamp)>(
            "SELECT route->'billing', created_at FROM einvoicing_deliveries
             WHERE schema_id = $1 AND channel_id = $2 AND route->'billing'->>'balance' IS NOT NULL
               AND route->'billing'->>'replayed' = 'false'
             ORDER BY id DESC LIMIT 1",
        ).bind(current.schema).bind(current.channel.id).fetch_optional(db.pool()).await
            .map_err(crate::error::database)?;
        if let Some((value, at)) = last && let Some(billing) = submission(value) {
            result.last_submission_balance = billing.balance;
            result.last_submitted_at = Some(at.to_jiff().to_string());
        }
    }
    Ok(result)
}

pub(in crate::modules::einvoicing) async fn set_threshold(
    db: &DatabaseContext,
    input: &api::SetNotifyThresholdRequest,
) -> Result<(), Status> {
    let pct = input
        .pct
        .filter(|pct| *pct <= 100)
        .ok_or_else(|| crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-postman-percentage", &[("min", "0".into()), ("max", "100".into())],
        ))?;
    let current =
        Current::load(db, input.account.as_ref(), api::ProviderCapability::Credit).await?;
    let (provider, _) = current.provider(db).await?;
    provider
        .set_threshold(pct as u8)
        .await
        .map_err(|error| match error.http_status {
            400 | 422 => crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-percentage-rejected"),
            _ => provider_failed(error),
        })
}

#[test]
fn currencyless_tokens_stay_verbatim_and_cents_use_iso_money() {
    let mut partial = false;
    let reported = |literal: &str, currency: Option<&str>, cents| {
        Some(ReportedAmount {
            literal: literal.to_owned(),
            currency: currency.map(str::to_owned),
            cents,
        })
    };
    let value = amount(reported("10.5000", None, false), &mut partial).unwrap();
    assert_eq!(value.value, Some(Value::MissingCurrency("10.5000".into())));
    assert!(partial);
    let Some(Value::Money(value)) = amount(reported("1050", Some("EUR"), true), &mut partial)
        .unwrap()
        .value
    else {
        panic!()
    };
    assert_eq!(value.amount, "10.50");
    assert_eq!(value.currency, "EUR");
}
