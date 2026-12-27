use super::{current::Current, provider_failed};
use crate::{auth::rbac, db::DatabaseContext};
use common::iso_money::{money_from_decimal, money_to_proto, parse_decimal_exact};
use common::proto::kompress::einvoicing::{self as api, account_amount::Value};
use digital_postman::{AccountSection, ReportedAmount};
use tonic::Status;

pub(in crate::modules::einvoicing) fn amount(input: Option<ReportedAmount>, incomplete: &mut bool) -> Option<api::AccountAmount> {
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
            return Err(Status::invalid_argument("Choose an account section."));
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
    Ok(api::AccountPage {
        entries,
        incomplete,
    })
}

pub(in crate::modules::einvoicing) async fn set_threshold(
    db: &DatabaseContext,
    input: &api::SetNotifyThresholdRequest,
) -> Result<(), Status> {
    let pct = input
        .pct
        .filter(|pct| *pct <= 100)
        .ok_or_else(|| Status::invalid_argument("Enter a percentage from 0 to 100."))?;
    let current =
        Current::load(db, input.account.as_ref(), api::ProviderCapability::Credit).await?;
    let (provider, _) = current.provider(db).await?;
    provider
        .set_threshold(pct as u8)
        .await
        .map_err(|error| match error.http_status {
            400 | 422 => Status::invalid_argument(
                "The postman rejected this percentage. Check the allowed range in your account.",
            ),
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
