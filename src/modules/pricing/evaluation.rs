use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::{
    MoneyCalculation, parse_decimal_exact, require_iso_currency_code,
};
use crate::currency_conversion::{
    self, ConversionPurpose, ConversionRequest, ConversionResult, CurrencyConversionOptions,
};

use super::assignments::AssignmentSource;
use super::binding::Binding;
use super::model::{
    ManualPricePolicy, MissingPricePolicy, PriceSelection, PricingInput, RecordIdentity,
    SelectionStrategy,
};
use super::{configuration, engine, identity, records, revisions};

#[derive(Clone, Debug)]
pub(super) enum InputState {
    Incomplete { column_ids: Vec<i64> },
    Ready(PricingInput),
}

pub(super) async fn input(
    connection: &mut PgConnection,
    binding: &Binding,
    row: &PhysicalRow<String>,
) -> Result<InputState, Status> {
    let item = row
        .get(&binding.item.physical)
        .map(String::as_str)
        .unwrap_or_default();
    let quantity = row
        .get(&binding.quantity.physical)
        .map(String::as_str)
        .unwrap_or_default();
    let date = binding.date.value(&mut *connection, row).await?;
    let mut missing = Vec::new();
    for (value, id) in [
        (item, binding.item.id),
        (quantity, binding.quantity.id),
        (date.as_str(), binding.date.column.id),
    ] {
        if value.is_empty() {
            missing.push(id);
        }
    }
    if !missing.is_empty() {
        return Ok(InputState::Incomplete {
            column_ids: missing,
        });
    }
    let customer = match &binding.customer {
        None => None,
        Some(path) => {
            let value = path.value(&mut *connection, row).await?;
            if value.is_empty() {
                None
            } else {
                let id = value.parse::<i64>().map_err(|_| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-1e19df00d76e")
                })?;
                Some(
                    identity::canonical(
                        &mut *connection,
                        RecordIdentity::new(path.column.require_link()?, id)?,
                    )
                    .await?,
                )
            }
        }
    };
    let input = PricingInput {
        item: RecordIdentity::new(
            binding.item.require_link()?,
            records::id(row, &binding.item.physical)?,
        )?,
        customer,
        quantity: parse_decimal_exact(quantity).map_err(Status::invalid_argument)?,
        date: crate::column_types::temporal::parse_civil_date(&date, "Date").map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-6aa993e1ae40")
        })?,
    };
    input.validate()?;
    Ok(InputState::Ready(input))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InputEvidence {
    pub item: RecordIdentity,
    pub customer: Option<RecordIdentity>,
    pub quantity: String,
    pub date: String,
    pub currency: String,
}

impl InputEvidence {
    pub(super) fn capture(input: PricingInput, currency: &str) -> Self {
        Self {
            item: input.item,
            customer: input.customer,
            quantity: input.quantity.normalize().to_string(),
            date: input.date.to_string(),
            currency: currency.to_owned(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PolicyEvidence {
    pub id: i64,
    pub version: i64,
    pub selection: SelectionStrategy,
    pub missing: MissingPricePolicy,
    pub manual: ManualPricePolicy,
    pub require_manual_reason: bool,
    #[serde(with = "common::money::rounding_serde")]
    pub rounding: common::money::MoneyRounding,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RuleEvidence {
    pub list_id: i64,
    pub list_revision_id: i64,
    pub list_revision: i64,
    pub list_name: String,
    pub fingerprint: String,
    pub entry_table_id: i64,
    pub entry_id: i64,
    pub customer_specific: bool,
    pub minimum_quantity: String,
    pub original_amount: String,
    pub original_currency: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConversionEvidence {
    pub module_id: String,
    pub source_id: String,
    pub method: String,
    pub context: String,
    pub rate_date: Option<String>,
    pub target_units: Option<String>,
    pub source_units: Option<String>,
    pub reason: String,
    pub provider_evidence: serde_json::Value,
}

impl ConversionEvidence {
    pub(super) fn capture(result: &ConversionResult) -> Self {
        let details = &result.details;
        Self {
            module_id: result.module_id.to_owned(),
            source_id: details.source_id.clone(),
            method: details.method.clone(),
            context: details.context.clone(),
            rate_date: details.rate_date.map(|date| date.to_string()),
            target_units: details
                .target_units
                .map(|amount| amount.normalize().to_string()),
            source_units: details
                .source_units
                .map(|amount| amount.normalize().to_string()),
            reason: details.reason.clone(),
            provider_evidence: details.evidence.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct QuoteEvidence {
    pub version: u32,
    pub binding_id: i64,
    pub binding_revision: i64,
    pub source_id: i64,
    pub input: InputEvidence,
    pub policy: PolicyEvidence,
    pub selected_list_id: Option<i64>,
    pub rule: Option<RuleEvidence>,
    pub conversion: Option<ConversionEvidence>,
    pub suggested_amount: Option<String>,
}

impl QuoteEvidence {
    pub(super) fn fingerprint(&self) -> Result<String, Status> {
        let encoded = serde_json::to_vec(self).map_err(crate::error::internal)?;
        Ok(format!("{:x}", Sha256::digest(encoded)))
    }
}

#[derive(Clone, Debug)]
pub(super) struct Quote {
    pub selection: PriceSelection,
    pub evidence: QuoteEvidence,
    pub conversion_request: Option<ConversionRequest>,
}

pub(super) async fn quote(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    binding: &Binding,
    input: PricingInput,
    conversion_options: Option<CurrencyConversionOptions>,
) -> Result<Quote, Status> {
    input.validate()?;
    configuration::lock(tx, schema_id).await?;
    let current: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pricing_bindings WHERE schema_id = $1 AND id = $2 AND row_revision = $3 AND deleted = FALSE AND enabled = TRUE)")
        .bind(schema_id).bind(binding.id).bind(binding.revision).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !current {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-f6d18d76ea2a",
        ));
    }
    let assignments = match AssignmentSource::load(&mut **tx, schema_id, &binding.source).await? {
        Some(source) => source.read(&mut **tx, schema_id, binding.source.id).await?,
        None => Vec::new(),
    };
    let list_id = engine::select_list(
        &assignments,
        input.customer,
        input.date,
        binding.default_list,
    )?;
    let revision = match list_id {
        Some(id) => revisions::effective(&mut **tx, schema_id, id, input.date).await?,
        None => None,
    };
    let mut selection = match &revision {
        Some(revision) => engine::select(&revision.prices, input, binding.policy.selection)?,
        None => PriceSelection::NoMatch,
    };
    let currency = binding.price.currency.as_deref().ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-391b57fd0f11")
    })?;
    let target_currency = require_iso_currency_code(currency).map_err(Status::invalid_argument)?;
    let mut evidence = QuoteEvidence {
        version: 1,
        binding_id: binding.id,
        binding_revision: binding.revision,
        source_id: binding.source.id,
        input: InputEvidence::capture(input, currency),
        policy: PolicyEvidence {
            id: binding.policy_id,
            version: binding.policy_version,
            selection: binding.policy.selection,
            missing: binding.policy.missing,
            manual: binding.policy.manual,
            require_manual_reason: binding.policy.require_manual_reason,
            rounding: binding.policy.rounding,
        },
        selected_list_id: list_id,
        rule: None,
        conversion: None,
        suggested_amount: None,
    };
    let mut conversion_request = None;
    if let PriceSelection::Matched(ref mut selected) = selection {
        let revision = revision
            .as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-7e0f1424deff"))?;
        evidence.rule = Some(RuleEvidence {
            list_id: selected.list_id,
            list_revision_id: revision.id,
            list_revision: selected.list_revision,
            list_name: revision.list_name.clone(),
            fingerprint: revision.fingerprint.clone(),
            entry_table_id: binding.source.table_id,
            entry_id: selected.entry_id,
            customer_specific: selected.customer_specific,
            minimum_quantity: selected.minimum_quantity.normalize().to_string(),
            original_amount: selected.unit_price.amount().normalize().to_string(),
            original_currency: selected.unit_price.currency().iso_alpha_code.to_owned(),
        });
        if selected.unit_price.currency() == target_currency {
            if conversion_options.is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-aa85469fa2eb",
                ));
            }
            selected.unit_price = MoneyCalculation::from(selected.unit_price)
                .finish(binding.policy.rounding)
                .map_err(Status::invalid_argument)?;
        } else {
            let request = ConversionRequest {
                profile_name: profile_name.to_owned(),
                original: selected.unit_price,
                target_currency,
                basis_date: input.date,
                rounding: binding.policy.rounding,
                purpose: ConversionPurpose::Posting,
                options: conversion_options,
            };
            let result = currency_conversion::preview(tx, &request).await?;
            evidence.conversion = Some(ConversionEvidence::capture(&result));
            selected.unit_price = result.converted;
            conversion_request = Some(request);
        }
        evidence.suggested_amount = Some(selected.unit_price.amount().normalize().to_string());
    } else if conversion_options.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-64f2c0bec1d4",
        ));
    }
    Ok(Quote {
        selection,
        evidence,
        conversion_request,
    })
}
