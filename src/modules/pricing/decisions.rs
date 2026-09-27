use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::column_types::money::{IsoMoney, money_from_strings};
use crate::column_types::stored_money;
use crate::currency_conversion::{self, ConversionContext, ConversionTarget, RecordReference};

use super::binding::Binding;
use super::evaluation::{ConversionEvidence, InputEvidence, InputState, QuoteEvidence};
use super::model::{Acceptance, PriceOrigin, PriceSelection};
use super::options::{PriceChoice, SaveOptions};
use super::{configuration, engine, evaluation, records};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConversionReference {
    pub table_id: i64,
    pub row_id: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DecisionEvidence {
    pub quote: QuoteEvidence,
    pub previous_decision_id: Option<i64>,
    pub conversion: Option<ConversionReference>,
}

struct PreviousDecision {
    id: i64,
    evidence: DecisionEvidence,
    accepted: IsoMoney,
}

async fn previous(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    row_id: i64,
    price_column: i64,
) -> Result<Option<PreviousDecision>, Status> {
    let row = sqlx::query(
        "SELECT decision.id, decision.accepted_amount, decision.currency, decision.evidence
         FROM pricing_decisions decision
         JOIN pricing_bindings binding ON binding.id = decision.binding_id AND binding.schema_id = decision.schema_id
         WHERE decision.schema_id = $1 AND decision.sale_table_id = $2 AND decision.sale_row_id = $3
           AND binding.price_column_id = $4
         ORDER BY decision.sale_revision DESC, decision.id DESC LIMIT 1",
    ).bind(schema).bind(table).bind(row_id).bind(price_column)
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    row.map(|row| {
        let json = row
            .try_get::<serde_json::Value, _>("evidence")
            .map_err(crate::error::internal)?;
        let evidence: DecisionEvidence = serde_json::from_value(json)
            .map_err(|_| Status::data_loss("Saved pricing evidence is invalid"))?;
        if evidence.quote.version != 1 {
            return Err(Status::data_loss(
                "Saved pricing evidence version is unsupported",
            ));
        }
        let currency: String = row.try_get("currency").map_err(crate::error::internal)?;
        if evidence.quote.input.currency != currency {
            return Err(Status::data_loss(
                "Saved pricing evidence currency is inconsistent",
            ));
        }
        Ok(PreviousDecision {
            id: row.try_get("id").map_err(crate::error::internal)?,
            accepted: stored_money::read_money(&row, "accepted_amount", &currency)?,
            evidence,
        })
    })
    .transpose()
}

pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, SaveOptions>,
) -> Result<(), Status> {
    if context.mutation == RowMutation::Delete {
        return Ok(());
    }
    if let Some(options) = context.options {
        options.validate()?;
    }
    let schema = context.table.schema_id;
    let table = context.table.table_definition_id;
    let binding_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM pricing_bindings WHERE schema_id = $1 AND sale_table_id = $2 AND enabled = TRUE AND deleted = FALSE ORDER BY id",
    ).bind(schema).bind(table).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(options) = context.options {
        if options
            .choices
            .iter()
            .any(|choice| !binding_ids.contains(&choice.binding_id))
        {
            return Err(Status::failed_precondition(
                "A pricing choice no longer belongs to an enabled binding on this table; refresh pricing",
            ));
        }
    }
    if binding_ids.is_empty() {
        return Ok(());
    }
    configuration::lock(tx, schema).await?;
    if phase == RowPhase::BeforeWrite {
        return Ok(());
    }
    let record_id = context
        .record_id
        .ok_or_else(|| Status::internal("Saved sale identity is missing"))?;
    let saved = records::read(&mut **tx, table, record_id, None).await?;
    for binding_id in binding_ids {
        let binding = Binding::load(&mut **tx, schema, binding_id).await?;
        let choice = context.options.and_then(|options| {
            options
                .choices
                .iter()
                .find(|choice| choice.binding_id == binding_id)
        });
        let previous = previous(tx, schema, table, record_id, binding.price.id).await?;
        let amount = saved
            .get(&binding.price.physical)
            .map(String::as_str)
            .unwrap_or_default();
        if amount.is_empty() {
            if previous.is_some() || choice.is_some() {
                return Err(Status::failed_precondition(
                    "An accepted price cannot be cleared; enter and accept a price",
                ));
            }
            continue;
        }
        let input = match evaluation::input(&mut **tx, &binding, &saved).await? {
            InputState::Ready(input) => input,
            InputState::Incomplete { .. } => {
                return Err(Status::failed_precondition(
                    "Complete the item, quantity and pricing date before accepting a price",
                ));
            }
        };
        let currency = binding
            .price
            .currency
            .as_deref()
            .ok_or_else(|| Status::failed_precondition("Sale price currency is missing"))?;
        let money = money_from_strings(currency.to_owned(), amount.to_owned())
            .map_err(Status::invalid_argument)?;
        if let Some(previous) = &previous {
            let same_inputs =
                previous.evidence.quote.input == InputEvidence::capture(input, currency);
            if choice.is_none() && same_inputs && previous.accepted == money {
                continue;
            }
            if choice.is_none() && !same_inputs {
                return Err(Status::failed_precondition(
                    "Pricing inputs changed; explicitly keep the agreed price or accept a new price",
                ));
            }
        }
        let quote = evaluation::quote(
            tx,
            schema,
            context.table.profile_name,
            &binding,
            input,
            choice.and_then(|choice| choice.conversion_options.clone()),
        )
        .await?;
        let suggestion = match quote.selection {
            PriceSelection::Matched(selected) => Some(selected.unit_price),
            PriceSelection::NoMatch => None,
        };
        if let Some(fingerprint) = choice.and_then(|choice| choice.choice.expected_fingerprint()) {
            if fingerprint != quote.evidence.fingerprint()? {
                return Err(Status::aborted("Pricing changed since the suggestion was shown; refresh and review the price"));
            }
        }
        let acceptance = match choice.map(|choice| &choice.choice) {
            Some(PriceChoice::Suggestion { .. }) => Acceptance::Suggested,
            Some(PriceChoice::Manual { reason, .. }) => Acceptance::Manual {
                unit_price: money,
                reason,
            },
            Some(PriceChoice::Keep { reason, .. }) => {
                let previous = previous.as_ref().ok_or_else(|| {
                    Status::failed_precondition("There is no previously accepted price to keep")
                })?;
                if previous.accepted != money {
                    return Err(Status::failed_precondition(
                        "Keep agreed price requires the saved amount and currency; accept a manual price to change it",
                    ));
                }
                Acceptance::Retain {
                    unit_price: money,
                    reason,
                }
            }
            None => Acceptance::Manual {
                unit_price: money,
                reason: "",
            },
        };
        let accepted = engine::accept(binding.policy, suggestion, acceptance, currency)?;
        if accepted.unit_price != money {
            return Err(Status::failed_precondition(
                "The saved unit price differs from the accepted suggestion; refresh pricing",
            ));
        }
        let actor = context.actor_id.ok_or_else(|| {
            Status::unauthenticated("Accepting a price requires an authenticated actor")
        })?;
        let conversion = if let Some(request) = &quote.conversion_request {
            let target = if accepted.origin == PriceOrigin::Rule {
                ConversionTarget::Record(RecordReference {
                    table_definition_id: table,
                    record_id,
                    row_revision: context.revision,
                    column_physical_name: binding.price.physical.clone(),
                })
            } else {
                ConversionTarget::Operation {
                    name: "pricing_suggestion".to_owned(),
                    reference: format!("{table}/{record_id}/{}/{binding_id}", context.revision),
                }
            };
            let receipt = currency_conversion::convert(
                tx,
                request,
                ConversionContext {
                    actor,
                    target,
                },
            )
            .await?;
            if Some(receipt.conversion.converted) != suggestion
                || quote.evidence.conversion.as_ref()
                    != Some(&ConversionEvidence::capture(&receipt.conversion))
            {
                return Err(Status::aborted(
                    "Currency conversion changed during price acceptance; refresh pricing",
                ));
            }
            Some(ConversionReference {
                table_id: receipt.table_definition_id,
                row_id: receipt.evidence_id,
            })
        } else {
            None
        };
        let list_revision = quote
            .evidence
            .rule
            .as_ref()
            .map(|rule| rule.list_revision_id);
        let evidence = DecisionEvidence {
            quote: quote.evidence,
            previous_decision_id: previous.as_ref().map(|previous| previous.id),
            conversion,
        };
        sqlx::query(
            "INSERT INTO pricing_decisions
                 (schema_id, binding_id, sale_table_id, sale_row_id, sale_revision, list_revision_id,
                  origin, suggested_amount, accepted_amount, currency, reason, evidence, selected_by)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
        ).bind(schema).bind(binding_id).bind(table).bind(record_id).bind(context.revision).bind(list_revision)
            .bind(accepted.origin.as_str()).bind(suggestion.map(|money| *money.amount())).bind(*money.amount())
            .bind(currency).bind(accepted.reason).bind(serde_json::to_value(&evidence).map_err(crate::error::internal)?).bind(actor)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}
