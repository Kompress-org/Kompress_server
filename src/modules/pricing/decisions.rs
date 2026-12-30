use serde::{Deserialize, Serialize};
use sqlx::{Decode, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::repo::columns::by_id;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::typed_column::{LinkColumn, MoneyColumn, ResolvedTable};
use crate::table_definition::models::companion_role;
use crate::column_types::money::{IsoMoney, money_from_decimal, money_from_strings};
use crate::column_types::stored_decimal::StoredDecimal;
use crate::currency_conversion::{self, ConversionContext, ConversionTarget, RecordReference};

use super::binding::Binding;
use super::evaluation::{ConversionEvidence, InputEvidence, InputState, QuoteEvidence};
use super::model::{Acceptance, PriceOrigin, PriceSelection};
use super::options::{PriceChoice, SaveOptions};
use super::{configuration, engine, evaluation, records};

#[derive(Debug)]
pub(super) struct StoredDecisionAmount(Result<StoredDecimal, sqlx::error::BoxDynError>);

impl Decode<'_, Postgres> for StoredDecisionAmount {
    fn decode(value: sqlx::postgres::PgValueRef<'_>) -> Result<Self, sqlx::error::BoxDynError> {
        Ok(Self(StoredDecimal::decode(value)))
    }
}

impl StoredDecisionAmount {
    pub(super) fn money(self, currency: &str) -> Result<IsoMoney, Status> {
        let amount = self.0.map_err(|source| {
            let error = sqlx::Error::ColumnDecode {
                index: format!("{:?}", "accepted_amount"),
                source,
            };
            crate::error::internal(format!("Failed to read stored money: {error}"))
        })?;
        money_from_decimal(amount.0, currency).map_err(crate::error::internal)
    }
}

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
    let row = sqlx::query!(
        r#"SELECT decision.id, decision.accepted_amount AS "accepted_amount: StoredDecisionAmount",
                decision.currency, decision.evidence
         FROM price_choices decision
         JOIN price_links binding ON binding.id = decision.binding_id AND binding.schema_id = decision.schema_id
         WHERE decision.schema_id = $1 AND decision.sale_table_id = $2 AND decision.sale_row_id = $3
           AND binding.price_column_id = $4
         ORDER BY decision.sale_revision DESC, decision.id DESC LIMIT 1"#, schema, table, row_id, price_column,
    )
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    row.map(|row| {
        let json = row.evidence;
        let evidence: DecisionEvidence = serde_json::from_value(json)
            .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-b49476265562"))?;
        if evidence.quote.version != 1 {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-d0924fe202d6",
            ));
        }
        let currency: String = row.currency;
        if evidence.quote.input.currency != currency {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-2588fddff0c5",
            ));
        }
        Ok(PreviousDecision {
            id: row.id,
            accepted: row.accepted_amount.money(&currency)?,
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
    let binding_ids: Vec<i64> = sqlx::query_scalar!(
        "SELECT id FROM price_links WHERE schema_id = $1 AND sale_table_id = $2 AND enabled = TRUE AND deleted = FALSE ORDER BY id", schema, table,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(options) = context.options {
        if options
            .choices
            .iter()
            .any(|choice| !binding_ids.contains(&choice.binding_id))
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-11758ffa86f4",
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
        .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-07980e0c0375"))?;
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
            .get(binding.price.handle.physical())
            .map(String::as_str)
            .unwrap_or_default();
        if amount.is_empty() {
            if previous.is_some() || choice.is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-86aeb982c87e",
                ));
            }
            continue;
        }
        let input = match evaluation::input(&mut **tx, &binding, &saved, &[]).await? {
            InputState::Ready(input) => input,
            InputState::Incomplete { .. } => {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-28d129fb2cb9",
                ));
            }
        };
        let currency = binding.currency()?.iso_alpha_code;
        let money = money_from_strings(currency, amount)
            .map_err(Status::invalid_argument)?;
        if let Some(previous) = &previous {
            let same_inputs =
                previous.evidence.quote.input == InputEvidence::capture(input, currency);
            if choice.is_none() && same_inputs && previous.accepted == money {
                continue;
            }
            if choice.is_none() && !same_inputs {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b592d73d902c",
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
                return Err(crate::modules::stale_change(crate::i18n::status(
                    tonic::Code::Aborted, "server-634b8702f1ed",
                )));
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
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-1f278524106d")
                })?;
                if previous.accepted != money {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-8de92751448a",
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-ed72d73c23a3",
            ));
        }
        let actor = context.actor_id.ok_or_else(|| {
            crate::i18n::status(tonic::Code::Unauthenticated, "server-c50c4a302dbe")
        })?;
        let conversion = if let Some(request) = &quote.conversion_request {
            let target = if accepted.origin == PriceOrigin::Rule {
                ConversionTarget::Record(RecordReference {
                    table_definition_id: table,
                    record_id,
                    row_revision: context.revision,
                    column_physical_name: binding.price.handle.physical().to_owned(),
                })
            } else {
                ConversionTarget::Operation {
                    name: "pricing_suggestion".to_owned(),
                    reference: format!("{table}/{record_id}/{}/{binding_id}", context.revision),
                }
            };
            let receipt =
                currency_conversion::convert(tx, request, ConversionContext { actor, target })
                    .await?;
            if Some(receipt.conversion.converted) != suggestion
                || quote.evidence.conversion.as_ref()
                    != Some(&ConversionEvidence::capture(&receipt.conversion))
            {
                return Err(crate::modules::stale_change(crate::i18n::status(
                    tonic::Code::Aborted, "server-c2b4a9356574",
                )));
            }
            Some(ConversionReference {
                table_id: receipt.table_definition_id,
                row_id: receipt.evidence_id,
            })
        } else {
            None
        };
        if accepted.origin != PriceOrigin::Retained {
            let evidence_id = if accepted.origin == PriceOrigin::Rule {
                conversion.as_ref().map(|conversion| conversion.row_id)
            } else {
                None
            };
            set_conversion_link(tx, table, record_id, &binding.price.handle, evidence_id).await?;
        }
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
        sqlx::query!(
            "INSERT INTO price_choices
                 (schema_id, binding_id, sale_table_id, sale_row_id, sale_revision, list_revision_id,
                  origin, suggested_amount, accepted_amount, currency, reason, evidence, selected_by)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)", schema, binding_id, table, record_id, context.revision, list_revision,
            accepted.origin.as_str(), suggestion.map(|money| *money.amount()), *money.amount(),
            currency, accepted.reason, serde_json::to_value(&evidence).map_err(crate::error::internal)?, actor,
        )
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

async fn set_conversion_link(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record_id: i64,
    price: &MoneyColumn,
    evidence_id: Option<i64>,
) -> Result<(), Status> {
    let link_id: Option<i64> = sqlx::query_scalar!(
        "SELECT id FROM table_definition_columns
         WHERE table_definition_id = $1 AND generated_from_physical_column = $2 AND generated_role = $3", table, price.physical(), companion_role::CONVERSION,
    )
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(link_id) = link_id else {
        return Ok(());
    };
    let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
    let target = ResolvedTable::from_source(table, &source);
    let meta = by_id(&mut **tx, link_id)
        .await?
        .ok_or_else(|| crate::error::internal(sqlx::Error::RowNotFound))?;
    let link = LinkColumn::resolve(&meta, table)
        .map_err(|error| error.into_internal("pricing conversion link"))?;
    let version = link.version_column().ok_or_else(|| {
        crate::error::internal("Pricing conversion link has no version column")
    })?;
    let quoted_link = link.quoted();
    let quoted_version = quote_identifier(version);
    let sql = format!(
        "UPDATE {} SET {} = $2, {} = $3 WHERE id = $1 AND ({}) AND ({} IS DISTINCT FROM $2 OR {} IS DISTINCT FROM $3)",
        target.relation(),
        quoted_link,
        quoted_version,
        source.scope_predicate(),
        quoted_link,
        quoted_version,
    );
    let updated = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(record_id).bind(evidence_id).bind(evidence_id.map(|_| 1_i64))
        .execute(&mut **tx).await.map_err(|error| {
            crate::tables_data::row_locks::immutability_status(&error)
                .unwrap_or_else(|| crate::error::internal(error))
        })?;
    if updated.rows_affected() != 0 {
        crate::tables_data::operations::link_positions::after_write(
            tx, table, &source, record_id, Some(&[link.physical().to_owned()]),
        ).await?;
    }
    Ok(())
}
