use jiff_sqlx::ToSqlx;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::OperationContext;
use crate::column_types::money::{IsoMoney, subtract_money};
use crate::modules::accounting::inventory as books;

use super::accounting_effects::{self, EffectChange, EffectKind};
use super::accounting_rules::Rule;
use super::calculation::{self, Calculation};
use super::configuration::Settings;
use super::configuration_model::{ClosedPeriodTreatment, RecognitionTrigger};
use super::model::{EffectiveTime, EventId};
use super::operation_model::PreparedEvent;
use super::snapshot::{Inputs, fingerprint};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct BusinessDate(#[serde(with = "super::snapshot_codec::date")] pub Date);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenAdjustment {
    pub date: BusinessDate,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum OpeningRecognition {
    PostOpening,
    ReconcileExisting,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct AccountingOptions {
    pub adjustment: Option<OpenAdjustment>,
    pub opening: Option<OpeningRecognition>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum ObligationState {
    Posted,
    Pending,
    NoMonetaryEffect,
}

impl ObligationState {
    pub(super) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "posted" => Ok(Self::Posted),
            "pending" => Ok(Self::Pending),
            "no_monetary_effect" => Ok(Self::NoMonetaryEffect),
            _ => Err(Status::data_loss("Unknown inventory obligation state")),
        }
    }

    fn storage(self) -> &'static str {
        match self {
            Self::Posted => "posted",
            Self::Pending => "pending",
            Self::NoMonetaryEffect => "no_monetary_effect",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Recognition {
    pub effective: BusinessDate,
    pub posting: BusinessDate,
    pub period_id: i64,
    pub reason: Option<String>,
}

impl Recognition {
    pub(super) fn from_books(value: books::InventoryRecognition) -> Self {
        Self {
            effective: BusinessDate(value.effective_date),
            posting: BusinessDate(value.posting_date),
            period_id: value.posting_period_id,
            reason: value.adjustment_reason,
        }
    }
    pub(super) fn to_books(&self) -> books::InventoryRecognition {
        books::InventoryRecognition {
            effective_date: self.effective.0,
            posting_date: self.posting.0,
            posting_period_id: self.period_id,
            adjustment_reason: self.reason.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedObligation {
    pub id: i64,
    pub previous: Option<i64>,
    pub change: EffectChange,
    pub rule: Rule,
    pub business_date: BusinessDate,
    pub recognition: Option<Recognition>,
    pub state: ObligationState,
    pub document_sources: Vec<super::model::RecordIdentity>,
    pub document_postings: Vec<DocumentPosting>,
}

pub(super) fn period_policy(
    settings: &Settings,
    options: Option<&AccountingOptions>,
) -> Result<books::InventoryPeriodPolicy, Status> {
    match options.and_then(|options| options.adjustment.as_ref()) {
        None => Ok(books::InventoryPeriodPolicy::RequireOpen),
        Some(_) if settings.closed_period == ClosedPeriodTreatment::AuthorizedReopen => {
            Err(Status::failed_precondition(
                "This inventory profile requires the authorized accounting reopen workflow",
            ))
        }
        Some(choice) => Ok(books::InventoryPeriodPolicy::CurrentOpenAdjustment {
            date: choice.date.0,
            reason: choice.reason.clone(),
        }),
    }
}

async fn prior(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    event: EventId,
    kind: EffectKind,
) -> Result<Option<PreparedObligation>, Status> {
    let row = sqlx::query("SELECT id, evidence FROM inventory_accounting_obligations WHERE schema_id = $1 AND event_id = $2 AND effect = $3 ORDER BY id DESC LIMIT 1")
        .bind(schema_id).bind(event.0).bind(kind.storage()).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    row.map(|row| {
        let saved: PreparedObligation =
            serde_json::from_value(row.try_get("evidence").map_err(crate::error::internal)?)
                .map_err(|error| {
                    Status::data_loss(format!("Invalid inventory accounting obligation: {error}"))
                })?;
        if saved.id
            != row
                .try_get::<i64, _>("id")
                .map_err(crate::error::internal)?
            || saved.change.event != event
            || saved.change.kind != kind
        {
            return Err(Status::data_loss(
                "Inventory accounting obligation has inconsistent identity",
            ));
        }
        Ok(saved)
    })
    .transpose()
}

pub(super) async fn prepare(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    calculation: &Calculation,
    events: &[PreparedEvent],
    options: Option<&AccountingOptions>,
    retained: Option<&[PreparedObligation]>,
    document_changes: &[DocumentAccountingChange],
) -> Result<Vec<PreparedObligation>, Status> {
    let setup = calculation.snapshot.inputs().pool();
    let settings = Settings::load(&mut **tx, setup.profile_id).await?;
    if !settings.accounting_enabled {
        if options.is_some() {
            return Err(Status::invalid_argument(
                "Inventory accounting options require its enabled accounting integration",
            ));
        }
        return Ok(vec![]);
    }
    rbac::authorize_journal_for_role(context.role, context.profile_name, action::READ)?;
    rbac::authorize_journal_for_role(context.role, context.profile_name, action::INSERT)?;
    books::coordinate_inventory_accounting(tx, setup.profile_id).await?;
    let before = match calculation.previous_id {
        Some(id) => calculation::load(&mut **tx, setup.profile_id, calculation.pool_id, id)
            .await?
            .snapshot
            .inputs()
            .clone(),
        None => Inputs::new(setup.clone(), vec![], vec![]),
    };
    let after = calculation.snapshot.inputs();
    let before_result = before.evaluate()?;
    let after_result = calculation.snapshot.verify()?;
    let mut changes = accounting_effects::changes(
        before.events(),
        &before_result,
        after.events(),
        &after_result,
    )?;
    let before_effects = accounting_effects::effects(before.events(), &before_result)?;
    let after_effects = accounting_effects::effects(after.events(), &after_result)?;
    for ((event, kind), new) in &after_effects {
        let Some(date) = events.iter().find(|value| value.event.id == *event).and_then(|value| value.accounting_date) else { continue; };
        let Some(old) = before_effects.get(&(*event, *kind)) else { continue; };
        let Some(previous) = prior(tx, setup.profile_id, *event, *kind).await? else { continue; };
        if previous.business_date == date { continue; }
        changes.retain(|change| change.event != *event || change.kind != *kind);
        let zero = IsoMoney::from_decimal(rust_decimal::Decimal::ZERO, old.carrying.currency());
        changes.push(EffectChange { event: *event, kind: *kind, before: Some(old.clone()), after: None,
            acquisition_delta: subtract_money(zero, old.acquisition).map_err(Status::out_of_range)?,
            carrying_delta: subtract_money(zero, old.carrying).map_err(Status::out_of_range)? });
        changes.push(EffectChange { event: *event, kind: *kind, before: None, after: Some(new.clone()),
            acquisition_delta: new.acquisition, carrying_delta: new.carrying });
    }
    if document_changes.iter().any(DocumentAccountingChange::changed) {
        for event in events {
            let Some(source) = &event.source else { continue; };
            let relevant = document_changes.iter().flat_map(|change| change.before.iter().chain(change.after.iter()))
                .any(|posting| posting.source == source.line.source || source.header.as_ref().is_some_and(|header| header.source == posting.source));
            if !relevant { continue; }
            for ((id, kind), effect) in &after_effects {
                if *id != event.event.id || changes.iter().any(|change| change.event == *id && change.kind == *kind) { continue; }
                let zero = IsoMoney::from_decimal(rust_decimal::Decimal::ZERO, effect.carrying.currency());
                changes.push(EffectChange { event: *id, kind: *kind, before: before_effects.get(&(*id, *kind)).cloned(), after: Some(effect.clone()), acquisition_delta: zero, carrying_delta: zero });
            }
        }
    }
    let policy = period_policy(&settings, options)?;
    let mut result: Vec<PreparedObligation> = Vec::new();
    for change in changes {
        let previous = match result.iter().rev().find(|value| value.change.event == change.event && value.change.kind == change.kind) {
            Some(previous) => Some(previous.clone()),
            None => prior(tx, setup.profile_id, change.event, change.kind).await?,
        };
        if previous.is_none() && change.before.is_some() {
            return Err(Status::failed_precondition(
                "Existing inventory has no accepted accounting baseline; reconcile its opening accounting position before applying corrections",
            ));
        }
        if let Some(previous) = &previous {
            if serde_json::to_value(&previous.change.after).map_err(crate::error::internal)?
                != serde_json::to_value(&change.before).map_err(crate::error::internal)?
            {
                return Err(Status::data_loss(
                    "Inventory accounting baseline differs from the previous valuation",
                ));
            }
        }
        let rule = match &previous {
            Some(previous) => {
                let current = Rule::load(&mut **tx, setup.profile_id, previous.rule.id).await?;
                if current != previous.rule {
                    return Err(Status::failed_precondition(
                        "An accepted inventory accounting mapping changed",
                    ));
                }
                current
            }
            None => {
                let binding = events.iter().find(|event| event.event.id == change.event)
                    .and_then(|event| event.source.as_ref()).map(|source| source.binding.binding_id);
                Rule::select(&mut **tx, setup.profile_id, change.kind, binding).await?
            }
        };
        rule.validate(tx, &settings).await?;
        let effect = change
            .after
            .as_ref()
            .or(change.before.as_ref())
            .ok_or_else(|| Status::data_loss("Inventory accounting change has no effect"))?;
        let business_date = if change.after.is_none() {
            previous.as_ref().map(|previous| previous.business_date)
                .ok_or_else(|| Status::data_loss("Reversed effect has no original accounting date"))?
        } else {
            let revised = events.iter().find(|event| event.event.id == change.event);
            let unchanged_date = previous.as_ref().filter(|previous| previous.change.after.as_ref().is_some_and(|after| after.effective == effect.effective)).map(|previous| previous.business_date);
            match effect.effective {
                EffectiveTime::Date(date) => revised.and_then(|event| event.accounting_date).or(unchanged_date).unwrap_or(BusinessDate(date)),
                EffectiveTime::Instant(_) => revised.and_then(|event| event.accounting_date)
                    .or(unchanged_date)
                    .ok_or_else(|| Status::invalid_argument("Timestamp inventory movements require an explicit accounting business date"))?,
            }
        };
        if change.kind == EffectKind::Opening && previous.is_none() {
            match options.and_then(|options| options.opening) {
                Some(OpeningRecognition::PostOpening) => {}
                Some(OpeningRecognition::ReconcileExisting) => {
                    return Err(Status::failed_precondition(
                        "Existing opening account balances require a retained reconciliation before attachment",
                    ));
                }
                None => {
                    return Err(Status::failed_precondition(
                        "Choose explicitly whether opening inventory is posted or reconciled against existing accounting balances",
                    ));
                }
            }
        }
        let state = if change.carrying_delta.is_zero() {
            ObligationState::NoMonetaryEffect
        } else if rule.trigger == RecognitionTrigger::ExplicitRecognition {
            ObligationState::Pending
        } else {
            ObligationState::Posted
        };
        let recognition = if state == ObligationState::Posted || (state == ObligationState::NoMonetaryEffect && document_changes.iter().any(DocumentAccountingChange::changed)) {
            Some(Recognition::from_books(
                books::resolve_inventory_recognition(
                    tx,
                    setup.profile_id,
                    business_date.0,
                    &policy,
                )
                .await?,
            ))
        } else {
            None
        };
        let id = match retained {
            Some(retained) => {
                retained
                    .get(result.len())
                    .filter(|saved| saved.change.event == change.event && saved.change.kind == change.kind)
                    .ok_or_else(|| {
                        Status::failed_precondition(
                            "Inventory accounting impact changed; refresh the preview",
                        )
                    })?
                    .id
            }
            None => sqlx::query_scalar(
                "SELECT nextval(pg_get_serial_sequence('inventory_accounting_obligations', 'id'))",
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?,
        };
        let document_sources = events.iter().find(|event| event.event.id == change.event)
            .and_then(|event| event.source.as_ref()).map(|source| std::iter::once(source.line.source)
                .chain(source.header.as_ref().map(|header| header.source)).collect()).unwrap_or_default();
        result.push(PreparedObligation {
            id,
            previous: previous.map(|previous| previous.id),
            change,
            rule,
            business_date,
            recognition,
            state,
            document_sources,
            document_postings: vec![],
        });
    }
    if let Some(retained) = retained {
        for (value, saved) in result.iter_mut().zip(retained) {
            value.document_postings = saved.document_postings.clone();
            if !value.document_postings.is_empty() { value.state = ObligationState::Posted; }
        }
        if fingerprint(&serde_json::to_value(&result).map_err(crate::error::internal)?)?
            != fingerprint(&serde_json::to_value(retained).map_err(crate::error::internal)?)?
        {
            return Err(Status::failed_precondition(
                "Inventory accounting configuration, periods or obligations changed; refresh the preview",
            ));
        }
    }
    Ok(result)
}

pub(super) fn journal_name(id: i64) -> Result<String, Status> {
    let mut id = u64::try_from(id)
        .map_err(|_| Status::data_loss("Invalid inventory obligation identity"))?;
    let mut digits = Vec::new();
    while id > 0 {
        digits.push(b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"[(id % 36) as usize] as char);
        id /= 36;
    }
    if digits.is_empty() || digits.len() > 8 {
        return Err(Status::out_of_range(
            "Inventory obligation exceeds the accounting journal-name identity range",
        ));
    }
    Ok(format!(
        "IV{}",
        digits.into_iter().rev().collect::<String>()
    ))
}

pub(super) async fn apply(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    calculation: &Calculation,
    obligations: &[PreparedObligation],
    options: Option<&AccountingOptions>,
) -> Result<(), Status> {
    let schema_id = calculation.snapshot.inputs().pool().profile_id;
    let settings = Settings::load(&mut **tx, schema_id).await?;
    let policy = period_policy(&settings, options)?;
    for obligation in obligations {
        if prior(
            tx,
            schema_id,
            obligation.change.event,
            obligation.change.kind,
        )
        .await?
        .map(|prior| prior.id)
            != obligation.previous
        {
            return Err(Status::failed_precondition(
                "Inventory accounting obligation changed after preview",
            ));
        }
        let posting_delta = obligation.posting_delta()?;
        let journal = match obligation.state {
            ObligationState::Posted if posting_delta.is_zero() => None,
            ObligationState::Posted => {
                let recognition = obligation.recognition.as_ref().ok_or_else(|| {
                    Status::data_loss("Required inventory accounting recognition is missing")
                })?;
                books::post_inventory_changes(
                    tx,
                    context,
                    &journal_name(obligation.id)?,
                    &recognition.to_books(),
                    &policy,
                    &[books::InventoryPosting {
                        accounts: obligation.rule.accounts(),
                        carrying_delta: posting_delta,
                        description: format!(
                            "Inventory {} event {} calculation {}",
                            obligation.change.kind.storage(),
                            obligation.change.event.0,
                            calculation.id
                        ),
                    }],
                )
                .await?
            }
            ObligationState::Pending | ObligationState::NoMonetaryEffect => None,
        };
        if obligation.state == ObligationState::Posted && !posting_delta.is_zero() && journal.is_none() {
            return Err(Status::data_loss(
                "Required inventory journal was not posted",
            ));
        }
        sqlx::query("INSERT INTO inventory_accounting_obligations (id, schema_id, calculation_id, event_id, effect, rule_id, state, recognition_date, amount, currency, journal_id, previous_obligation_id, evidence)
            OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)")
            .bind(obligation.id).bind(schema_id).bind(calculation.id).bind(obligation.change.event.0).bind(obligation.change.kind.storage()).bind(obligation.rule.id)
            .bind(obligation.state.storage()).bind(obligation.recognition.as_ref().map_or(obligation.business_date, |date| date.posting).0.to_sqlx())
            .bind(*obligation.change.carrying_delta.amount()).bind(&settings.currency).bind(journal).bind(obligation.previous)
            .bind(serde_json::to_value(obligation).map_err(crate::error::internal)?).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DocumentPosting {
    pub source: super::model::RecordIdentity,
    pub line_id: i64,
    pub account: i64,
    pub date: BusinessDate,
    #[serde(with = "super::snapshot_codec::money")]
    pub amount: IsoMoney,
}

pub(crate) async fn capture_document_posting(
    tx: &mut Transaction<'_, Postgres>, profile: &str, schema: i64, table: i64, row: i64,
) -> Result<Option<DocumentPosting>, Status> {
    let enabled: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $1 AND module_id = 'inventory_valuation')")
        .bind(profile).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !enabled { return Ok(None); }
    let bound: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE AND (source_table_id = $2 OR header_table_id = $2))")
        .bind(schema).bind(table).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !bound || !Settings::load(&mut **tx, schema).await?.accounting_enabled { return Ok(None); }
    Ok(books::source_posting(tx, schema, table, row).await?.map(|(line_id, account, date, amount)| DocumentPosting {
        source: super::model::RecordIdentity { table_id: table, row_id: row }, line_id, account, date: BusinessDate(date), amount,
    }))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DocumentAccountingChange {
    pub before: Option<DocumentPosting>,
    pub after: Option<DocumentPosting>,
}

impl DocumentAccountingChange {
    pub fn changed(&self) -> bool {
        match (&self.before, &self.after) {
            (None, None) => false,
            (Some(a), Some(b)) => a.account != b.account || a.date != b.date || a.amount != b.amount,
            _ => true,
        }
    }
}

pub(super) fn reconcile_document_postings(
    plans: &mut [super::operation_model::PreparedPool], changes: &[DocumentAccountingChange],
) -> Result<(), Status> {
    for change in changes.iter().filter(|change| change.changed()) {
        for (posting, reverse) in change.before.iter().map(|p| (p, true)).chain(change.after.iter().map(|p| (p, false))) {
            if posting.amount.is_zero() { continue; }
            let mut eligible = Vec::new();
            for (pool_index, pool) in plans.iter().enumerate() {
                for (index, obligation) in pool.accounting.iter().enumerate() {
                    let effect = if reverse { &obligation.change.before } else { &obligation.change.after };
                    if obligation.rule.asset == posting.account && obligation.business_date == posting.date
                        && obligation.document_sources.contains(&posting.source) {
                        if let Some(effect) = effect { eligible.push((pool_index, index, effect.carrying.amount().abs())); }
                    }
                }
            }
            if eligible.is_empty() {
                if plans.iter().flat_map(|pool| &pool.accounting).any(|obligation| obligation.rule.asset == posting.account) {
                    return Err(Status::failed_precondition("The document's stock accounting date or source does not match its inventory facts"));
                }
                continue;
            }
            if eligible.iter().any(|(pool, index, _)| plans[*pool].accounting[*index].rule.trigger == RecognitionTrigger::ExplicitRecognition) {
                return Err(Status::failed_precondition("This document already posts its stock asset account; configure immediate inventory recognition for this document"));
            }
            let has_value = eligible.iter().any(|(_, _, weight)| !weight.is_zero());
            if has_value { eligible.retain(|(_, _, weight)| !weight.is_zero()); }
            let weights: Vec<_> = eligible.iter().map(|(_, _, weight)| if has_value { *weight } else { rust_decimal::Decimal::ONE }).collect();
            let allocated = super::allocation::distribute(posting.amount.abs(), &weights)?;
            for ((pool, index, _), amount) in eligible.into_iter().zip(allocated) {
                let obligation = &mut plans[pool].accounting[index];
                let mut contribution = posting.clone();
                contribution.amount = if posting.amount.amount().is_sign_negative() != reverse { amount.negated() } else { amount };
                obligation.document_postings.push(contribution);
                obligation.state = ObligationState::Posted;
            }
        }
    }
    Ok(())
}

impl PreparedObligation {
    pub(super) fn posting_delta(&self) -> Result<IsoMoney, Status> {
        self.document_postings.iter().try_fold(self.change.carrying_delta, |amount, posting|
            subtract_money(amount, posting.amount).map_err(Status::out_of_range))
    }
}
