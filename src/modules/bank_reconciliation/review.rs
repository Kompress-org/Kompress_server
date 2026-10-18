use jiff_sqlx::ToSqlx;
use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::bank_reconciliation as api;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::{bindings, matching, model, reconciliation, storage};
use crate::column_types::money::format_decimal;

fn state(entry: &api::Entry, kind: api::SourceKind) -> Result<api::EntryState, Status> {
    let value = match kind {
        api::SourceKind::Payment => entry.payment_state,
        api::SourceKind::Invoice => entry.invoice_state,
        api::SourceKind::Ledger => entry.ledger_state,
        api::SourceKind::Unspecified => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7e0fa6cac499",
            ));
        }
    };
    api::EntryState::try_from(value)
        .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-f78e1bd6a4a7"))
}

fn allocation(candidate: &api::Candidate, amount: Decimal) -> api::Allocation {
    api::Allocation {
        record: candidate.record.clone(),
        amount: format_decimal(&amount),
    }
}

fn has(candidate: &api::Candidate, evidence: api::MatchEvidence) -> bool {
    candidate.evidence_codes.contains(&(evidence as i32))
}

fn propose(
    currency: &str,
    candidates: &[api::Candidate],
    remaining: Decimal,
    kind: api::SourceKind,
) -> Result<(Vec<api::Allocation>, bool), Status> {
    let remaining_money = model::money(remaining, currency)?;
    if !remaining_money.is_positive() {
        return Ok((Vec::new(), false));
    }
    let references: Vec<_> = candidates
        .iter()
        .filter(|candidate| has(candidate, api::MatchEvidence::Reference))
        .collect();
    if references.len() == 1 {
        let candidate = references[0];
        let available = model::money(model::decimal(&candidate.remaining_amount)?, currency)?;
        let certain = kind != api::SourceKind::Invoice
            && available
                .eq(&remaining_money)
                .map_err(Status::out_of_range)?
            && has(candidate, api::MatchEvidence::Date);
        let amount = if remaining_money
            .lte(&available)
            .map_err(Status::out_of_range)?
        {
            remaining_money
        } else {
            available
        };
        return Ok((vec![allocation(candidate, *amount.amount())], certain));
    }
    if references.len() > 1 && references.len() <= 100 {
        let total = model::sum(
            currency,
            references
                .iter()
                .map(|candidate| model::decimal(&candidate.remaining_amount))
                .collect::<Result<Vec<_>, _>>()?,
        )?;
        if model::money(total, currency)?
            .eq(&remaining_money)
            .map_err(Status::out_of_range)?
        {
            return Ok((
                references
                    .into_iter()
                    .map(|candidate| {
                        Ok(allocation(
                            candidate,
                            model::decimal(&candidate.remaining_amount)?,
                        ))
                    })
                    .collect::<Result<_, Status>>()?,
                false,
            ));
        }
    }
    if candidates.len() == 1 {
        let available = model::money(model::decimal(&candidates[0].remaining_amount)?, currency)?;
        let amount = if remaining_money
            .lte(&available)
            .map_err(Status::out_of_range)?
        {
            remaining_money
        } else {
            available
        };
        return Ok((vec![allocation(&candidates[0], *amount.amount())], false));
    }
    Ok((Vec::new(), false))
}

fn groups(
    index: &matching::CandidateIndex,
    binding: &api::Binding,
    entry: &api::Entry,
    matches: &[api::Match],
) -> Result<Vec<api::ReviewGroup>, Status> {
    let mut result = Vec::new();
    let entry_money = model::money(model::decimal(&entry.amount)?, &entry.currency)?;
    let mut payments: Vec<_> = matches
        .iter()
        .filter(|matching| {
            matching.kind == api::SourceKind::Payment as i32
                && matching.state == api::MatchState::Confirmed as i32
        })
        .flat_map(|matching| matching.allocations.clone())
        .collect();
    let mut payments_certain = state(entry, api::SourceKind::Payment)? == api::EntryState::Matched;
    for kind in [
        api::SourceKind::Payment,
        api::SourceKind::Invoice,
        api::SourceKind::Ledger,
    ] {
        if !binding
            .sources
            .iter()
            .any(|source| source.kind == kind as i32)
        {
            continue;
        }
        let current = state(entry, kind)?;
        let remaining = model::subtract(
            &entry.currency,
            *entry_money.abs().amount(),
            matching::entry_allocated(&entry.currency, matches, kind)?,
        )?;
        let mut group = api::ReviewGroup {
            kind: kind as i32,
            state: current as i32,
            remaining_amount: format_decimal(&remaining),
            proposed_purpose: api::MatchPurpose::Allocation as i32,
            ..Default::default()
        };
        if current == api::EntryState::Matched {
            group.remaining_amount = "0".into();
        }
        if matches!(
            current,
            api::EntryState::Unmatched | api::EntryState::Partial
        ) {
            group.candidates = index.candidates(entry, kind, remaining, "")?;
            (group.proposed_allocations, group.certain) =
                propose(&entry.currency, &group.candidates, remaining, kind)?;
            if kind == api::SourceKind::Payment {
                payments.extend(group.proposed_allocations.clone());
                payments_certain = group.certain
                    && model::money(
                        model::allocation_total(&entry.currency, &payments)?,
                        &entry.currency,
                    )?
                    .eq(&entry_money.abs())
                    .map_err(Status::out_of_range)?;
            }
            if kind == api::SourceKind::Invoice
                && current == api::EntryState::Unmatched
                && payments_certain
            {
                let linked = matching::linked_invoices(index, &payments)?;
                if !linked.is_empty() {
                    group.proposed_purpose = api::MatchPurpose::LinkedInvoice as i32;
                    group.proposed_allocations = linked;
                    group.certain = true;
                    group.candidates = group
                        .proposed_allocations
                        .iter()
                        .map(|allocation| {
                            let record = index
                                .records
                                .iter()
                                .find(|record| {
                                    Some(&record.reference) == allocation.record.as_ref()
                                })
                                .ok_or_else(|| {
                                    crate::i18n::status(
                                        tonic::Code::DataLoss,
                                        "server-c5df3e614d96",
                                    )
                                })?;
                            Ok(api::Candidate {
                                record: Some(record.reference.clone()),
                                amount: allocation.amount.clone(),
                                remaining_amount: allocation.amount.clone(),
                                reference: record.payment_reference.clone(),
                                counterparty: record.counterparty.clone(),
                                date: record.date.clone(),
                                evidence: Vec::new(),
                                evidence_codes: vec![api::MatchEvidence::RecordLink as i32],
                            })
                        })
                        .collect::<Result<_, Status>>()?;
                }
            }
            if kind == api::SourceKind::Ledger && payments_certain && !payments.is_empty() {
                let payment_keys: Vec<_> = payments
                    .iter()
                    .filter_map(|payment| payment.record.as_ref())
                    .map(|record| (record.table_id.clone(), record.row_id.clone()))
                    .collect();
                let mut linked = Vec::new();
                for record in &index.records {
                    if record.reference.kind == kind as i32
                        && record.currency == entry.currency
                        && model::money(record.amount, &record.currency)?.is_negative()
                            == entry_money.is_negative()
                        && record.links.iter().any(|link| payment_keys.contains(link))
                    {
                        linked.push(record);
                    }
                }
                if !linked.is_empty() && linked.len() <= 100 {
                    let amounts = linked
                        .iter()
                        .map(|record| index.remaining(record))
                        .collect::<Result<Vec<_>, _>>()?;
                    let monies = amounts
                        .iter()
                        .map(|amount| model::money(*amount, &entry.currency))
                        .collect::<Result<Vec<_>, _>>()?;
                    if monies.iter().all(|amount| amount.is_positive())
                        && model::money(
                            model::sum(&entry.currency, amounts.iter().copied())?,
                            &entry.currency,
                        )?
                        .eq(&model::money(remaining, &entry.currency)?)
                        .map_err(Status::out_of_range)?
                    {
                        group.proposed_allocations = linked
                            .iter()
                            .zip(&amounts)
                            .map(|(record, amount)| api::Allocation {
                                record: Some(record.reference.clone()),
                                amount: format_decimal(&amount),
                            })
                            .collect();
                        group.candidates = linked
                            .iter()
                            .zip(&amounts)
                            .map(|(record, amount)| {
                                Ok(api::Candidate {
                                    record: Some(record.reference.clone()),
                                    amount: format_decimal(
                                        model::money(record.amount, &record.currency)?
                                            .abs()
                                            .amount(),
                                    ),
                                    remaining_amount: format_decimal(&amount),
                                    reference: record.payment_reference.clone(),
                                    counterparty: record.counterparty.clone(),
                                    date: record.date.clone(),
                                    evidence: Vec::new(),
                                    evidence_codes: vec![api::MatchEvidence::RecordLink as i32],
                                })
                            })
                            .collect::<Result<_, Status>>()?;
                        group.certain = linked
                            .iter()
                            .all(|record| record.date == entry.booking_date);
                    }
                }
            }
            group.candidates.truncate(100);
        }
        result.push(group);
    }
    Ok(result)
}

pub(super) async fn resolve(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: api::ResolveTransactionRequest,
) -> Result<api::TransactionResolution, Status> {
    let operation = Uuid::parse_str(&input.operation_id)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-ecaa17fc4dd7"))?;
    if input.groups.is_empty() || input.groups.len() > 3 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c577bdf183d7",
        ));
    }
    let mut seen = HashSet::new();
    for group in &input.groups {
        let kind = model::kind(group.kind)?;
        if !seen.insert(kind) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-659ee030d8b8",
            ));
        }
    }
    storage::lock(connection, schema).await?;
    let mut groups = input.groups;
    groups.sort_by_key(|group| group.kind);
    let mut matches = Vec::new();
    for group in groups {
        matches.push(
            matching::confirm(
                connection,
                schema,
                role,
                actor,
                api::ConfirmMatchRequest {
                    profile_name: input.profile_name.clone(),
                    entry_id: input.entry_id.clone(),
                    kind: group.kind,
                    allocations: group.allocations,
                    reason: input.reason.clone(),
                    operation_id: Uuid::from_u128(operation.as_u128() ^ group.kind as u128)
                        .to_string(),
                    purpose: group.purpose,
                },
            )
            .await?,
        );
    }
    if seen.contains(&api::SourceKind::Payment) && seen.len() < 3 {
        let (binding_id, mut entry) = storage::entry(connection, schema, &input.entry_id).await?;
        let binding = storage::binding(connection, schema, &binding_id.to_string()).await?;
        let current = storage::matches(connection, schema, model::id(&input.entry_id)?).await?;
        matching::states(connection, schema, role, &binding, &mut entry, &current).await?;
        let index = matching::CandidateIndex::load(connection, schema, role, &binding).await?;
        for group in self::groups(&index, &binding, &entry, &current)? {
            let kind = model::kind(group.kind)?;
            if seen.contains(&kind)
                || !group.certain
                || group.proposed_allocations.is_empty()
                || !group
                    .candidates
                    .iter()
                    .all(|candidate| has(candidate, api::MatchEvidence::RecordLink))
            {
                continue;
            }
            matches.push(
                matching::confirm(
                    connection,
                    schema,
                    role,
                    actor,
                    api::ConfirmMatchRequest {
                        profile_name: input.profile_name.clone(),
                        entry_id: input.entry_id.clone(),
                        kind: group.kind,
                        allocations: group.proposed_allocations,
                        purpose: group.proposed_purpose,
                        reason: input.reason.clone(),
                        operation_id: Uuid::from_u128(operation.as_u128() ^ group.kind as u128)
                            .to_string(),
                    },
                )
                .await?,
            );
        }
    }
    Ok(api::TransactionResolution { matches })
}

pub(super) async fn account(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: api::ReviewAccountRequest,
) -> Result<api::AccountReview, Status> {
    let mode = api::ReviewMode::try_from(input.mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-6c5bf8d37f81"))?;
    if mode == api::ReviewMode::Unspecified {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6aae57f0c267",
        ));
    }
    storage::lock(connection, schema).await?;
    let binding = storage::binding(connection, schema, &input.binding_id).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    let through: Option<jiff_sqlx::Date> = sqlx::query_scalar(
        "SELECT MAX(to_date) FROM bank_statements WHERE schema_id = $1 AND binding_id = $2",
    )
    .bind(schema)
    .bind(model::id(&binding.id)?)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut result = api::AccountReview {
        binding_id: binding.id.clone(),
        state: api::ReviewState::Attention as i32,
        calculated_at: storage::timestamp(connection).await?,
        ..Default::default()
    };
    let Some(through) = through else {
        return Ok(result);
    };
    let through = through.to_jiff().to_string();
    result.through_date = through.clone();
    let mut index = matching::CandidateIndex::load(connection, schema, role, &binding).await?;
    let ids: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT entry.id FROM bank_entries entry
        JOIN bank_statement_entries provenance ON provenance.entry_id = entry.id JOIN bank_statements statement ON statement.id = provenance.statement_id
        WHERE entry.schema_id = $1 AND entry.binding_id = $2 AND statement.from_date >= $3 ORDER BY entry.id")
        .bind(schema).bind(model::id(&binding.id)?).bind(model::date(&binding.ledger_start_date)?.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        let (_, mut entry) = storage::entry(connection, schema, &id.to_string()).await?;
        let matches = storage::matches(connection, schema, id).await?;
        matching::states(connection, schema, role, &binding, &mut entry, &matches).await?;
        let groups = groups(&index, &binding, &entry, &matches)?;
        result.items.push(api::ReviewItem {
            entry: Some(entry),
            groups,
            matches,
        });
    }
    if mode == api::ReviewMode::ResolveCertain {
        let mut uses = HashMap::<(i32, String, String), usize>::new();
        for item in &result.items {
            for group in &item.groups {
                if group.proposed_purpose != api::MatchPurpose::Allocation as i32 {
                    continue;
                }
                for allocation in &group.proposed_allocations {
                    if let Some(reference) = &allocation.record {
                        *uses
                            .entry((
                                reference.kind,
                                reference.table_id.clone(),
                                reference.row_id.clone(),
                            ))
                            .or_default() += 1;
                    }
                }
            }
        }
        for item in &mut result.items {
            if item
                .matches
                .iter()
                .any(|matching| matching.state == api::MatchState::Reversed as i32)
            {
                continue;
            }
            let unresolved: Vec<_> = item
                .groups
                .iter()
                .filter(|group| group.state != api::EntryState::Matched as i32)
                .collect();
            let safe = !unresolved.is_empty()
                && unresolved.iter().all(|group| {
                    group.certain
                        && group.state != api::EntryState::Conflict as i32
                        && !group.proposed_allocations.is_empty()
                        && group.proposed_allocations.iter().all(|allocation| {
                            group.proposed_purpose != api::MatchPurpose::Allocation as i32
                                || allocation.record.as_ref().is_some_and(|reference| {
                                    uses.get(&(
                                        reference.kind,
                                        reference.table_id.clone(),
                                        reference.row_id.clone(),
                                    )) == Some(&1)
                                })
                        })
                });
            if !safe {
                continue;
            }
            let entry = item
                .entry
                .as_mut()
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-a3e87dcb9dcf"))?;
            let resolved = resolve(
                connection,
                schema,
                role,
                actor,
                api::ResolveTransactionRequest {
                    profile_name: input.profile_name.clone(),
                    entry_id: entry.id.clone(),
                    groups: unresolved
                        .iter()
                        .map(|group| api::ResolutionGroup {
                            kind: group.kind,
                            allocations: group.proposed_allocations.clone(),
                            purpose: group.proposed_purpose,
                        })
                        .collect(),
                    reason: "Automatically linked unambiguous existing records".into(),
                    operation_id: Uuid::new_v4().to_string(),
                },
            )
            .await?;
            for matching in &resolved.matches {
                index.consume(matching)?;
            }
            item.matches.extend(resolved.matches);
            matching::states(connection, schema, role, &binding, entry, &item.matches).await?;
            item.groups = groups(&index, &binding, entry, &item.matches)?;
            result.automatically_resolved += 1;
        }
        // Refresh remaining proposals after automatic allocations consume record balances.
        for item in &mut result.items {
            item.groups = groups(
                &index,
                &binding,
                item.entry.as_ref().ok_or_else(|| {
                    crate::i18n::status(tonic::Code::DataLoss, "server-a3e87dcb9dcf")
                })?,
                &item.matches,
            )?;
        }
    }
    result.total_count = result.items.len() as u32;
    result.resolved_count = result
        .items
        .iter()
        .filter(|item| {
            item.groups
                .iter()
                .all(|group| group.state == api::EntryState::Matched as i32)
        })
        .count() as u32;
    if !binding
        .sources
        .iter()
        .any(|source| source.kind == api::SourceKind::Ledger as i32)
        || model::date(&through)? < model::date(&binding.ledger_start_date)?
    {
        result.state = api::ReviewState::Setup as i32;
        result.issues.push(model::issue(
            api::IssueKind::IncompleteCoverage,
            crate::i18n::text("server-9694ab837a25"),
            true,
        ));
    } else {
        let report = reconciliation::run(
            connection,
            schema,
            role,
            actor,
            api::ReconcileRequest {
                profile_name: input.profile_name,
                binding_id: binding.id,
                through_date: through.clone(),
            },
        )
        .await?;
        result.issues = report.issues.clone();
        if report.reconciled_through == through
            && !report.issues.iter().any(|issue| issue.blocking)
            && result.resolved_count == result.total_count
        {
            result.state = api::ReviewState::Complete as i32;
        }
        result.reconciliation = Some(report);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(amount: &str, reference: bool) -> api::Candidate {
        let mut codes = vec![
            api::MatchEvidence::Amount as i32,
            api::MatchEvidence::Date as i32,
        ];
        if reference {
            codes.push(api::MatchEvidence::Reference as i32);
        }
        api::Candidate {
            remaining_amount: amount.into(),
            evidence_codes: codes,
            record: Some(api::RecordReference {
                kind: api::SourceKind::Invoice as i32,
                table_id: "1".into(),
                row_id: "2".into(),
                version: "1".into(),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn matching_amount_alone_never_authorizes_automatic_resolution() {
        let remaining = model::decimal("40").unwrap();
        assert!(
            !propose(
                "EUR",
                &[candidate("40", false)],
                remaining,
                api::SourceKind::Payment
            )
            .unwrap()
            .1
        );
        assert!(
            propose(
                "EUR",
                &[candidate("40", true)],
                remaining,
                api::SourceKind::Payment
            )
            .unwrap()
            .1
        );
        assert!(
            !propose(
                "EUR",
                &[candidate("40", true)],
                remaining,
                api::SourceKind::Invoice
            )
            .unwrap()
            .1
        );
    }

    #[test]
    fn complete_invoice_splits_are_proposed_for_review_and_duplicates_are_not_guessed() {
        let remaining = model::decimal("100").unwrap();
        let (allocations, automatic) = propose(
            "EUR",
            &[candidate("60", true), candidate("40", true)],
            remaining,
            api::SourceKind::Invoice,
        )
        .unwrap();
        assert_eq!(allocations.len(), 2);
        assert_eq!(
            model::allocation_total("EUR", &allocations).unwrap(),
            remaining
        );
        assert!(!automatic);
        let (allocations, automatic) = propose(
            "EUR",
            &[candidate("100", true), candidate("100", true)],
            remaining,
            api::SourceKind::Payment,
        )
        .unwrap();
        assert!(allocations.is_empty());
        assert!(!automatic);
    }

    #[test]
    fn invoice_links_are_evidence_and_do_not_settle_the_invoice_twice() {
        let payment = api::RecordReference {
            kind: api::SourceKind::Payment as i32,
            table_id: "1".into(),
            row_id: "10".into(),
            version: "1".into(),
        };
        let invoice = api::RecordReference {
            kind: api::SourceKind::Invoice as i32,
            table_id: "2".into(),
            row_id: "20".into(),
            version: "3".into(),
        };
        let record = |reference, amount, links| bindings::Record {
            reference,
            amount,
            links,
            currency: "EUR".into(),
            date: "2026-09-01".into(),
            payment_reference: "R1".into(),
            counterparty: "Customer".into(),
        };
        let mut index = matching::CandidateIndex {
            currency: "EUR".into(),
            records: vec![
                record(
                    payment.clone(),
                    model::decimal("40").unwrap(),
                    vec![("2".into(), "20".into())],
                ),
                record(invoice.clone(), Decimal::ZERO, Vec::new()),
            ],
            allocated: HashMap::new(),
        };
        let allocations = matching::linked_invoices(
            &index,
            &[api::Allocation {
                record: Some(payment),
                amount: "40".into(),
            }],
        )
        .unwrap();
        assert_eq!(allocations[0].record.as_ref(), Some(&invoice));
        assert_eq!(allocations[0].amount, "40");
        index
            .consume(&api::Match {
                purpose: api::MatchPurpose::LinkedInvoice as i32,
                allocations,
                ..Default::default()
            })
            .unwrap();
        assert!(index.allocated.is_empty());
    }
}
