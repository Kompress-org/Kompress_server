use std::collections::HashSet;

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{bindings, model, storage};

fn mapping_fingerprint(binding: &api::Binding, kind: api::SourceKind) -> String {
    let mut evidence = api::Binding {
        account_table_id: binding.account_table_id.clone(),
        account_row_id: binding.account_row_id.clone(),
        iban_column_id: binding.iban_column_id.clone(),
        currency_column_id: binding.currency_column_id.clone(),
        account_link_column_id: binding.account_link_column_id.clone(),
        iban: binding.iban.clone(),
        currency: binding.currency.clone(),
        sources: binding
            .sources
            .iter()
            .filter(|source| source.kind == kind as i32)
            .cloned()
            .collect(),
        ..Default::default()
    };
    evidence
        .sources
        .sort_by(|left, right| left.table_id.cmp(&right.table_id));
    model::sha256(&evidence.encode_to_vec())
}

pub(super) async fn allocated(
    connection: &mut PgConnection,
    schema: i64,
    record: &api::RecordReference,
) -> Result<Decimal, Status> {
    let value: String = sqlx::query_scalar("SELECT COALESCE(SUM(allocation.amount), 0)::TEXT FROM bank_allocations allocation
        JOIN bank_matches matching ON matching.id = allocation.match_id AND matching.schema_id = allocation.schema_id
        WHERE allocation.schema_id = $1 AND allocation.table_id = $2 AND allocation.row_id = $3 AND matching.kind = $4 AND matching.state = $5")
        .bind(schema).bind(model::id(&record.table_id)?).bind(model::id(&record.row_id)?).bind(model::kind(record.kind)? as i32).bind(api::MatchState::Confirmed as i32)
        .fetch_one(connection).await.map_err(crate::error::internal)?;
    model::decimal(&value)
}

pub(super) fn entry_allocated(
    matches: &[api::Match],
    kind: api::SourceKind,
) -> Result<Decimal, Status> {
    model::sum(
        matches
            .iter()
            .filter(|matching| {
                matching.kind == kind as i32 && matching.state == api::MatchState::Confirmed as i32
            })
            .map(|matching| model::allocation_total(&matching.allocations))
            .collect::<Result<Vec<_>, _>>()?,
    )
}

pub(super) async fn suggestions(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    entry_id: &str,
    kind: api::SourceKind,
    query: &str,
) -> Result<api::MatchSuggestions, Status> {
    if query.len() > 200 {
        return Err(Status::invalid_argument(
            "Search is limited to 200 characters",
        ));
    }
    let query = query.trim().to_lowercase();
    let (binding_id, entry) = storage::entry(connection, schema, entry_id).await?;
    let binding = storage::binding(connection, schema, &binding_id.to_string()).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    let entry_amount = model::decimal(&entry.amount)?;
    let mut candidates = Vec::new();
    for mapping in binding
        .sources
        .iter()
        .filter(|mapping| mapping.kind == kind as i32)
    {
        let source = bindings::source(connection, schema, role, &binding, mapping).await?;
        for record in bindings::records(connection, &source, &binding).await? {
            if record.currency != entry.currency
                || record.amount.is_sign_negative() != entry_amount.is_sign_negative()
            {
                continue;
            }
            let remaining = model::subtract(
                record.amount.abs(),
                allocated(connection, schema, &record.reference).await?,
            )?;
            if remaining <= Decimal::ZERO {
                continue;
            }
            let reference = !entry.reference.is_empty()
                && entry.reference.trim() == record.payment_reference.trim();
            let counterparty = !record.counterparty.is_empty()
                && (record
                    .counterparty
                    .eq_ignore_ascii_case(&entry.counterparty)
                    || record
                        .counterparty
                        .eq_ignore_ascii_case(&entry.counterparty_iban));
            let amount = remaining == entry_amount.abs();
            let searched = !query.is_empty()
                && (record.payment_reference.to_lowercase().contains(&query)
                    || record.counterparty.to_lowercase().contains(&query)
                    || record.reference.row_id == query);
            if (!query.is_empty() && !searched)
                || (query.is_empty() && !reference && !counterparty && !amount)
            {
                continue;
            }
            let mut evidence = Vec::new();
            if reference {
                evidence.push("Payment reference agrees".into());
            }
            if amount {
                evidence.push("Remaining amount agrees".into());
            }
            if counterparty {
                evidence.push("Counterparty agrees".into());
            }
            if record.date == entry.booking_date {
                evidence.push("Booking date agrees".into());
            }
            let score = u8::from(reference) * 8
                + u8::from(amount) * 4
                + u8::from(counterparty) * 2
                + u8::from(record.date == entry.booking_date);
            candidates.push((
                score,
                api::Candidate {
                    record: Some(record.reference),
                    amount: record.amount.abs().to_string(),
                    remaining_amount: remaining.to_string(),
                    reference: record.payment_reference,
                    counterparty: record.counterparty,
                    date: record.date,
                    evidence,
                },
            ));
        }
    }
    candidates.sort_by(|left, right| right.0.cmp(&left.0));
    let ambiguous = candidates.len() > 1;
    candidates.truncate(100);
    Ok(api::MatchSuggestions {
        candidates: candidates
            .into_iter()
            .map(|(_, candidate)| candidate)
            .collect(),
        ambiguous,
    })
}

pub(super) async fn current_record(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
    reference: &api::RecordReference,
    lock: bool,
) -> Result<bindings::Record, Status> {
    let mapping = binding
        .sources
        .iter()
        .find(|mapping| mapping.kind == reference.kind && mapping.table_id == reference.table_id)
        .ok_or_else(|| {
            Status::failed_precondition("Record is not part of this account's source bindings")
        })?;
    let source = bindings::source(connection, schema, role, binding, mapping).await?;
    if lock {
        let sql = format!(
            "LOCK TABLE {} IN SHARE MODE",
            source.table.physical_relation()
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    }
    let row =
        bindings::read_record(connection, &source.table, model::id(&reference.row_id)?).await?;
    bindings::record(&source, binding, &row)
}

pub(super) async fn confirm(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: api::ConfirmMatchRequest,
) -> Result<api::Match, Status> {
    let kind = model::kind(input.kind)?;
    let operation = Uuid::parse_str(&input.operation_id)
        .map_err(|_| Status::invalid_argument("A UUID operation identifier is required"))?;
    if input.allocations.is_empty() || input.allocations.len() > 100 || input.reason.len() > 2000 {
        return Err(Status::invalid_argument(
            "Choose between 1 and 100 allocations and a reason of at most 2000 characters",
        ));
    }
    storage::lock(connection, schema).await?;
    let (binding_id, entry) = storage::entry(connection, schema, &input.entry_id).await?;
    let binding = storage::binding(connection, schema, &binding_id.to_string()).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    let hash = model::sha256(&input.encode_to_vec());
    if let Some(row) = sqlx::query("SELECT request_sha256, decision FROM bank_matches WHERE schema_id = $1 AND operation_id = $2")
        .bind(schema).bind(operation).fetch_optional(&mut *connection).await.map_err(crate::error::internal)? {
        if row.try_get::<String, _>("request_sha256").map_err(crate::error::internal)? != hash { return Err(Status::already_exists("Operation identifier was used for a different match")); }
        return storage::decode(&row.try_get::<Vec<u8>, _>("decision").map_err(crate::error::internal)?);
    }
    let amount = model::decimal(&entry.amount)?;
    let previous = storage::matches(connection, schema, model::id(&input.entry_id)?).await?;
    let remaining = model::subtract(amount.abs(), entry_allocated(&previous, kind)?)?;
    model::require_allocation(remaining, model::allocation_total(&input.allocations)?)?;
    let mut seen = HashSet::new();
    let mut allocations = input.allocations.clone();
    allocations.sort_by(|left, right| {
        left.record
            .as_ref()
            .map(|record| (&record.table_id, &record.row_id))
            .cmp(
                &right
                    .record
                    .as_ref()
                    .map(|record| (&record.table_id, &record.row_id)),
            )
    });
    for allocation in &allocations {
        let reference = allocation
            .record
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("Allocation record is required"))?;
        if model::kind(reference.kind)? != kind
            || !seen.insert((&reference.table_id, &reference.row_id))
        {
            return Err(Status::invalid_argument(
                "Allocation kind differs or record is selected twice",
            ));
        }
        let record = current_record(connection, schema, role, &binding, reference, true).await?;
        if record.reference.version != reference.version {
            return Err(Status::failed_precondition(
                "Source record changed; refresh the suggestions",
            ));
        }
        if record.currency != entry.currency
            || record.amount.is_sign_negative() != amount.is_sign_negative()
        {
            return Err(Status::failed_precondition(
                "Source currency or payment direction differs",
            ));
        }
        let available = model::subtract(
            record.amount.abs(),
            allocated(connection, schema, reference).await?,
        )?;
        model::require_allocation(available, model::decimal(&allocation.amount)?)?;
    }
    let mut matching = api::Match {
        entry_id: input.entry_id.clone(),
        kind: kind as i32,
        allocations,
        state: api::MatchState::Confirmed as i32,
        created_at: storage::timestamp(connection).await?,
        created_by: actor.to_string(),
        reason: input.reason,
        mapping_fingerprint: mapping_fingerprint(&binding, kind),
        ..Default::default()
    };
    let id: i64 = sqlx::query_scalar("INSERT INTO bank_matches (schema_id, entry_id, kind, state, operation_id, request_sha256, decision) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id")
        .bind(schema).bind(model::id(&input.entry_id)?).bind(kind as i32).bind(matching.state).bind(operation).bind(hash).bind(matching.encode_to_vec())
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    matching.id = id.to_string();
    sqlx::query("UPDATE bank_matches SET decision = $2 WHERE id = $1 AND schema_id = $3")
        .bind(id)
        .bind(matching.encode_to_vec())
        .bind(schema)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    for allocation in &matching.allocations {
        let reference = allocation
            .record
            .as_ref()
            .ok_or_else(|| Status::data_loss("Missing allocation reference"))?;
        sqlx::query("INSERT INTO bank_allocations (match_id, schema_id, table_id, row_id, version, amount) VALUES ($1, $2, $3, $4, $5, $6)")
            .bind(id).bind(schema).bind(model::id(&reference.table_id)?).bind(model::id(&reference.row_id)?).bind(model::id(&reference.version)?).bind(model::decimal(&allocation.amount)?)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    storage::audit(
        connection,
        schema,
        binding_id,
        Some(model::id(&input.entry_id)?),
        Some(id),
        actor,
        storage::AuditAction::Confirmed,
        &matching.reason,
        &matching.encode_to_vec(),
    )
    .await?;
    Ok(matching)
}

pub(super) async fn undo(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: api::UndoMatchRequest,
) -> Result<api::Match, Status> {
    if input.reason.trim().is_empty() || input.reason.len() > 2000 {
        return Err(Status::invalid_argument(
            "Explain why the match is being undone (at most 2000 characters)",
        ));
    }
    storage::lock(connection, schema).await?;
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT decision FROM bank_matches WHERE schema_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(schema)
    .bind(model::id(&input.match_id)?)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| Status::not_found("Match not found"))?;
    let mut matching: api::Match = storage::decode(&bytes)?;
    let (binding_id, _) = storage::entry(connection, schema, &matching.entry_id).await?;
    let binding = storage::binding(connection, schema, &binding_id.to_string()).await?;
    bindings::authorize_tables(connection, schema, role, &binding).await?;
    if matching.state == api::MatchState::Reversed as i32 {
        return Ok(matching);
    }
    matching.state = api::MatchState::Reversed as i32;
    sqlx::query(
        "UPDATE bank_matches SET state = $3, decision = $4 WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(model::id(&input.match_id)?)
    .bind(matching.state)
    .bind(matching.encode_to_vec())
    .execute(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    storage::audit(
        connection,
        schema,
        binding_id,
        Some(model::id(&matching.entry_id)?),
        Some(model::id(&matching.id)?),
        actor,
        storage::AuditAction::Reversed,
        &input.reason,
        &matching.encode_to_vec(),
    )
    .await?;
    Ok(matching)
}

pub(super) async fn states(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
    entry: &mut api::Entry,
    matches: &[api::Match],
) -> Result<(), Status> {
    for kind in [
        api::SourceKind::Payment,
        api::SourceKind::Invoice,
        api::SourceKind::Ledger,
    ] {
        let mut stale = false;
        for matching in matches.iter().filter(|matching| {
            matching.kind == kind as i32 && matching.state == api::MatchState::Confirmed as i32
        }) {
            stale |= matching.mapping_fingerprint != mapping_fingerprint(binding, kind);
            for allocation in &matching.allocations {
                let reference = allocation
                    .record
                    .as_ref()
                    .ok_or_else(|| Status::data_loss("Missing allocation reference"))?;
                match current_record(connection, schema, role, binding, reference, false).await {
                    Ok(record) => {
                        stale |= record.reference.version != reference.version
                            || record.currency != entry.currency
                            || record.amount.is_sign_negative()
                                != model::decimal(&entry.amount)?.is_sign_negative()
                            || allocated(connection, schema, reference).await?
                                > record.amount.abs();
                    }
                    Err(error)
                        if matches!(
                            error.code(),
                            tonic::Code::NotFound
                                | tonic::Code::FailedPrecondition
                                | tonic::Code::InvalidArgument
                        ) =>
                    {
                        stale = true
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        let amount = entry_allocated(matches, kind)?;
        let total = model::decimal(&entry.amount)?.abs();
        let state = if stale || amount > total {
            api::EntryState::Conflict
        } else if amount == total {
            api::EntryState::Matched
        } else if amount > Decimal::ZERO {
            api::EntryState::Partial
        } else {
            api::EntryState::Unmatched
        };
        match kind {
            api::SourceKind::Payment => entry.payment_state = state as i32,
            api::SourceKind::Invoice => entry.invoice_state = state as i32,
            api::SourceKind::Ledger => entry.ledger_state = state as i32,
            api::SourceKind::Unspecified => unreachable!(),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapping_evidence_tracks_semantics_and_ignores_labels_and_ledger_baseline() {
        let mut binding = api::Binding {
            account_table_id: "1".into(),
            account_row_id: "2".into(),
            sources: vec![api::SourceBinding {
                kind: api::SourceKind::Invoice as i32,
                table_id: "3".into(),
                amount_column_id: "4".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let original = mapping_fingerprint(&binding, api::SourceKind::Invoice);
        binding.name = "Renamed account".into();
        binding.revision = "2".into();
        binding.ledger_opening_balance = "100".into();
        assert_eq!(
            original,
            mapping_fingerprint(&binding, api::SourceKind::Invoice)
        );
        binding.sources[0].amount_column_id = "5".into();
        assert_ne!(
            original,
            mapping_fingerprint(&binding, api::SourceKind::Invoice)
        );
    }
}
