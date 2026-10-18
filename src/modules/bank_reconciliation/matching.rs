use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{bindings, model, storage};
use crate::column_types::money::format_decimal;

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
            .map(|source| api::SourceBinding {
                id: String::new(),
                revision: String::new(),
                ..source.clone()
            })
            .collect(),
        ..Default::default()
    };
    evidence
        .sources
        .sort_by(|left, right| left.table_id.cmp(&right.table_id));
    crate::digest::sha256_hex(&evidence.encode_to_vec())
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
    currency: &str,
    matches: &[api::Match],
    kind: api::SourceKind,
) -> Result<Decimal, Status> {
    model::sum(
        currency,
        matches
            .iter()
            .filter(|matching| {
                matching.kind == kind as i32 && matching.state == api::MatchState::Confirmed as i32
            })
            .map(|matching| model::allocation_total(currency, &matching.allocations))
            .collect::<Result<Vec<_>, _>>()?,
    )
}

pub(super) struct CandidateIndex {
    pub currency: String,
    pub records: Vec<bindings::Record>,
    pub allocated: HashMap<(i32, String, String), Decimal>,
}

impl CandidateIndex {
    pub async fn load(
        connection: &mut PgConnection,
        schema: i64,
        role: &str,
        binding: &api::Binding,
    ) -> Result<Self, Status> {
        let mut records = Vec::new();
        for mapping in &binding.sources {
            let source = bindings::source(connection, schema, Some(role), binding, mapping).await?;
            records.extend(bindings::records(connection, &source, binding).await?);
        }
        let rows = sqlx::query("SELECT matching.kind, allocation.table_id, allocation.row_id, SUM(allocation.amount)::TEXT AS amount
            FROM bank_allocations allocation JOIN bank_matches matching ON matching.id = allocation.match_id AND matching.schema_id = allocation.schema_id
            WHERE allocation.schema_id = $1 AND matching.state = $2 GROUP BY matching.kind, allocation.table_id, allocation.row_id")
            .bind(schema).bind(api::MatchState::Confirmed as i32).fetch_all(connection).await.map_err(crate::error::internal)?;
        let mut allocated = HashMap::new();
        for row in rows {
            allocated.insert(
                (
                    row.try_get("kind").map_err(crate::error::internal)?,
                    row.try_get::<i64, _>("table_id")
                        .map_err(crate::error::internal)?
                        .to_string(),
                    row.try_get::<i64, _>("row_id")
                        .map_err(crate::error::internal)?
                        .to_string(),
                ),
                model::decimal(
                    &row.try_get::<String, _>("amount")
                        .map_err(crate::error::internal)?,
                )?,
            );
        }
        Ok(Self {
            currency: binding.currency.clone(),
            records,
            allocated,
        })
    }

    pub fn remaining(&self, record: &bindings::Record) -> Result<Decimal, Status> {
        model::subtract(
            &record.currency,
            *model::money(record.amount, &record.currency)?
                .abs()
                .amount(),
            self.allocated
                .get(&(
                    record.reference.kind,
                    record.reference.table_id.clone(),
                    record.reference.row_id.clone(),
                ))
                .copied()
                .unwrap_or_default(),
        )
    }

    pub fn consume(&mut self, matching: &api::Match) -> Result<(), Status> {
        if matching.purpose != api::MatchPurpose::Allocation as i32 {
            return Ok(());
        }
        for allocation in &matching.allocations {
            let reference = allocation
                .record
                .as_ref()
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-42a8f7f57ddc"))?;
            let amount = self
                .allocated
                .entry((
                    reference.kind,
                    reference.table_id.clone(),
                    reference.row_id.clone(),
                ))
                .or_default();
            *amount = model::sum(
                &self.currency,
                [*amount, model::decimal(&allocation.amount)?],
            )?;
        }
        Ok(())
    }

    pub fn candidates(
        &self,
        entry: &api::Entry,
        kind: api::SourceKind,
        remaining: Decimal,
        query: &str,
    ) -> Result<Vec<api::Candidate>, Status> {
        if query.len() > 200 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-9e4ef65036f6",
            ));
        }
        let query = query.trim().to_lowercase();
        let entry_amount = model::money(model::decimal(&entry.amount)?, &entry.currency)?;
        let mut candidates = Vec::new();
        for record in self
            .records
            .iter()
            .filter(|record| record.reference.kind == kind as i32)
        {
            if record.currency != entry.currency {
                continue;
            }
            let recorded = model::money(record.amount, &record.currency)?;
            if recorded.is_negative() != entry_amount.is_negative() {
                continue;
            }
            let available = model::money(self.remaining(record)?, &record.currency)?;
            if !available.is_positive() {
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
            let amount = available
                .eq(&model::money(remaining, &entry.currency)?)
                .map_err(Status::out_of_range)?;
            let searched = !query.is_empty()
                && (record.payment_reference.to_lowercase().contains(&query)
                    || record.counterparty.to_lowercase().contains(&query)
                    || record.reference.row_id == query);
            if (!query.is_empty() && !searched)
                || (query.is_empty() && !reference && !counterparty && !amount)
            {
                continue;
            }
            let mut codes = Vec::new();
            if reference {
                codes.push(api::MatchEvidence::Reference as i32);
            }
            if amount {
                codes.push(api::MatchEvidence::Amount as i32);
            }
            if counterparty {
                codes.push(api::MatchEvidence::Counterparty as i32);
            }
            if record.date == entry.booking_date {
                codes.push(api::MatchEvidence::Date as i32);
            }
            let score = u8::from(reference) * 8
                + u8::from(amount) * 4
                + u8::from(counterparty) * 2
                + u8::from(record.date == entry.booking_date);
            candidates.push((
                score,
                api::Candidate {
                    record: Some(record.reference.clone()),
                    amount: format_decimal(recorded.abs().amount()),
                    remaining_amount: format_decimal(available.amount()),
                    reference: record.payment_reference.clone(),
                    counterparty: record.counterparty.clone(),
                    date: record.date.clone(),
                    evidence: Vec::new(),
                    evidence_codes: codes,
                },
            ));
        }
        candidates.sort_by(|left, right| {
            right.0.cmp(&left.0).then_with(|| {
                let key = |candidate: &api::Candidate| {
                    candidate
                        .record
                        .as_ref()
                        .map(|record| (record.table_id.clone(), record.row_id.clone()))
                };
                key(&left.1).cmp(&key(&right.1))
            })
        });
        Ok(candidates
            .into_iter()
            .map(|(_, candidate)| candidate)
            .collect())
    }
}

pub(super) async fn suggestions(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    entry_id: &str,
    kind: api::SourceKind,
    query: &str,
) -> Result<api::MatchSuggestions, Status> {
    let (binding_id, entry) = storage::entry(connection, schema, entry_id).await?;
    let binding = storage::binding(connection, schema, &binding_id.to_string()).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    let previous = storage::matches(connection, schema, model::id(entry_id)?).await?;
    let remaining = model::subtract(
        &entry.currency,
        *model::money(model::decimal(&entry.amount)?, &entry.currency)?
            .abs()
            .amount(),
        entry_allocated(&entry.currency, &previous, kind)?,
    )?;
    let index = CandidateIndex::load(connection, schema, role, &binding).await?;
    let mut candidates = index.candidates(&entry, kind, remaining, query)?;
    let ambiguous = candidates.len() > 1;
    candidates.truncate(100);
    Ok(api::MatchSuggestions {
        candidates,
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
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-835979c25c7d")
        })?;
    let source = bindings::source(connection, schema, Some(role), binding, mapping).await?;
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
    let row = bindings::read_record(
        connection,
        &source.table,
        source.table_id,
        model::id(&reference.row_id)?,
    )
    .await?;
    bindings::record(&source, binding, &row)
}

pub(super) fn linked_invoices(
    index: &CandidateIndex,
    payments: &[api::Allocation],
) -> Result<Vec<api::Allocation>, Status> {
    let mut linked = HashMap::<(String, String), api::Allocation>::new();
    for payment in payments {
        let reference = payment
            .record
            .as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-8216e958f6ee"))?;
        let Some(record) = index
            .records
            .iter()
            .find(|record| record.reference == *reference)
        else {
            return Ok(Vec::new());
        };
        let invoices: Vec<_> = index
            .records
            .iter()
            .filter(|invoice| {
                invoice.reference.kind == api::SourceKind::Invoice as i32
                    && invoice.currency == record.currency
                    && record.links.contains(&(
                        invoice.reference.table_id.clone(),
                        invoice.reference.row_id.clone(),
                    ))
            })
            .collect();
        if invoices.len() != 1 {
            return Ok(Vec::new());
        }
        let invoice = invoices[0];
        let allocation = linked
            .entry((
                invoice.reference.table_id.clone(),
                invoice.reference.row_id.clone(),
            ))
            .or_insert(api::Allocation {
                record: Some(invoice.reference.clone()),
                amount: "0".into(),
            });
        allocation.amount = format_decimal(&model::sum(
            &record.currency,
            [
                model::decimal(&allocation.amount)?,
                model::decimal(&payment.amount)?,
            ],
        )?);
    }
    let mut result: Vec<_> = linked.into_values().collect();
    result.sort_by_key(|allocation| {
        allocation
            .record
            .as_ref()
            .map(|record| (record.table_id.clone(), record.row_id.clone()))
    });
    Ok(result)
}

pub(super) async fn confirm(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: api::ConfirmMatchRequest,
) -> Result<api::Match, Status> {
    let kind = model::kind(input.kind)?;
    let purpose = api::MatchPurpose::try_from(input.purpose)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-a66c639a92d9"))?;
    if purpose == api::MatchPurpose::Unspecified
        || (purpose != api::MatchPurpose::Allocation && kind != api::SourceKind::Invoice)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-fdbf18886b1d",
        ));
    }
    let operation = Uuid::parse_str(&input.operation_id)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-ecaa17fc4dd7"))?;
    if (input.allocations.is_empty() && purpose != api::MatchPurpose::NoInvoice)
        || input.allocations.len() > 100
        || input.reason.len() > 2000
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-24d8a980c222",
        ));
    }
    storage::lock(connection, schema).await?;
    let (binding_id, entry) = storage::entry(connection, schema, &input.entry_id).await?;
    let binding = storage::binding(connection, schema, &binding_id.to_string()).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    let hash = crate::digest::sha256_hex(&input.encode_to_vec());
    if let Some(row) = sqlx::query("SELECT request_sha256, decision FROM bank_matches WHERE schema_id = $1 AND operation_id = $2")
        .bind(schema).bind(operation).fetch_optional(&mut *connection).await.map_err(crate::error::internal)? {
        if row.try_get::<String, _>("request_sha256").map_err(crate::error::internal)? != hash { return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-104a0fbdb982")); }
        return storage::decode(&row.try_get::<Vec<u8>, _>("decision").map_err(crate::error::internal)?);
    }
    if !binding
        .sources
        .iter()
        .any(|source| source.kind == kind as i32)
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-9930411ed275",
        ));
    }
    let amount = model::decimal(&entry.amount)?;
    let previous = storage::matches(connection, schema, model::id(&input.entry_id)?).await?;
    let remaining = model::subtract(
        &entry.currency,
        *model::money(amount, &entry.currency)?.abs().amount(),
        entry_allocated(&entry.currency, &previous, kind)?,
    )?;
    if previous.iter().any(|matching| {
        matching.kind == kind as i32
            && matching.state == api::MatchState::Confirmed as i32
            && (matching.purpose == api::MatchPurpose::NoInvoice as i32
                || purpose != api::MatchPurpose::Allocation)
    }) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-aa4cb6b2cdae",
        ));
    }
    if purpose == api::MatchPurpose::NoInvoice {
        if !input.allocations.is_empty() || input.reason.trim().is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-cf6e1009538e",
            ));
        }
        for allocation in previous
            .iter()
            .filter(|matching| {
                matching.kind == api::SourceKind::Payment as i32
                    && matching.state == api::MatchState::Confirmed as i32
            })
            .flat_map(|matching| &matching.allocations)
        {
            let reference = allocation
                .record
                .as_ref()
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-8216e958f6ee"))?;
            let payment =
                current_record(connection, schema, role, &binding, reference, true).await?;
            if payment.links.iter().any(|(table, _)| {
                binding.sources.iter().any(|source| {
                    source.kind == api::SourceKind::Invoice as i32 && &source.table_id == table
                })
            }) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b47ee682cd35",
                ));
            }
        }
    } else {
        model::require_allocation(
            &entry.currency,
            remaining,
            model::allocation_total(&entry.currency, &input.allocations)?,
        )?;
    }
    if purpose == api::MatchPurpose::LinkedInvoice {
        let payments: Vec<_> = previous
            .iter()
            .filter(|matching| {
                matching.kind == api::SourceKind::Payment as i32
                    && matching.state == api::MatchState::Confirmed as i32
            })
            .flat_map(|matching| matching.allocations.clone())
            .collect();
        if !model::money(
            model::allocation_total(&entry.currency, &payments)?,
            &entry.currency,
        )?
        .eq(&model::money(amount, &entry.currency)?.abs())
        .map_err(Status::out_of_range)?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-55d2411ef053",
            ));
        }
        let mut index = CandidateIndex {
            currency: entry.currency.clone(),
            records: Vec::new(),
            allocated: HashMap::new(),
        };
        for payment in &payments {
            let reference = payment
                .record
                .as_ref()
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-8216e958f6ee"))?;
            let current =
                current_record(connection, schema, role, &binding, reference, true).await?;
            if current.reference != *reference {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-9e753418f39c",
                ));
            }
            for (table, row) in &current.links {
                if !binding.sources.iter().any(|source| {
                    source.kind == api::SourceKind::Invoice as i32 && &source.table_id == table
                }) || index.records.iter().any(|record| {
                    record.reference.kind == api::SourceKind::Invoice as i32
                        && &record.reference.table_id == table
                        && &record.reference.row_id == row
                }) {
                    continue;
                }
                let invoice = current_record(
                    connection,
                    schema,
                    role,
                    &binding,
                    &api::RecordReference {
                        kind: api::SourceKind::Invoice as i32,
                        table_id: table.clone(),
                        row_id: row.clone(),
                        version: String::new(),
                    },
                    true,
                )
                .await?;
                index.records.push(invoice);
            }
            if !index
                .records
                .iter()
                .any(|record| record.reference == current.reference)
            {
                index.records.push(current);
            }
        }
        let linked = linked_invoices(&index, &payments)?;
        let mut differs = linked.len() != input.allocations.len();
        for allocation in &input.allocations {
            let amount = model::money(model::decimal(&allocation.amount)?, &entry.currency)?;
            let mut found = false;
            for expected in linked
                .iter()
                .filter(|expected| expected.record == allocation.record)
            {
                found |= model::money(model::decimal(&expected.amount)?, &entry.currency)?
                    .eq(&amount)
                    .map_err(Status::out_of_range)?;
            }
            differs |= !found;
        }
        if differs {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-29a4c7adc741",
            ));
        }
    }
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
        let reference = allocation.record.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-22c235c21a06")
        })?;
        if model::kind(reference.kind)? != kind
            || !seen.insert((&reference.table_id, &reference.row_id))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-210b453641df",
            ));
        }
        let record = current_record(connection, schema, role, &binding, reference, true).await?;
        if record.reference.version != reference.version {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-fe0b0f361173",
            ));
        }
        if record.currency != entry.currency
            || (purpose == api::MatchPurpose::Allocation
                && model::money(record.amount, &record.currency)?.is_negative()
                    != model::money(amount, &entry.currency)?.is_negative())
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-bcb12d737a8e",
            ));
        }
        if purpose == api::MatchPurpose::Allocation {
            let available = model::subtract(
                &record.currency,
                *model::money(record.amount, &record.currency)?
                    .abs()
                    .amount(),
                allocated(connection, schema, reference).await?,
            )?;
            model::require_allocation(
                &entry.currency,
                available,
                model::decimal(&allocation.amount)?,
            )?;
        }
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
        purpose: purpose as i32,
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
        if purpose != api::MatchPurpose::Allocation {
            break;
        }
        let reference = allocation
            .record
            .as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-42a8f7f57ddc"))?;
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-1e82411a917c",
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
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-688010d88614"))?;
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
            if matching.purpose == api::MatchPurpose::NoInvoice as i32 {
                for allocation in matches
                    .iter()
                    .filter(|matching| {
                        matching.kind == api::SourceKind::Payment as i32
                            && matching.state == api::MatchState::Confirmed as i32
                    })
                    .flat_map(|matching| &matching.allocations)
                {
                    let reference = allocation.record.as_ref().ok_or_else(|| {
                        crate::i18n::status(tonic::Code::DataLoss, "server-8216e958f6ee")
                    })?;
                    match current_record(connection, schema, role, binding, reference, false).await
                    {
                        Ok(payment) => {
                            stale |= payment.links.iter().any(|(table, _)| {
                                binding.sources.iter().any(|source| {
                                    source.kind == api::SourceKind::Invoice as i32
                                        && &source.table_id == table
                                })
                            })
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
            if matching.purpose == api::MatchPurpose::LinkedInvoice as i32 {
                let payments: Vec<_> = matches
                    .iter()
                    .filter(|matching| {
                        matching.kind == api::SourceKind::Payment as i32
                            && matching.state == api::MatchState::Confirmed as i32
                    })
                    .flat_map(|matching| matching.allocations.clone())
                    .collect();
                let mut evidence = CandidateIndex {
                    currency: entry.currency.clone(),
                    records: Vec::new(),
                    allocated: HashMap::new(),
                };
                stale |= !model::money(
                    model::allocation_total(&entry.currency, &payments)?,
                    &entry.currency,
                )?
                .eq(&model::money(model::decimal(&entry.amount)?, &entry.currency)?.abs())
                .map_err(Status::out_of_range)?;
                for allocation in payments.iter().chain(matching.allocations.iter()) {
                    let reference = allocation.record.as_ref().ok_or_else(|| {
                        crate::i18n::status(tonic::Code::DataLoss, "server-296494cfeedf")
                    })?;
                    match current_record(connection, schema, role, binding, reference, false).await
                    {
                        Ok(record) => {
                            stale |= record.reference != *reference;
                            if !evidence
                                .records
                                .iter()
                                .any(|existing| existing.reference == record.reference)
                            {
                                evidence.records.push(record);
                            }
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
                let linked = linked_invoices(&evidence, &payments)?;
                stale |= linked.len() != matching.allocations.len();
                for allocation in &matching.allocations {
                    let amount =
                        model::money(model::decimal(&allocation.amount)?, &entry.currency)?;
                    let mut found = false;
                    for expected in linked
                        .iter()
                        .filter(|expected| expected.record == allocation.record)
                    {
                        found |= model::money(model::decimal(&expected.amount)?, &entry.currency)?
                            .eq(&amount)
                            .map_err(Status::out_of_range)?;
                    }
                    stale |= !found;
                }
            }
            for allocation in &matching.allocations {
                let reference = allocation.record.as_ref().ok_or_else(|| {
                    crate::i18n::status(tonic::Code::DataLoss, "server-42a8f7f57ddc")
                })?;
                match current_record(connection, schema, role, binding, reference, false).await {
                    Ok(record) => {
                        stale |= record.reference.version != reference.version
                            || record.currency != entry.currency
                            || (matching.purpose == api::MatchPurpose::Allocation as i32
                                && (model::money(record.amount, &record.currency)?.is_negative()
                                    != model::money(
                                        model::decimal(&entry.amount)?,
                                        &entry.currency,
                                    )?
                                    .is_negative()
                                    || model::money(
                                        allocated(connection, schema, reference).await?,
                                        &record.currency,
                                    )?
                                    .gt(&model::money(record.amount, &record.currency)?.abs())
                                    .map_err(Status::out_of_range)?));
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
        let amount = entry_allocated(&entry.currency, matches, kind)?;
        let total = *model::money(model::decimal(&entry.amount)?, &entry.currency)?
            .abs()
            .amount();
        let amount = model::money(amount, &entry.currency)?;
        let total = model::money(total, &entry.currency)?;
        let state = if stale || amount.gt(&total).map_err(Status::out_of_range)? {
            api::EntryState::Conflict
        } else if amount.eq(&total).map_err(Status::out_of_range)?
            || matches.iter().any(|matching| {
                matching.kind == kind as i32
                    && matching.state == api::MatchState::Confirmed as i32
                    && matching.purpose == api::MatchPurpose::NoInvoice as i32
            })
        {
            api::EntryState::Matched
        } else if amount.is_positive() {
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
        binding.sources[0].revision = "4".into();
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
