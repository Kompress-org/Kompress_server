use crate::column_types::money as amounts;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use rusty_money::iso::Currency;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::model::RecordKey;
use super::{bindings, model, storage};
use crate::column_types::money::{IsoMoney, money_to_proto};
use crate::column_types::stored_money::read_money_pair;

/// The record a stored allocation names; `missing` is the error for one that
/// names none.
fn allocation_key(allocation: &api::Allocation, missing: &'static str) -> Result<RecordKey, Status> {
    RecordKey::parse(
        allocation
            .record
            .as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, missing))?,
    )
}

/// Whether `table` is one of the binding's invoice tables.
fn invoice_table(binding: &api::Binding, table: i64) -> bool {
    binding.sources.iter().any(|source| {
        source.kind == api::SourceKind::Invoice as i32
            && model::id(&source.table_id).is_ok_and(|id| id == table)
    })
}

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

/// Every confirmed allocation of a record, each in the currency it was made in.
pub(super) async fn allocated(
    connection: &mut PgConnection,
    schema: i64,
    record: RecordKey,
) -> Result<Vec<IsoMoney>, Status> {
    let rows = sqlx::query("SELECT allocation.amount, allocation.currency FROM bank_allocations allocation
        JOIN bank_matches matching ON matching.id = allocation.match_id AND matching.schema_id = allocation.schema_id
        WHERE allocation.schema_id = $1 AND allocation.table_id = $2 AND allocation.row_id = $3 AND matching.kind = $4 AND matching.state = $5")
        .bind(schema).bind(record.table_id).bind(record.row_id).bind(record.kind as i32).bind(api::MatchState::Confirmed as i32)
        .fetch_all(connection).await.map_err(crate::error::internal)?;
    rows.iter()
        .map(|row| read_money_pair(row, "amount", "currency"))
        .collect()
}

/// Whether a record has allocations made in a currency it no longer has.
fn currency_conflict<'a>(
    record: &bindings::Record,
    allocations: impl IntoIterator<Item = &'a IsoMoney>,
) -> bool {
    allocations
        .into_iter()
        .any(|allocation| allocation.currency() != record.amount.currency())
}

/// What is left of a record after its allocations. Allocations in another
/// currency are an error: they cannot be counted in the record's currency,
/// and leaving them out would offer money that was already settled.
fn remaining_balance<'a>(
    record: &bindings::Record,
    allocations: impl IntoIterator<Item = &'a IsoMoney> + Clone,
) -> Result<IsoMoney, Status> {
    if currency_conflict(record, allocations.clone()) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-bank-allocation-currency-conflict",
        ));
    }
    amounts::subtract(
        record.amount.abs(),
        amounts::sum(record.currency(), allocations.into_iter().copied())?,
    )
}

pub(super) fn entry_allocated(
    currency: &str,
    matches: &[api::Match],
    kind: api::SourceKind,
) -> Result<IsoMoney, Status> {
    amounts::sum(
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
    pub records: Vec<bindings::Record>,
    /// Confirmed allocation totals per record and currency.
    pub allocated: HashMap<RecordKey, HashMap<&'static Currency, IsoMoney>>,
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
            records.extend(bindings::records(connection, &source).await?);
        }
        let rows = sqlx::query("SELECT matching.kind, allocation.table_id, allocation.row_id, allocation.currency, SUM(allocation.amount) AS amount
            FROM bank_allocations allocation JOIN bank_matches matching ON matching.id = allocation.match_id AND matching.schema_id = allocation.schema_id
            WHERE allocation.schema_id = $1 AND matching.state = $2
            GROUP BY matching.kind, allocation.table_id, allocation.row_id, allocation.currency")
            .bind(schema).bind(api::MatchState::Confirmed as i32).fetch_all(connection).await.map_err(crate::error::internal)?;
        let mut index = Self {
            records,
            allocated: HashMap::new(),
        };
        for row in rows {
            let amount = read_money_pair(&row, "amount", "currency")?;
            index.add_allocation(
                RecordKey {
                    kind: model::kind(row.try_get("kind").map_err(crate::error::internal)?)?,
                    table_id: row.try_get("table_id").map_err(crate::error::internal)?,
                    row_id: row.try_get("row_id").map_err(crate::error::internal)?,
                },
                amount,
            )?;
        }
        Ok(index)
    }

    fn allocations(&self, record: &bindings::Record) -> impl Iterator<Item = &IsoMoney> + Clone {
        self.allocated
            .get(&record.key)
            .into_iter()
            .flat_map(HashMap::values)
    }

    fn add_allocation(&mut self, key: RecordKey, amount: IsoMoney) -> Result<(), Status> {
        let total = self
            .allocated
            .entry(key)
            .or_default()
            .entry(amount.currency())
            .or_insert(amounts::zero(amount.currency().iso_alpha_code)?);
        *total = amounts::add(*total, amount)?;
        Ok(())
    }

    /// A record with allocations in another currency is left to the user, who
    /// reverses those matches first.
    pub fn has_currency_conflict(&self, record: &bindings::Record) -> bool {
        currency_conflict(record, self.allocations(record))
    }

    pub fn remaining(&self, record: &bindings::Record) -> Result<IsoMoney, Status> {
        remaining_balance(record, self.allocations(record))
    }

    /// Counts a confirmed allocation match of `entry`, in the entry's currency.
    pub fn consume(&mut self, entry: &api::Entry, matching: &api::Match) -> Result<(), Status> {
        if matching.purpose != api::MatchPurpose::Allocation as i32
            || matching.state != api::MatchState::Confirmed as i32
        {
            return Ok(());
        }
        for allocation in &matching.allocations {
            self.add_allocation(
                allocation_key(allocation, "server-42a8f7f57ddc")?,
                amounts::read_money_proto_in(allocation.amount.as_ref(), amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code)?,
            )?;
        }
        Ok(())
    }

    pub fn candidates(
        &self,
        entry: &api::Entry,
        kind: api::SourceKind,
        remaining: IsoMoney,
        query: &str,
    ) -> Result<Vec<api::Candidate>, Status> {
        if query.len() > 200 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-9e4ef65036f6",
            ));
        }
        let query = query.trim().to_lowercase();
        let entry_amount = amounts::read_money_proto(entry.amount.as_ref())?;
        let mut candidates = Vec::new();
        for record in self
            .records
            .iter()
            .filter(|record| record.key.kind == kind)
        {
            if record.currency() != amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code || self.has_currency_conflict(record) {
                continue;
            }
            let recorded = record.amount;
            if recorded.is_negative() != entry_amount.is_negative() {
                continue;
            }
            let available = self.remaining(record)?;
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
            let amount = available.eq(&remaining).map_err(crate::error::money)?;
            let searched = !query.is_empty()
                && (record.payment_reference.to_lowercase().contains(&query)
                    || record.counterparty.to_lowercase().contains(&query)
                    || record.key.row_id.to_string() == query);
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
                record.key,
                api::Candidate {
                    record: Some(record.reference()),
                    amount: Some(money_to_proto(&recorded.abs())),
                    remaining_amount: Some(money_to_proto(&available)),
                    reference: record.payment_reference.clone(),
                    counterparty: record.counterparty.clone(),
                    date: record.date.clone(),
                    evidence: Vec::new(),
                    evidence_codes: codes,
                },
            ));
        }
        candidates.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
        Ok(candidates
            .into_iter()
            .map(|(_, _, candidate)| candidate)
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
    let remaining = amounts::subtract(
        amounts::read_money_proto(entry.amount.as_ref())?.abs(),
        entry_allocated(amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code, &previous, kind)?,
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

/// Whether a record still carries the money a confirmed match settled against
/// it. Its other fields may change: amount and currency edits are refused
/// while the match is confirmed, so an edit alone leaves the match standing.
fn settles(
    record: &bindings::Record,
    entry: IsoMoney,
    allocations: Option<&[IsoMoney]>,
) -> Result<bool, Status> {
    if record.amount.currency() != entry.currency() {
        return Ok(false);
    }
    let Some(allocations) = allocations else {
        return Ok(true);
    };
    Ok(record.amount.is_negative() == entry.is_negative()
        && !currency_conflict(record, allocations)
        && !remaining_balance(record, allocations)?.is_negative())
}

pub(super) async fn current_record(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
    key: RecordKey,
    lock: bool,
) -> Result<bindings::Record, Status> {
    let mapping = binding
        .sources
        .iter()
        .find(|mapping| {
            mapping.kind == key.kind as i32
                && model::id(&mapping.table_id).is_ok_and(|id| id == key.table_id)
        })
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
        key.row_id,
    )
    .await?;
    bindings::record(&source, &row)
}

/// An invoice the payments of a bank entry link to, and what they settle of it.
pub(super) struct Linked<'a> {
    pub invoice: &'a bindings::Record,
    pub amount: IsoMoney,
}

impl Linked<'_> {
    pub fn allocation(&self) -> api::Allocation {
        api::Allocation {
            record: Some(self.invoice.reference()),
            amount: Some(money_to_proto(&self.amount)),
        }
    }
}

/// The invoices the payments of a bank entry link to, with the amounts the
/// payments settle, in key order. The payments are in the entry's `currency`.
/// Each payment must link to exactly one invoice, in the same currency, and
/// neither may have a currency conflict; otherwise the links prove nothing
/// and there are none.
pub(super) fn linked_invoices<'a>(
    index: &'a CandidateIndex,
    binding: &api::Binding,
    payments: &[api::Allocation],
    currency: &str,
) -> Result<Vec<Linked<'a>>, Status> {
    let mut linked = BTreeMap::<RecordKey, Linked<'a>>::new();
    let find = |key: RecordKey| {
        index.records.iter().find(|record| {
            record.key == key && record.currency() == currency && !index.has_currency_conflict(record)
        })
    };
    for payment in payments {
        let Some(record) = find(allocation_key(payment, "server-8216e958f6ee")?) else {
            return Ok(Vec::new());
        };
        let links: BTreeSet<_> = record
            .links
            .iter()
            .filter(|(table, _)| invoice_table(binding, *table))
            .collect();
        let [&(table_id, row_id)] = links.into_iter().collect::<Vec<_>>()[..] else {
            return Ok(Vec::new());
        };
        let Some(invoice) = find(RecordKey {
            kind: api::SourceKind::Invoice,
            table_id,
            row_id,
        }) else {
            return Ok(Vec::new());
        };
        let entry = linked.entry(invoice.key).or_insert(Linked {
            invoice,
            amount: amounts::zero(currency)?,
        });
        entry.amount = amounts::add(entry.amount, amounts::read_money_proto_in(payment.amount.as_ref(), currency)?)?;
    }
    Ok(linked.into_values().collect())
}

/// The evidence a linked-invoice split is checked against: the current records
/// of the `payments`, every invoice they link to now, and the allocation
/// history of each. Confirmation and every later revalidation read the same.
async fn link_evidence(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    binding: &api::Binding,
    payments: &[api::Allocation],
    lock: bool,
) -> Result<CandidateIndex, Status> {
    let mut index = CandidateIndex {
        records: Vec::new(),
        allocated: HashMap::new(),
    };
    let mut keys = BTreeSet::new();
    for payment in payments {
        let key = allocation_key(payment, "server-8216e958f6ee")?;
        if !keys.insert(key) {
            continue;
        }
        let current = current_record(connection, schema, role, binding, key, lock).await?;
        for &(table_id, row_id) in &current.links {
            let invoice = RecordKey {
                kind: api::SourceKind::Invoice,
                table_id,
                row_id,
            };
            if invoice_table(binding, table_id) && keys.insert(invoice) {
                let invoice = current_record(connection, schema, role, binding, invoice, lock).await?;
                index.records.push(invoice);
            }
        }
        index.records.push(current);
    }
    for key in keys {
        let allocations = allocated(connection, schema, key).await?;
        for amount in allocations {
            index.add_allocation(key, amount)?;
        }
    }
    Ok(index)
}

/// Whether reading a record failed because it is gone or no longer fits its
/// binding, which makes a match on it stale rather than failing the read.
fn unavailable(error: &Status) -> bool {
    matches!(
        error.code(),
        tonic::Code::NotFound | tonic::Code::FailedPrecondition | tonic::Code::InvalidArgument
    )
}

/// Whether `allocations` split the entry exactly as the payments' links do:
/// the same invoices, each with the same amount.
fn follows_links(
    linked: &[Linked<'_>],
    allocations: &[api::Allocation],
    currency: &str,
    missing: &'static str,
) -> Result<bool, Status> {
    if linked.len() != allocations.len() {
        return Ok(false);
    }
    for allocation in allocations {
        let key = allocation_key(allocation, missing)?;
        let amount = amounts::read_money_proto_in(allocation.amount.as_ref(), currency)?;
        let Some(expected) = linked.iter().find(|linked| linked.invoice.key == key) else {
            return Ok(false);
        };
        if !expected.amount.eq(&amount).map_err(crate::error::money)? {
            return Ok(false);
        }
    }
    Ok(true)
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
    let currency = amounts::read_money_proto(entry.amount.as_ref())?
        .currency()
        .iso_alpha_code;
    let mut allocations = input
        .allocations
        .iter()
        .map(|allocation| {
            let reference = allocation.record.as_ref().ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-22c235c21a06")
            })?;
            // Stored and returned in the padded form, whatever the client typed.
            let amount = amounts::read_money_proto_in(allocation.amount.as_ref(), currency)?;
            Ok((
                RecordKey::parse(reference)?,
                api::Allocation {
                    record: allocation.record.clone(),
                    amount: Some(money_to_proto(&amount)),
                },
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    allocations.sort_by_key(|(key, _)| *key);
    let amount = amounts::read_money_proto(entry.amount.as_ref())?;
    let previous = storage::matches(connection, schema, model::id(&input.entry_id)?).await?;
    let remaining = amounts::subtract(
        amount.abs(),
        entry_allocated(amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code, &previous, kind)?,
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
            let key = allocation_key(allocation, "server-8216e958f6ee")?;
            let payment = current_record(connection, schema, role, &binding, key, true).await?;
            if payment
                .links
                .iter()
                .any(|(table, _)| invoice_table(&binding, *table))
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b47ee682cd35",
                ));
            }
        }
    } else {
        model::require_allocation(
            remaining,
            model::allocation_total(amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code, &input.allocations)?,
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
        if !model::allocation_total(amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code, &payments)?
            .eq(&amount.abs())
            .map_err(crate::error::money)?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-55d2411ef053",
            ));
        }
        let index = link_evidence(connection, schema, role, &binding, &payments, true).await?;
        let linked = linked_invoices(&index, &binding, &payments, amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code)?;
        if !follows_links(
            &linked,
            &input.allocations,
            amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code,
            "server-22c235c21a06",
        )? {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-29a4c7adc741",
            ));
        }
    }
    let mut seen = HashSet::new();
    for (key, allocation) in &allocations {
        if key.kind != kind || !seen.insert(*key) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-210b453641df",
            ));
        }
        let record = current_record(connection, schema, role, &binding, *key, true).await?;
        let shown = allocation
            .record
            .as_ref()
            .and_then(|reference| model::id(&reference.revision).ok());
        if shown != Some(record.revision) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-fe0b0f361173",
            ));
        }
        if record.currency() != amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code
            || (purpose == api::MatchPurpose::Allocation
                && record.amount.is_negative() != amount.is_negative())
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-bcb12d737a8e",
            ));
        }
        if purpose == api::MatchPurpose::Allocation {
            let available =
                remaining_balance(&record, &allocated(connection, schema, *key).await?)?;
            model::require_allocation(
                available,
                amounts::read_money_proto_in(allocation.amount.as_ref(), currency)?,
            )?;
        }
    }
    let mut matching = api::Match {
        entry_id: input.entry_id.clone(),
        kind: kind as i32,
        allocations: allocations
            .iter()
            .map(|(_, allocation)| allocation.clone())
            .collect(),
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
    for (key, allocation) in &allocations {
        if purpose != api::MatchPurpose::Allocation {
            break;
        }
        let revision = allocation
            .record
            .as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-42a8f7f57ddc"))?
            .revision
            .as_str();
        let amount = amounts::read_money_proto_in(allocation.amount.as_ref(), currency)?;
        sqlx::query("INSERT INTO bank_allocations (match_id, schema_id, table_id, row_id, revision, amount, currency) VALUES ($1, $2, $3, $4, $5, $6, $7)")
            .bind(id).bind(schema).bind(key.table_id).bind(key.row_id).bind(model::id(revision)?)
            .bind(*amount.amount()).bind(amount.currency().iso_alpha_code)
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
                    let key = allocation_key(allocation, "server-8216e958f6ee")?;
                    match current_record(connection, schema, role, binding, key, false).await {
                        Ok(payment) => {
                            stale |= payment
                                .links
                                .iter()
                                .any(|(table, _)| invoice_table(binding, *table))
                        }
                        Err(error) if unavailable(&error) => stale = true,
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
                stale |= !model::allocation_total(amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code, &payments)?
                    .eq(&amounts::read_money_proto(entry.amount.as_ref())?.abs())
                    .map_err(crate::error::money)?;
                match link_evidence(connection, schema, role, binding, &payments, false).await {
                    Ok(evidence) => {
                        let linked = linked_invoices(&evidence, binding, &payments, amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code)?;
                        stale |= !follows_links(
                            &linked,
                            &matching.allocations,
                            amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code,
                            "server-296494cfeedf",
                        )?;
                    }
                    Err(error) if unavailable(&error) => stale = true,
                    Err(error) => return Err(error),
                }
            }
            for allocation in &matching.allocations {
                let key = allocation_key(allocation, "server-42a8f7f57ddc")?;
                match current_record(connection, schema, role, binding, key, false).await {
                    Ok(record) => {
                        let allocated = if matching.purpose
                            == api::MatchPurpose::Allocation as i32
                        {
                            Some(allocated(connection, schema, key).await?)
                        } else {
                            None
                        };
                        stale |= !settles(
                            &record,
                            amounts::read_money_proto(entry.amount.as_ref())?,
                            allocated.as_deref(),
                        )?;
                    }
                    Err(error) if unavailable(&error) => stale = true,
                    Err(error) => return Err(error),
                }
            }
        }
        let amount = entry_allocated(amounts::read_money_proto(entry.amount.as_ref())?.currency().iso_alpha_code, matches, kind)?;
        let total = amounts::read_money_proto(entry.amount.as_ref())?.abs();
        let state = if stale || amount.gt(&total).map_err(crate::error::money)? {
            api::EntryState::Conflict
        } else if amount.eq(&total).map_err(crate::error::money)?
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
        binding.ledger_opening_balance = Some(proto("100", "EUR"));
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

    fn invoice(amount: &str, currency: &str) -> bindings::Record {
        bindings::Record {
            key: key(),
            revision: 4,
            amount: amounts::money(amount, currency).unwrap(),
            date: "2026-09-01".into(),
            payment_reference: "FA-001".into(),
            counterparty: String::new(),
            links: Vec::new(),
        }
    }

    #[test]
    fn edited_record_keeps_its_match_while_it_carries_the_settled_money() {
        let paid = [amounts::money("100", "EUR").unwrap()];
        let paid = Some(paid.as_slice());
        let entry = amounts::money("100", "EUR").unwrap();
        assert!(settles(&invoice("100", "EUR"), entry, paid).unwrap());
        assert!(settles(&invoice("150", "EUR"), entry, paid).unwrap());
        assert!(settles(&invoice("100", "EUR"), entry, None).unwrap());
        assert!(!settles(&invoice("80", "EUR"), entry, paid).unwrap());
        assert!(!settles(&invoice("-100", "EUR"), entry, paid).unwrap());
        assert!(!settles(&invoice("100", "USD"), entry, paid).unwrap());
        assert!(!settles(&invoice("100", "USD"), entry, None).unwrap());
        let mixed = [
            amounts::money("40", "EUR").unwrap(),
            amounts::money("20", "USD").unwrap(),
        ];
        assert!(!settles(&invoice("100", "USD"), entry, Some(mixed.as_slice())).unwrap());
    }

    fn entry(currency: &str) -> api::Entry {
        api::Entry {
            id: "1".into(),
            amount: Some(common::proto::komp_ac::common::Money { amount: "60".into(), currency: currency.into() }),
            reference: "FA-001".into(),
            ..Default::default()
        }
    }

    fn key() -> RecordKey {
        RecordKey {
            kind: api::SourceKind::Invoice,
            table_id: 1,
            row_id: 2,
        }
    }

    /// A binding whose invoices live in the table of `key()`.
    fn binding() -> api::Binding {
        api::Binding {
            sources: vec![api::SourceBinding {
                kind: api::SourceKind::Invoice as i32,
                table_id: key().table_id.to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn payment(links: Vec<(i64, i64)>) -> bindings::Record {
        bindings::Record {
            key: RecordKey {
                kind: api::SourceKind::Payment,
                table_id: 3,
                row_id: 4,
            },
            revision: 7,
            amount: amounts::money("40", "EUR").unwrap(),
            date: "2026-09-01".into(),
            payment_reference: String::new(),
            counterparty: String::new(),
            links,
        }
    }

    fn proto(amount: &str, currency: &str) -> common::proto::komp_ac::common::Money {
        common::proto::komp_ac::common::Money {
            amount: amount.into(),
            currency: currency.into(),
        }
    }

    fn totals(amounts: &[IsoMoney]) -> HashMap<&'static Currency, IsoMoney> {
        amounts
            .iter()
            .map(|amount| (amount.currency(), *amount))
            .collect()
    }

    #[test]
    fn changing_invoice_currency_never_relabels_existing_allocations() {
        let paid = amounts::money("40", "EUR").unwrap();
        let mut index = CandidateIndex {
            records: vec![invoice("100", "USD")],
            allocated: HashMap::from([(key(), totals(&[paid]))]),
        };
        let usd = amounts::money("60", "USD").unwrap();
        assert!(index.has_currency_conflict(&index.records[0]));
        assert_eq!(
            index.remaining(&index.records[0]).unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert!(remaining_balance(&index.records[0], &[paid]).is_err());
        assert!(index
            .candidates(&entry("USD"), api::SourceKind::Invoice, usd, "")
            .unwrap()
            .is_empty());

        index.allocated.remove(&key());
        assert_eq!(
            index.remaining(&index.records[0]).unwrap(),
            amounts::money("100", "USD").unwrap()
        );
        assert_eq!(
            index
                .candidates(&entry("USD"), api::SourceKind::Invoice, usd, "")
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn allocations_across_bank_entries_keep_the_exact_remaining_balance() {
        let mut index = CandidateIndex {
            records: vec![invoice("100", "EUR")],
            allocated: HashMap::from([(
                key(),
                totals(&[amounts::money("40", "EUR").unwrap()]),
            )]),
        };
        let matching = api::Match {
            purpose: api::MatchPurpose::Allocation as i32,
            state: api::MatchState::Confirmed as i32,
            allocations: vec![api::Allocation {
                record: Some(index.records[0].reference()),
                amount: Some(proto("0.10000000000000000001", "EUR")),
            }],
            ..Default::default()
        };
        index.consume(&entry("EUR"), &matching).unwrap();
        assert_eq!(index.allocated[&key()].len(), 1);
        assert_eq!(
            index.allocated[&key()][&index.records[0].amount.currency()],
            amounts::money("40.10000000000000000001", "EUR").unwrap()
        );
        let remaining = index.remaining(&index.records[0]).unwrap();
        assert_eq!(
            remaining,
            amounts::money("59.89999999999999999999", "EUR").unwrap()
        );
        let candidates = index
            .candidates(&entry("EUR"), api::SourceKind::Invoice, remaining, "")
            .unwrap();
        assert_eq!(
            candidates[0].remaining_amount,
            Some(proto("59.89999999999999999999", "EUR"))
        );
    }

    #[test]
    fn mixed_currency_history_blocks_only_that_record() {
        let mut other = invoice("100", "USD");
        other.key.row_id = 3;
        let index = CandidateIndex {
            records: vec![invoice("100", "USD"), other],
            allocated: HashMap::from([(
                key(),
                totals(&[
                    amounts::money("40", "EUR").unwrap(),
                    amounts::money("20", "USD").unwrap(),
                ]),
            )]),
        };
        for currency in ["EUR", "USD"] {
            assert!(index.remaining(&invoice("100", currency)).is_err());
        }
        let candidates = index
            .candidates(
                &entry("USD"),
                api::SourceKind::Invoice,
                amounts::money("60", "USD").unwrap(),
                "",
            )
            .unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(
            RecordKey::parse(candidates[0].record.as_ref().unwrap()).unwrap(),
            RecordKey { row_id: 3, ..key() }
        );
    }

    #[test]
    fn automatic_allocations_use_the_entry_currency_and_skip_reversed_matches() {
        let mut index = CandidateIndex {
            records: vec![invoice("100", "USD")],
            allocated: HashMap::new(),
        };
        let mut matching = api::Match {
            purpose: api::MatchPurpose::Allocation as i32,
            state: api::MatchState::Reversed as i32,
            allocations: vec![api::Allocation {
                record: Some(index.records[0].reference()),
                amount: Some(proto("40", "EUR")),
            }],
            ..Default::default()
        };
        index.consume(&entry("EUR"), &matching).unwrap();
        assert!(index.allocated.is_empty());
        matching.state = api::MatchState::Confirmed as i32;
        index.consume(&entry("EUR"), &matching).unwrap();
        assert!(index.has_currency_conflict(&index.records[0]));
        assert!(index.remaining(&index.records[0]).is_err());
        index.consume(&entry("EUR"), &matching).unwrap();
        matching.allocations[0].amount = Some(proto("30", "USD"));
        index.consume(&entry("USD"), &matching).unwrap();
        assert_eq!(
            index.allocated[&key()],
            totals(&[
                amounts::money("80", "EUR").unwrap(),
                amounts::money("30", "USD").unwrap(),
            ])
        );
        assert!(index.has_currency_conflict(&index.records[0]));
    }

    #[test]
    fn zero_foreign_currency_total_still_blocks_the_record() {
        let index = CandidateIndex {
            records: vec![invoice("100", "USD")],
            allocated: HashMap::from([(
                key(),
                totals(&[amounts::money("0", "EUR").unwrap()]),
            )]),
        };
        assert!(index.has_currency_conflict(&index.records[0]));
        assert_eq!(
            index.remaining(&index.records[0]).unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[test]
    fn consuming_an_allocation_rejects_total_overflow() {
        let maximum = amounts::money("79228162514264337593543950335", "EUR").unwrap();
        let mut index = CandidateIndex {
            records: vec![invoice("100", "EUR")],
            allocated: HashMap::from([(key(), totals(&[maximum]))]),
        };
        let matching = api::Match {
            purpose: api::MatchPurpose::Allocation as i32,
            state: api::MatchState::Confirmed as i32,
            allocations: vec![api::Allocation {
                record: Some(index.records[0].reference()),
                amount: Some(proto("1", "EUR")),
            }],
            ..Default::default()
        };
        assert_eq!(
            index.consume(&entry("EUR"), &matching).unwrap_err().code(),
            tonic::Code::OutOfRange
        );
        assert_eq!(index.allocated[&key()], totals(&[maximum]));
    }

    #[test]
    fn linked_invoice_evidence_cannot_relabel_a_bank_payment() {
        let invoice = invoice("100", "USD");
        let payment = bindings::Record {
            key: RecordKey {
                kind: api::SourceKind::Payment,
                table_id: 3,
                row_id: 4,
            },
            revision: 1,
            amount: amounts::money("40", "USD").unwrap(),
            date: "2026-09-01".into(),
            payment_reference: String::new(),
            counterparty: String::new(),
            links: vec![invoice.key.link()],
        };
        let allocation = api::Allocation {
            record: Some(payment.reference()),
            amount: Some(proto("40", "USD")),
        };
        let index = CandidateIndex {
            records: vec![invoice, payment],
            allocated: HashMap::new(),
        };
        let payments = std::slice::from_ref(&allocation);
        assert!(linked_invoices(&index, &binding(), payments, "EUR").unwrap().is_empty());
        let linked = linked_invoices(&index, &binding(), payments, "USD").unwrap();
        assert_eq!(linked[0].allocation().amount, Some(proto("40.00", "USD")));
        assert_eq!(linked[0].invoice.key, key());
    }

    #[test]
    fn edits_never_break_the_link_between_a_payment_and_its_invoice() {
        let invoice = invoice("100", "EUR");
        let payment = payment(vec![invoice.key.link()]);
        // Both records were edited after the matches were confirmed.
        let confirmed_payment = api::Allocation {
            record: Some(payment.key.reference(1)),
            amount: Some(proto("40", "EUR")),
        };
        let confirmed_invoice = api::Allocation {
            record: Some(invoice.key.reference(1)),
            amount: Some(proto("40", "EUR")),
        };
        let index = CandidateIndex {
            records: vec![invoice, payment],
            allocated: HashMap::new(),
        };
        let linked = linked_invoices(&index, &binding(), &[confirmed_payment], "EUR").unwrap();
        assert_eq!(linked.len(), 1);
        assert!(follows_links(&linked, std::slice::from_ref(&confirmed_invoice), "EUR", "missing").unwrap());
        let mut changed = confirmed_invoice;
        changed.amount = Some(proto("30", "EUR"));
        assert!(!follows_links(&linked, &[changed], "EUR", "missing").unwrap());
    }

    #[test]
    fn a_payment_proves_its_invoice_only_while_it_links_to_exactly_that_one() {
        let first = invoice("100", "EUR");
        let second = RecordKey { row_id: 3, ..key() };
        let customer = (9, 1);
        let records = |links: Vec<(i64, i64)>, extra: bool| {
            let mut records = vec![payment(links), invoice("100", "EUR")];
            if extra {
                let mut other = invoice("100", "EUR");
                other.key = second;
                records.push(other);
            }
            CandidateIndex {
                records,
                allocated: HashMap::new(),
            }
        };
        let confirmed = api::Allocation {
            record: Some(payment(Vec::new()).reference()),
            amount: Some(proto("40", "EUR")),
        };
        let split = api::Allocation {
            record: Some(first.reference()),
            amount: Some(proto("40", "EUR")),
        };
        let follows = |index: &CandidateIndex| {
            let linked = linked_invoices(index, &binding(), std::slice::from_ref(&confirmed), "EUR").unwrap();
            follows_links(&linked, std::slice::from_ref(&split), "EUR", "missing").unwrap()
        };
        // Links to tables that hold no invoices are not evidence.
        assert!(follows(&records(vec![first.key.link(), customer], false)));
        // A second invoice makes the evidence ambiguous, loaded or not.
        assert!(!follows(&records(vec![first.key.link(), second.link()], true)));
        assert!(!follows(&records(vec![first.key.link(), second.link()], false)));
        // Removed or redirected links no longer prove the recorded split.
        assert!(!follows(&records(Vec::new(), true)));
        assert!(!follows(&records(vec![second.link()], true)));
    }

    #[test]
    fn mixed_currency_history_hides_linked_invoice_evidence() {
        let paid = amounts::money("40", "USD").unwrap();
        let paying = payment(vec![key().link()]);
        let confirmed = api::Allocation {
            record: Some(paying.reference()),
            amount: Some(proto("40", "EUR")),
        };
        let linked = |allocated| {
            let index = CandidateIndex {
                records: vec![invoice("100", "EUR"), payment(vec![key().link()])],
                allocated,
            };
            linked_invoices(&index, &binding(), std::slice::from_ref(&confirmed), "EUR")
                .unwrap()
                .len()
        };
        assert_eq!(linked(HashMap::new()), 1);
        assert_eq!(linked(HashMap::from([(key(), totals(&[paid]))])), 0);
        assert_eq!(linked(HashMap::from([(paying.key, totals(&[paid]))])), 0);
    }
}
