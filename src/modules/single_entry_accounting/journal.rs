use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::model::{self, Entry, StoredChoice};
use super::storage::{self, Operation, RequestKey, Source};

#[derive(Default)]
pub(super) struct Settlement {
    pub obligation_id: Option<i64>,
    pub amount: Decimal,
    pub amount_eur: Decimal,
    pub allocations: Vec<api::Allocation>,
}

pub(super) async fn post(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::PostEntryRequest,
) -> Result<api::JournalEntry, Status> {
    let key = RequestKey::new(&request.request_key, Operation::PostEntry, &request, actor)?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::entry(connection, schema, id).await;
    }
    let input = request
        .entry
        .ok_or_else(|| Status::invalid_argument("An entry is required"))?;
    if !input.obligation_id.is_empty() || input.kind == api::EntryKind::NoncashSettlement as i32 {
        return Err(Status::invalid_argument(
            "Use the settlement operation to pay a receivable or payable",
        ));
    }
    let entry = prepare(connection, schema, &input).await?;
    let source = storage::validate_source(connection, schema, role, input.source.as_ref()).await?;
    let id = insert(
        connection,
        schema,
        actor,
        &entry,
        source,
        None,
        &Settlement::default(),
    )
    .await?;
    key.complete(connection, schema, id).await?;
    storage::entry(connection, schema, id).await
}

pub(super) async fn prepare(
    connection: &mut PgConnection,
    schema: i64,
    input: &api::JournalEntry,
) -> Result<Entry, Status> {
    let period =
        storage::open_period(connection, schema, model::id(&input.period_id, "period")?).await?;
    let account = match model::optional_id(&input.cash_account_id, "cash account")? {
        Some(id) => {
            Some(storage::cash_account(connection, schema, id, Some(period.ends_on)).await?)
        }
        None => None,
    };
    let entry = Entry::parse(
        input,
        account
            .as_ref()
            .map_or("EUR", |account| account.currency.as_str()),
        period.starts_on,
        period.ends_on,
    )?;
    if entry.kind == api::EntryKind::OpeningBalance {
        let previous: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_periods WHERE schema_id = $1 AND starts_on < $2)")
            .bind(schema).bind(period.starts_on.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        let opened: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM single_entry_journal entry WHERE entry.schema_id = $1 AND entry.cash_account_id = $2 AND entry.kind = 'opening_balance'
                AND NOT EXISTS (SELECT 1 FROM single_entry_journal reversal WHERE reversal.schema_id = entry.schema_id AND reversal.reverses_entry_id = entry.id))",
        ).bind(schema).bind(entry.cash_account_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if previous || opened {
            return Err(Status::failed_precondition(
                "Opening balances are entered once in the initial period; later periods carry existing balances forward",
            ));
        }
    }
    if entry.kind == api::EntryKind::OpeningTransfer {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM single_entry_periods WHERE schema_id = $1 AND starts_on < $2)
                 OR EXISTS (SELECT 1 FROM single_entry_journal entry WHERE entry.schema_id = $1 AND entry.kind = 'opening_transfer'
                     AND entry.transfer_reference = $3
                     AND NOT EXISTS (SELECT 1 FROM single_entry_journal reversal WHERE reversal.schema_id = entry.schema_id AND reversal.reverses_entry_id = entry.id))",
        ).bind(schema).bind(period.starts_on.to_sqlx()).bind(&entry.transfer_reference)
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if exists { return Err(Status::failed_precondition("Enter each opening transfer once in the initial period; use a reversal to correct it")); }
    }
    if entry.kind == api::EntryKind::CurrencyRevaluation {
        let account = account
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("Select an account to revalue"))?;
        let expected = model::subtract(model::converted(
            model::decimal(&account.balance, "account balance")?,
            &account.currency,
            entry.exchange_rate,
        )?, model::eur(&account.balance_eur)?)?;
        let expected_money = model::money(expected, "EUR")?;
        if !model::money(entry.amount_eur, "EUR")?.eq(&expected_money).map_err(Status::out_of_range)? {
            return Err(Status::invalid_argument(
                "The revaluation amount must equal the closing-rate value less the recorded EUR balance",
            ));
        }
        let valid_category = if expected_money.is_positive() {
            api::TaxCategory::OtherTaxableIncome
        } else {
            api::TaxCategory::OtherDeductibleExpense
        };
        if (!expected.is_zero() && (entry.allocations.len() != 1
            || entry.allocations[0].category != valid_category
            || !model::money(entry.allocations[0].amount, "EUR")?.eq(&expected_money.abs()).map_err(Status::out_of_range)?))
            || (expected.is_zero() && !entry.allocations.is_empty())
        {
            return Err(Status::invalid_argument(
                "A currency gain is other taxable income; a currency loss is other deductible expense",
            ));
        }
    }
    if matches!(
        entry.kind,
        api::EntryKind::TransferIn | api::EntryKind::TransferOut
    ) {
        let counterparts: Vec<(String, i64)> = sqlx::query_as(
            "SELECT entry.kind, entry.cash_account_id FROM single_entry_journal entry
             WHERE entry.schema_id = $1 AND entry.transfer_reference = $2 AND entry.reverses_entry_id IS NULL
               AND entry.kind IN ('transfer_out', 'transfer_in')
               AND NOT EXISTS (SELECT 1 FROM single_entry_journal reversal WHERE reversal.schema_id = entry.schema_id AND reversal.reverses_entry_id = entry.id)",
        ).bind(schema).bind(&entry.transfer_reference).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        if counterparts.len() > 1
            || counterparts.iter().any(|(kind, account)| {
                kind == entry.kind.storage() || Some(*account) == entry.cash_account_id
            })
        {
            return Err(Status::invalid_argument(
                "A transfer reference must identify one outgoing and one incoming movement between different accounts",
            ));
        }
    }
    Ok(entry)
}

pub(super) async fn insert(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    entry: &Entry,
    source: Option<Source>,
    reverses: Option<i64>,
    settlement: &Settlement,
) -> Result<i64, Status> {
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO single_entry_journal
           (schema_id, period_id, booked_on, document_number, description, kind, cash_account_id, amount, amount_eur,
            exchange_rate, exchange_rate_evidence, transfer_reference, reverses_entry_id, obligation_id,
            obligation_amount, obligation_amount_eur, obligation_allocations, source_table_id, source_record_id, source_revision, created_by,
            closes_entry_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22) RETURNING id",
    ).bind(schema).bind(entry.period_id).bind(entry.booked_on.to_sqlx()).bind(&entry.document_number).bind(&entry.description)
        .bind(entry.kind.storage()).bind(entry.cash_account_id).bind(entry.amount).bind(entry.amount_eur).bind(entry.exchange_rate)
        .bind(&entry.exchange_rate_evidence).bind(&entry.transfer_reference).bind(reverses).bind(settlement.obligation_id)
        .bind(settlement.amount).bind(settlement.amount_eur).bind(serde_json::to_value(&settlement.allocations).map_err(crate::error::internal)?)
        .bind(source.map(|value| value.table)).bind(source.map(|value| value.record)).bind(source.map(|value| value.revision)).bind(actor)
        .bind(entry.closes_entry_id)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    for allocation in &entry.allocations {
        sqlx::query("INSERT INTO single_entry_allocations (schema_id, entry_id, category, amount_eur) VALUES ($1, $2, $3, $4)")
            .bind(schema).bind(id).bind(allocation.category.storage()).bind(allocation.amount).execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    if let Some(account) = entry.cash_account_id {
        guard_cash_balance(connection, schema, account).await?;
    }
    if let Some(obligation) = settlement.obligation_id {
        super::obligations::guard_balance(connection, schema, obligation).await?;
        sqlx::query("UPDATE single_entry_obligations SET revision = revision + 1 WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(obligation).execute(&mut *connection).await.map_err(crate::error::internal)?;
        super::obligations::record_revision(connection, schema, obligation, actor).await?;
    }
    Ok(id)
}

async fn guard_cash_balance(
    connection: &mut PgConnection,
    schema: i64,
    account_id: i64,
) -> Result<(), Status> {
    let account = storage::cash_account(connection, schema, account_id, None).await?;
    if model::choice::<api::CashAccountKind>(account.kind, "cash account kind")?
        != api::CashAccountKind::Cash
    {
        return Ok(());
    }
    let negative: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM (
            SELECT SUM(amount) OVER (ORDER BY booked_on, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS balance
            FROM single_entry_journal WHERE schema_id = $1 AND cash_account_id = $2
         ) balances WHERE balance < 0)",
    ).bind(schema).bind(account_id).fetch_one(connection).await.map_err(crate::error::internal)?;
    if negative {
        return Err(Status::failed_precondition(
            "The cash account would have a negative balance; review the opening balance and transaction dates",
        ));
    }
    Ok(())
}

pub(super) async fn reverse(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::ReverseEntryRequest,
) -> Result<api::JournalEntry, Status> {
    let key = RequestKey::new(
        &request.request_key,
        Operation::ReverseEntry,
        &request,
        actor,
    )?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::entry(connection, schema, id).await;
    }
    let original_id = model::id(&request.entry_id, "entry")?;
    let original = storage::entry(connection, schema, original_id).await?;
    if !original.closes_entry_id.is_empty() {
        return Err(Status::failed_precondition(
            "Reverse the settlement this closing operation belongs to",
        ));
    }
    let booked_on = model::date(&request.booked_on, "correction date")?;
    let document = model::text(&request.document_number, "correction document number", true, 256)?;
    let reason = model::text(&request.reason, "correction reason", true, 4096)?;
    let id = reverse_one(connection, schema, actor, original, booked_on, &document, &reason).await?;
    let closing: Option<i64> = sqlx::query_scalar("SELECT id FROM single_entry_journal WHERE schema_id = $1 AND closes_entry_id = $2")
        .bind(schema).bind(original_id).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    if let Some(closing) = closing {
        // The closing operation of a reversed settlement is corrected on the
        // closing date of the period that contains the correction.
        let ends_on = storage::require_open_date(connection, schema, booked_on).await?.ends_on;
        let closing = storage::entry(connection, schema, closing).await?;
        reverse_one(connection, schema, actor, closing, ends_on, &document, &reason).await?;
    }
    key.complete(connection, schema, id).await?;
    storage::entry(connection, schema, id).await
}

async fn reverse_one(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    original: api::JournalEntry,
    booked_on: jiff::civil::Date,
    document: &str,
    reason: &str,
) -> Result<i64, Status> {
    let original_id = model::id(&original.id, "entry")?;
    let kind: api::EntryKind = model::choice(original.kind, "entry kind")?;
    if kind == api::EntryKind::Reversal {
        return Err(Status::invalid_argument(
            "A reversal cannot itself be reversed",
        ));
    }
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_journal WHERE schema_id = $1 AND reverses_entry_id = $2)")
        .bind(schema).bind(original_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if exists {
        return Err(Status::failed_precondition(
            "This entry has already been reversed",
        ));
    }
    let linked: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_register_movements WHERE schema_id = $1 AND journal_entry_id = $2)")
        .bind(schema).bind(original_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if linked {
        return Err(Status::failed_precondition(
            "Correct this entry through its auxiliary register so the asset value and tax adjustment stay together",
        ));
    }
    if booked_on < model::date(&original.booked_on, "original booking date")? {
        return Err(Status::invalid_argument(
            "A correction cannot precede the original transaction",
        ));
    }
    let period = storage::require_open_date(connection, schema, booked_on).await?;
    if matches!(
        kind,
        api::EntryKind::ClosingAdjustment | api::EntryKind::CurrencyRevaluation
    ) && booked_on != period.ends_on
    {
        return Err(Status::invalid_argument(
            "Correct closing operations on the closing date of an open period",
        ));
    }
    let row = sqlx::query("SELECT entry.obligation_amount, entry.obligation_amount_eur, entry.obligation_allocations,
            entry.source_table_id, entry.source_record_id, entry.source_revision,
            COALESCE(account.currency, 'EUR') AS currency, COALESCE(obligation.currency, 'EUR') AS obligation_currency
         FROM single_entry_journal entry
         LEFT JOIN single_entry_cash_accounts account ON account.schema_id = entry.schema_id AND account.id = entry.cash_account_id
         LEFT JOIN single_entry_obligations obligation ON obligation.schema_id = entry.schema_id AND obligation.id = entry.obligation_id
         WHERE entry.schema_id = $1 AND entry.id = $2")
        .bind(schema).bind(original_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    let principal: Vec<api::Allocation> =
        serde_json::from_value(storage::field(&row, "obligation_allocations")?)
            .map_err(crate::error::internal)?;
    let currency: String = storage::field(&row, "currency")?;
    let obligation_currency: String = storage::field(&row, "obligation_currency")?;
    let settlement = Settlement {
        obligation_id: model::optional_id(&original.obligation_id, "obligation")?,
        amount: model::negate(storage::amount(&row, "obligation_amount")?, &obligation_currency)?,
        amount_eur: model::negate(storage::amount(&row, "obligation_amount_eur")?, "EUR")?,
        allocations: model::allocations(&principal)?
            .iter()
            .map(|allocation| {
                Ok(model::Allocation {
                    category: allocation.category,
                    amount: model::negate(allocation.amount, "EUR")?,
                }.to_proto())
            })
            .collect::<Result<_, Status>>()?,
    };
    let source = original
        .source
        .as_ref()
        .map(|source| {
            Ok::<Source, Status>(Source {
                table: model::id(&source.table_id, "source table")?,
                record: model::id(&source.record_id, "source record")?,
                revision: model::id(&source.revision, "source revision")?,
            })
        })
        .transpose()?;
    let entry = Entry {
        period_id: period.id,
        booked_on,
        document_number: document.into(),
        description: reason.into(),
        kind: api::EntryKind::Reversal,
        cash_account_id: model::optional_id(&original.cash_account_id, "cash account")?,
        amount: model::negate(model::decimal(&original.amount, "original amount")?, &currency)?,
        amount_eur: model::negate(model::eur(&original.amount_eur)?, "EUR")?,
        exchange_rate: model::decimal(&original.exchange_rate, "exchange rate")?,
        exchange_rate_evidence: original.exchange_rate_evidence,
        allocations: model::allocations(&original.allocations)?
            .into_iter()
            .map(|allocation| Ok(model::Allocation {
                category: allocation.category,
                amount: model::negate(allocation.amount, "EUR")?,
            }))
            .collect::<Result<_, Status>>()?,
        transfer_reference: original.transfer_reference,
        closes_entry_id: None,
    };
    let id = insert(
        connection,
        schema,
        actor,
        &entry,
        source,
        Some(original_id),
        &settlement,
    )
    .await?;
    Ok(id)
}
