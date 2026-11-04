use crate::column_types::money as amounts;
use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::model;
use super::posting::{Flow, Kind, Line, Plan, Posting, Target};
use super::storage::{self, Operation, Period, RequestKey, Source};

#[derive(Clone, Copy)]
pub(super) struct Conversion {
    pub evidence_id: i64,
    pub table_definition_id: i64,
}

/// The header of a posting the engine writes.
pub(super) struct Header {
    pub period_id: i64,
    pub booked_on: Date,
    pub document_number: String,
    pub description: String,
    pub kind: Kind,
    pub exchange_rate: Option<Decimal>,
    pub exchange_rate_evidence: String,
    pub conversion: Option<Conversion>,
    pub reverses: Option<i64>,
    pub corrects: Option<i64>,
    pub closes: Option<i64>,
}

pub(super) async fn post(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::PostRequest,
) -> Result<api::Posting, Status> {
    post_correcting(connection, schema, role, actor, request, None).await
}

pub(super) async fn post_correcting(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::PostRequest,
    corrects: Option<i64>,
) -> Result<api::Posting, Status> {
    let key = RequestKey::new(&request.request_key, Operation::Post, &request, actor)?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::posting(connection, schema, id).await;
    }
    let input = request
        .posting
        .ok_or_else(|| Status::invalid_argument("A posting is required"))?;
    let id = record_correcting(connection, schema, role, actor, &input, None, corrects).await?;
    key.complete(connection, schema, id).await?;
    storage::posting(connection, schema, id).await
}

/// Validates and writes an ordinary, opening or closing posting. Obligation
/// lines without an item id refer to `new_obligation`, the receivable or
/// payable recorded together with the posting.
pub(super) async fn record(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: &api::Posting,
    new_obligation: Option<i64>,
) -> Result<i64, Status> {
    record_correcting(connection, schema, role, actor, input, new_obligation, None).await
}

async fn record_correcting(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: &api::Posting,
    new_obligation: Option<i64>,
    corrects: Option<i64>,
) -> Result<i64, Status> {
    let kind = Kind::from_api(model::choice(input.kind, "posting kind")?)?;
    if matches!(kind, Kind::Revaluation | Kind::Reversal)
        || !input.id.is_empty()
        || !input.created_at.is_empty()
        || !input.reverses_posting_id.is_empty()
        || !input.exchange_rate.is_empty()
    {
        return Err(Status::invalid_argument(
            "Use the correction and closing-rate valuation operations for reversals and revaluations",
        ));
    }
    let period =
        storage::open_period(connection, schema, model::id(&input.period_id, "period")?).await?;
    let booked_on = model::date(&input.booked_on, "booking date")?;
    if booked_on < period.starts_on || booked_on > period.ends_on {
        return Err(Status::invalid_argument(
            "The booking date is outside the selected period",
        ));
    }
    let accounting = storage::accounting_currency(connection, schema).await?;
    let new_currency = match new_obligation {
        Some(id) => Some(storage::obligation(connection, schema, id, None).await?.currency),
        None => None,
    };
    let new_obligation = new_obligation.zip(new_currency.as_deref());
    let mut lines = Vec::with_capacity(input.lines.len());
    for line in &input.lines {
        lines.push(line_from_api(connection, schema, &accounting, line, new_obligation).await?);
    }
    let posting = Plan::new(lines).validate(kind)?;
    let foreign = posting.lines().iter().any(|line| line.foreign().is_some());
    let header = Header {
        period_id: period.id,
        booked_on,
        document_number: model::text(&input.document_number, "document number", true, 256)?,
        description: model::text(&input.description, "description", true, 4096)?,
        kind,
        exchange_rate: None,
        exchange_rate_evidence: model::text(
            &input.exchange_rate_evidence,
            "exchange-rate evidence",
            foreign,
            4096,
        )?,
        conversion: None,
        reverses: None,
        corrects,
        closes: model::optional_id(&input.closes_posting_id, "completed posting")?,
    };
    match kind {
        Kind::Opening => opening(connection, schema, &period, booked_on, &posting).await?,
        Kind::Closing => {
            // A closing operation belongs to the closing date (§ 8(4) of the decree).
            if booked_on != period.ends_on {
                return Err(Status::invalid_argument(
                    "A closing operation is booked on the period's closing date",
                ));
            }
            if let Some(closes) = header.closes {
                completes(connection, schema, closes, period.ends_on).await?;
            }
        }
        _ => {}
    }
    if header.closes.is_some() && kind != Kind::Closing {
        return Err(Status::invalid_argument(
            "Only a closing operation completes another posting",
        ));
    }
    for line in posting.lines() {
        if let Target::Obligation(id) = line.target() {
            let issued = model::date(
                &storage::obligation(connection, schema, *id, None)
                    .await?
                    .issued_on,
                "issue date",
            )?;
            if kind == Kind::Opening && issued >= period.starts_on {
                return Err(Status::invalid_argument(
                    "An opening receivable or payable must predate the initial period",
                ));
            }
            if kind != Kind::Opening && booked_on < issued {
                return Err(Status::invalid_argument(
                    "A posting cannot precede its receivable or payable",
                ));
            }
        }
    }
    let source = storage::validate_source(connection, schema, role, input.source.as_ref()).await?;
    insert(connection, schema, actor, &header, &posting, source).await
}

/// The currency of a posting line's `amount`: the cash account's or the
/// obligation's, and the `accounting` currency for every other line. An
/// obligation line without an item id means the receivable or payable
/// recorded together with the posting, in `new_obligation`'s currency.
pub(super) async fn line_currency(
    connection: &mut PgConnection,
    schema: i64,
    accounting: &str,
    input: &api::PostingLine,
    new_obligation: Option<&str>,
) -> Result<String, Status> {
    use api::LineTarget;
    Ok(match model::choice(input.target, "line target")? {
        LineTarget::CashAccount => {
            let id = model::id(&input.item_id, "cash account")?;
            storage::cash_account(connection, schema, id, None).await?.currency
        }
        LineTarget::Obligation => {
            match (model::optional_id(&input.item_id, "obligation")?, new_obligation) {
                (Some(id), _) => storage::obligation(connection, schema, id, None).await?.currency,
                (None, Some(currency)) => currency.to_string(),
                (None, None) => {
                    return Err(Status::invalid_argument("Select a receivable or payable"));
                }
            }
        }
        _ => accounting.to_string(),
    })
}

async fn line_from_api(
    connection: &mut PgConnection,
    schema: i64,
    accounting: &str,
    input: &api::PostingLine,
    new_obligation: Option<(i64, &str)>,
) -> Result<Line, Status> {
    use api::LineTarget;
    let target: LineTarget = model::choice(input.target, "line target")?;
    let has_item = matches!(
        target,
        LineTarget::CashAccount | LineTarget::Obligation | LineTarget::RegisterItem
    );
    if (!has_item && !input.item_id.is_empty())
        || (target != LineTarget::Transit && !input.transfer_reference.is_empty())
        || (target != LineTarget::Category && !input.category_id.is_empty())
    {
        return Err(Status::invalid_argument(
            "A posting line names only the book item or category it moves",
        ));
    }
    let currency = line_currency(
        connection,
        schema,
        accounting,
        input,
        new_obligation.map(|(_, currency)| currency),
    )
    .await?;
    let (target, unit) = match target {
        LineTarget::CashAccount => (Target::Cash(model::id(&input.item_id, "cash account")?), None),
        LineTarget::Transit => {
            let reference =
                model::text(&input.transfer_reference, "transfer reference", true, 256)?;
            (Target::Transit(reference), None)
        }
        LineTarget::Obligation => {
            let id = match model::optional_id(&input.item_id, "obligation")? {
                Some(id) => id,
                None => new_obligation
                    .map(|(id, _)| id)
                    .ok_or_else(|| Status::invalid_argument("Select a receivable or payable"))?,
            };
            (Target::Obligation(id), None)
        }
        LineTarget::RegisterItem => {
            let id = model::id(&input.item_id, "register item")?;
            let item = storage::register_item(connection, schema, id, None).await?;
            (Target::Register(id), Some(item.quantity_unit))
        }
        LineTarget::Category => {
            let id = model::id(&input.category_id, "category")?;
            let category = storage::category(connection, schema, id).await?;
            if category.archived {
                return Err(Status::failed_precondition(
                    "The category is archived; select a current category",
                ));
            }
            let kind = model::choice(category.kind, "category kind")?;
            (Target::Category(id, Flow::from_api(kind)?), None)
        }
        LineTarget::Unspecified => {
            return Err(Status::invalid_argument("Select what the line moves"));
        }
    };
    // Each amount states its currency; it must be the line's, never relabelled.
    let amount_accounting =
        amounts::read_money_proto_in(input.amount_accounting.as_ref(), accounting)?;
    let mut line = Line::new(target, amount_accounting)?;
    if currency != accounting {
        line = line.with_foreign(amounts::read_money_proto_in(input.amount.as_ref(), &currency)?)?;
    } else if input.amount.is_some()
        && !amounts::same(
            &amounts::read_money_proto_in(input.amount.as_ref(), accounting)?,
            &amount_accounting,
        )?
    {
        return Err(Status::invalid_argument(
            "A line in the accounting currency has no separate currency amount",
        ));
    }
    if !input.quantity.is_empty() {
        let quantity = model::decimal(&input.quantity, "quantity")?;
        line = line.with_quantity(quantity)?;
        if unit.is_some_and(|unit| unit.is_empty()) && !quantity.is_zero() {
            return Err(Status::invalid_argument(
                "Specify a quantity unit before recording quantity movements",
            ));
        }
    }
    Ok(line)
}

/// The column of a book item's lines and its key.
enum Item<'a> {
    Id(&'static str, i64),
    Reference(&'a str),
}

impl Item<'_> {
    fn of(target: &Target) -> Option<Item<'_>> {
        match target {
            Target::Cash(id) => Some(Item::Id("cash_account_id", *id)),
            Target::Transit(reference) => Some(Item::Reference(reference)),
            Target::Obligation(id) => Some(Item::Id("obligation_id", *id)),
            Target::Register(id) => Some(Item::Id("register_item_id", *id)),
            Target::Category(..) => None,
        }
    }

    fn column(&self) -> &'static str {
        match self {
            Item::Id(column, _) => column,
            Item::Reference(_) => "transfer_reference",
        }
    }

    async fn exists(
        &self,
        connection: &mut PgConnection,
        schema: i64,
        condition: &str,
    ) -> Result<bool, Status> {
        let query = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM se_posting_lines line
                 JOIN se_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id
                 WHERE line.schema_id = $1 AND line.{} = $2 AND {condition})",
            self.column(),
        )))
        .bind(schema);
        let query = match self {
            Item::Id(_, id) => query.bind(*id),
            Item::Reference(reference) => query.bind(*reference),
        };
        query
            .fetch_one(connection)
            .await
            .map_err(crate::error::internal)
    }

    /// Whether the running balance of the item, posting by posting in booking
    /// order, ever meets `condition` over `amount`, `amount_accounting` and `quantity`.
    async fn ever(
        &self,
        connection: &mut PgConnection,
        schema: i64,
        condition: &str,
    ) -> Result<bool, Status> {
        let query = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM (
                 SELECT SUM(SUM(line.amount)) OVER running AS amount, SUM(SUM(line.amount_accounting)) OVER running AS amount_accounting,
                        SUM(SUM(COALESCE(line.quantity, 0))) OVER running AS quantity
                 FROM se_posting_lines line
                 JOIN se_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id
                 WHERE line.schema_id = $1 AND line.{} = $2
                 GROUP BY posting.booked_on, posting.id
                 WINDOW running AS (ORDER BY posting.booked_on, posting.id)
             ) balances WHERE {condition})",
            self.column(),
        )))
        .bind(schema);
        let query = match self {
            Item::Id(_, id) => query.bind(*id),
            Item::Reference(reference) => query.bind(*reference),
        };
        query
            .fetch_one(connection)
            .await
            .map_err(crate::error::internal)
    }
}

/// Opening balances are entered once per book item, on the opening date of
/// the initial period; later periods carry the books forward.
async fn opening(
    connection: &mut PgConnection,
    schema: i64,
    period: &Period,
    booked_on: Date,
    posting: &Posting,
) -> Result<(), Status> {
    let earlier: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM se_periods WHERE schema_id = $1 AND starts_on < $2)")
        .bind(schema).bind(period.starts_on.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if earlier {
        return Err(Status::failed_precondition(
            "Opening balances are entered in the initial period; later periods carry existing balances forward",
        ));
    }
    if booked_on != period.starts_on {
        return Err(Status::invalid_argument(
            "Opening balances are dated on the first day of the initial period",
        ));
    }
    for line in posting.lines() {
        let Some(item) = Item::of(line.target()) else {
            continue;
        };
        let opened = item.exists(connection, schema,
            "posting.kind = 'opening' AND NOT EXISTS (SELECT 1 FROM se_postings reversal WHERE reversal.schema_id = posting.schema_id AND reversal.reverses_posting_id = posting.id)",
        ).await?;
        if opened {
            return Err(Status::failed_precondition(
                "This book item already has an opening balance; reverse it to correct it",
            ));
        }
    }
    Ok(())
}

/// A closing operation may complete an earlier ordinary posting of the period,
/// such as the tax effect of an offset without cash.
async fn completes(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    ends_on: Date,
) -> Result<(), Status> {
    let original = storage::posting(connection, schema, id).await?;
    let reversed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM se_postings WHERE schema_id = $1 AND reverses_posting_id = $2)")
        .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if original.kind != api::PostingKind::Ordinary as i32
        || reversed
        || model::date(&original.booked_on, "completed posting date")? > ends_on
    {
        return Err(Status::invalid_argument(
            "A closing operation completes an ordinary posting of this or an earlier period that has not been reversed",
        ));
    }
    Ok(())
}

pub(super) async fn insert(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    header: &Header,
    posting: &Posting,
    source: Option<Source>,
) -> Result<i64, Status> {
    let id = store(connection, schema, actor, header, posting, source).await?;
    guard_posting(connection, schema, posting).await?;
    Ok(id)
}

/// Stores a posting without checking balances; the caller guards it once
/// every posting of the operation is recorded.
async fn store(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    header: &Header,
    posting: &Posting,
    source: Option<Source>,
) -> Result<i64, Status> {
    if let Some(root) = header.corrects {
        let valid: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM se_postings WHERE schema_id = $1 AND id = $2 AND corrects_posting_id IS NULL)")
            .bind(schema).bind(root).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if !valid {
            return Err(Status::invalid_argument("A correction must reference a root posting in the same schema"));
        }
    }
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO se_postings
           (schema_id, period_id, booked_on, document_number, description, kind, exchange_rate, exchange_rate_evidence,
            reverses_posting_id, closes_posting_id, source_table_id, source_record_id, source_revision, created_by, conversion_evidence_id, conversion_table_definition_id, corrects_posting_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17) RETURNING id",
    ).bind(schema).bind(header.period_id).bind(header.booked_on.to_sqlx()).bind(&header.document_number).bind(&header.description)
        .bind(header.kind.storage()).bind(header.exchange_rate).bind(&header.exchange_rate_evidence)
        .bind(header.reverses).bind(header.closes)
        .bind(source.map(|value| value.table)).bind(source.map(|value| value.record)).bind(source.map(|value| value.revision)).bind(actor)
        .bind(header.conversion.map(|value| value.evidence_id)).bind(header.conversion.map(|value| value.table_definition_id)).bind(header.corrects)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    for line in posting.lines() {
        let (cash, transit, obligation, register, category) = match *line.target() {
            Target::Cash(id) => (Some(id), None, None, None, None),
            Target::Transit(ref reference) => (None, Some(reference.as_str()), None, None, None),
            Target::Obligation(id) => (None, None, Some(id), None, None),
            Target::Register(id) => (None, None, None, Some(id), None),
            Target::Category(id, _) => (None, None, None, None, Some(id)),
        };
        let amount = line.foreign().unwrap_or(line.amount_accounting());
        sqlx::query(
            "INSERT INTO se_posting_lines
                 (schema_id, posting_id, cash_account_id, transfer_reference, obligation_id, register_item_id, category_id, amount, amount_accounting, quantity)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        ).bind(schema).bind(id).bind(cash).bind(transit).bind(obligation).bind(register).bind(category)
            .bind(*amount.amount()).bind(*line.amount_accounting().amount()).bind(line.quantity())
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    Ok(id)
}

async fn guard_posting(
    connection: &mut PgConnection,
    schema: i64,
    posting: &Posting,
) -> Result<(), Status> {
    let mut guarded: Vec<&Target> = Vec::new();
    for line in posting.lines() {
        if !guarded.contains(&line.target()) {
            guarded.push(line.target());
            guard(connection, schema, line.target()).await?;
        }
    }
    Ok(())
}

/// Book items that cannot fall below zero at any booking date: a cash desk,
/// a receivable or payable (which also cannot keep an accounting value once its
/// currency amount is settled) and a register item.
async fn guard(connection: &mut PgConnection, schema: i64, target: &Target) -> Result<(), Status> {
    let Some(item) = Item::of(target) else {
        return Ok(());
    };
    let (condition, message) = match target {
        Target::Cash(id) => {
            let account = storage::cash_account(connection, schema, *id, None).await?;
            if model::choice::<api::CashAccountKind>(account.kind, "cash account kind")?
                != api::CashAccountKind::Cash
            {
                return Ok(());
            }
            (
                "amount < 0",
                "The cash account would have a negative balance; review the opening balance and transaction dates",
            )
        }
        Target::Obligation(_) => (
            "amount < 0 OR amount_accounting < 0 OR (amount = 0 AND amount_accounting <> 0)",
            "This posting would overpay the receivable or payable or leave an accounting value on a settled one; check its date and later postings",
        ),
        Target::Register(_) => (
            "quantity < 0 OR amount_accounting < 0",
            "The posting would create a negative register quantity or value; check its date and later postings",
        ),
        Target::Transit(_) | Target::Category(..) => return Ok(()),
    };
    if item.ever(connection, schema, condition).await? {
        return Err(Status::failed_precondition(message));
    }
    Ok(())
}

pub(super) async fn reverse(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::ReverseRequest,
) -> Result<api::Posting, Status> {
    let key = RequestKey::new(&request.request_key, Operation::Reverse, &request, actor)?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::posting(connection, schema, id).await;
    }
    let posting = reverse_internal(connection, schema, actor, request).await?;
    key.complete(connection, schema, model::id(&posting.id, "posting")?).await?;
    Ok(posting)
}

pub(super) async fn correction_root(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<i64, Status> {
    sqlx::query_scalar("SELECT COALESCE(corrects_posting_id, id) FROM se_postings WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).fetch_one(connection).await.map_err(crate::error::internal)
}

pub(super) async fn reverse_internal(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::ReverseRequest,
) -> Result<api::Posting, Status> {
    let original_id = model::id(&request.posting_id, "posting")?;
    let original = storage::posting(connection, schema, original_id).await?;
    if !original.closes_posting_id.is_empty() {
        return Err(Status::failed_precondition(
            "Reverse the posting this closing operation completes",
        ));
    }
    let booked_on = model::date(&request.booked_on, "correction date")?;
    let document = model::text(
        &request.document_number,
        "correction document number",
        true,
        256,
    )?;
    let reason = model::text(&request.reason, "correction reason", true, 4096)?;
    let closing: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM se_postings WHERE schema_id = $1 AND closes_posting_id = $2",
    )
    .bind(schema)
    .bind(original_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut reversals = Vec::new();
    let mut original_reversal = None;
    if let Some(closing) = closing {
        // The closing operation of a reversed posting is corrected on the
        // closing date of the period that contains the correction.
        let ends_on = storage::require_open_date(connection, schema, booked_on)
            .await?
            .ends_on;
        let moves_items = storage::lines(connection, schema, closing)
            .await?
            .iter()
            .any(|line| Item::of(line.target()).is_some() && !line.moves_nothing());
        let closing = storage::posting(connection, schema, closing).await?;
        if moves_items {
            // A closing operation that moves a book item would stand alone
            // between the two reversals; both are dated on the closing date
            // and the closing operation is reversed first.
            if booked_on != ends_on {
                return Err(Status::invalid_argument(
                    "A posting whose closing operation moves a book item is corrected on the closing date of an open period",
                ));
            }
            reversals.push(
                reverse_one(
                    connection, schema, actor, &closing, ends_on, &document, &reason,
                )
                .await?
                .1,
            );
        } else {
            // Category lines have no balance, so the posting keeps its own correction date.
            original_reversal = Some(
                reverse_one(
                    connection, schema, actor, &original, booked_on, &document, &reason,
                )
                .await?,
            );
            reversals.push(
                reverse_one(
                    connection, schema, actor, &closing, ends_on, &document, &reason,
                )
                .await?
                .1,
            );
        }
    }
    let (id, reversal) = match original_reversal {
        Some(value) => value,
        None => {
            reverse_one(
                connection, schema, actor, &original, booked_on, &document, &reason,
            )
            .await?
        }
    };
    reversals.push(reversal);
    // Balances are checked once both reversals are recorded.
    for reversal in &reversals {
        guard_posting(connection, schema, reversal).await?;
    }
    storage::posting(connection, schema, id).await
}

async fn reverse_one(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    original: &api::Posting,
    booked_on: Date,
    document: &str,
    reason: &str,
) -> Result<(i64, Posting), Status> {
    let original_id = model::id(&original.id, "posting")?;
    let kind = Kind::from_api(model::choice(original.kind, "posting kind")?)?;
    if kind == Kind::Reversal {
        return Err(Status::invalid_argument(
            "A reversal cannot itself be reversed",
        ));
    }
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM se_postings WHERE schema_id = $1 AND reverses_posting_id = $2)")
        .bind(schema).bind(original_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if exists {
        return Err(Status::failed_precondition(
            "This posting has already been reversed",
        ));
    }
    if booked_on < model::date(&original.booked_on, "original booking date")? {
        return Err(Status::invalid_argument(
            "A correction cannot precede the original transaction",
        ));
    }
    let period = storage::require_open_date(connection, schema, booked_on).await?;
    if matches!(kind, Kind::Closing | Kind::Revaluation) && booked_on != period.ends_on {
        return Err(Status::invalid_argument(
            "Correct closing operations on the closing date of an open period",
        ));
    }
    let lines = storage::lines(connection, schema, original_id)
        .await?
        .iter()
        .map(Line::negated)
        .collect();
    let posting = Plan::new(lines).validate(Kind::Reversal)?;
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
    let header = Header {
        period_id: period.id,
        booked_on,
        document_number: document.into(),
        description: reason.into(),
        kind: Kind::Reversal,
        exchange_rate: None,
        exchange_rate_evidence: original.exchange_rate_evidence.clone(),
        conversion: (original.conversion_evidence_id != 0).then_some(Conversion {
            evidence_id: original.conversion_evidence_id,
            table_definition_id: original.conversion_table_definition_id,
        }),
        reverses: Some(original_id),
        corrects: Some(correction_root(connection, schema, original_id).await?),
        closes: None,
    };
    let id = store(connection, schema, actor, &header, &posting, source).await?;
    Ok((id, posting))
}
