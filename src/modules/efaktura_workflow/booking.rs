use super::*;
use crate::column_types::money::*;
use accounts::Amount;
use api::{Direction, Posting};
use std::collections::BTreeMap;

pub(super) fn credit(code: &str) -> bool {
    matches!(code, "381" | "396" | "261")
}
pub(super) fn kind(direction: Direction, code: &str, payment: bool) -> Posting {
    use Posting::*;
    match (
        direction == Direction::Sale,
        payment,
        code == "388",
        credit(code),
    ) {
        (true, false, true, _) => SalesAdvance,
        (false, false, true, _) => PurchaseAdvance,
        (true, false, _, true) => SalesCredit,
        (false, false, _, true) => PurchaseCredit,
        (true, false, _, _) => SalesInvoice,
        (false, false, _, _) => PurchaseInvoice,
        (true, true, true, _) => CustomerDeposit,
        (false, true, true, _) => SupplierDeposit,
        (true, true, _, true) => CustomerRefund,
        (false, true, _, true) => SupplierRefund,
        (true, true, _, _) => CustomerPayment,
        (false, true, _, _) => SupplierPayment,
    }
}
fn absolute(m: IsoMoney) -> IsoMoney {
    IsoMoney::from_decimal(m.amount().abs(), m.currency())
}
fn value(x: &Run<'_>, row: &Record, k: &str) -> Result<IsoMoney> {
    match x.value(row, k)? {
        Cell::Money(m) => Ok(m),
        _ => Err(invalid()),
    }
}
pub(super) fn ordinary(code: &str) -> bool {
    !credit(code) && !matches!(code, "388" | "384")
}

pub(super) fn empty_correction(x: &Run<'_>, row: &Record, code: &str) -> Result<bool> {
    Ok(code == "384"
        && !matches!(x.value(row, "Counted amount")?, Cell::Money(m) if !m.is_zero()))
}

fn tax_and_base(
    x: &Run<'_>,
    source: &Record,
    currency: &str,
) -> Result<(IsoMoney, IsoMoney)> {
    if source.table == x.id(SENT)? {
        return Ok((value(x, source, "Tax total")?, value(x, source, "Tax exclusive total")?));
    }
    let mut tax = zero(currency)?;
    let mut base = zero(currency)?;
    for t in x.linked("received_vat_totals", "Invoice", source.id)? {
        if let Cell::Money(m) = x.value(t, "Tax amount")?
            && m.currency() == tax.currency()
        {
            tax = m;
            for line in x.linked("received_vat", "VAT total", t.id)? {
                base = add(base, value(x, line, "Taxable amount")?)?;
            }
            break;
        }
    }
    if let Cell::Money(v) = x.value(source, "Tax exclusive total")? {
        base = v;
    }
    Ok((tax, base))
}

pub(super) fn untaxed_advance(x: &Run<'_>, row: &Record, code: &str) -> Result<bool> {
    if code != "388" {
        return Ok(false);
    }
    let currency = x.value(row, "Currency code")?.to_string();
    Ok(tax_and_base(x, row, &currency)?.0.is_zero())
}

fn referenced_base(
    x: &Run<'_>,
    source: &Record,
    currency: &str,
) -> Result<IsoMoney> {
    let mut deducted = zero(currency)?;
    let received = source.table == x.id(RECEIVED)?;
    let (refs, original, t) = if received {
        ("received_references", "Original", RECEIVED)
    } else {
        (REFS, "Original invoice", SENT)
    };
    for reference in x.linked(refs, "Invoice", source.id)? {
        if !received && x.value(reference, "Purpose")? != text("advance") {
            continue;
        }
        if let Some(id) = x.value(reference, original)?.link_id() {
            let advance = x.row(t, id)?;
            if x.value(advance, "Type code")? == text("388") {
                deducted = add(deducted, value(x, advance, "Tax exclusive total")?)?;
            }
        }
    }
    Ok(deducted)
}

fn figures(
    x: &Run<'_>,
    doc: &Record,
    source: &Record,
    code: &str,
    currency: &str,
) -> Result<BTreeMap<Amount, IsoMoney>> {
    let (tax, mut base) = tax_and_base(x, source, currency)?;
    let mut deducted = zero(currency)?;
    if ordinary(code) {
        if let Cell::Money(m) = x.value(source, "Prepaid amount")?
            && !m.is_zero()
        {
            deducted = m;
        } else {
            deducted = referenced_base(x, source, currency)?;
            base = add(base, deducted)?;
        }
    }
    if let Cell::Money(rounding) = x.value(source, "Rounding amount")? {
        base = add(base, rounding)?;
    }
    let signed = |money| if credit(code) { absolute(money) } else { money };
    Ok([
        (Amount::Base, signed(base)),
        (Amount::Tax, signed(tax)),
        (Amount::Deducted, deducted),
        (Amount::Total, signed(value(x, doc, "To pay")?)),
    ].into())
}

use crate::tables_data::operations::row_batch::RowBatch;
pub(super) async fn run(x: &mut Run<'_>, b: &mut RowBatch<'_>) -> Result<()> {
    let r = x.r;
    if x.action == Action::Undo {
        let booking = x.row(BOOKINGS, r.booking)?.clone();
        let mut old = vec![booking];
        let mut links = vec![];
        for relation in x.linked(ENTRIES, "Booking", r.booking)? {
            let id = x.value(relation, "Entry")?.link_id().ok_or_else(invalid)?;
            old.push(x.data.row(need(&x.s.entries)?.id, id)?.clone());
            links.push(relation.clone());
        }
        old.extend(links);
        return x.finish(b, &old.iter().collect::<Vec<_>>()).await;
    }
    let combined = x.action == Action::Pay;
    let payment = if !combined && r.payment > 0 {
        Some(x.row(PAYMENTS, r.payment)?)
    } else {
        None
    };
    let doc = if let Some(row) = payment {
        if x.value(row, "Year")? != text(&r.profile)
            || x.value(row, "Offset")? == Cell::Boolean(true)
        {
            return Err(invalid());
        }
        x.row(
            DOCS,
            x.value(row, "Document")?.link_id().ok_or_else(invalid)?,
        )?
    } else {
        let doc = x.row(DOCS, r.document)?;
        if !combined && x.value(doc, "Year")? != text(&r.profile) {
            return Err(invalid());
        }
        doc
    };
    let direction = match x.value(doc, "Direction")?.to_string().as_str() {
        "sale" => api::Direction::Sale,
        "purchase" => api::Direction::Purchase,
        _ => return Err(invalid()),
    };
    let (key, source) = if let Some(id) = x.value(doc, "Sent")?.link_id() {
        let invoice = x.row(SENT, id)?;
        if invoice::status(x.value(invoice, "Status")?)? != invoice::Status::Issued {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-invoice-issued-required",
            ));
        }
        ("Sent", invoice)
    } else {
        (
            "Received",
            x.row(
                RECEIVED,
                x.value(doc, "Received")?.link_id().ok_or_else(invalid)?,
            )?,
        )
    };
    let code = x.value(source, "Type code")?.to_string();
    let number = x.value(source, "Number")?.to_string();
    let is_payment = combined || payment.is_some();
    if empty_correction(x, source, &code)?
        || (!is_payment && untaxed_advance(x, source, &code)?)
    {
        return Err(problem("server-wf-nothing-to-book", number));
    }
    let (key, id) = if combined {
        ("Payment", -1)
    } else if let Some(row) = payment {
        ("Payment", row.id)
    } else {
        (key, source.id)
    };
    if !combined && !x.linked(BOOKINGS, key, id)?.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-workflow-booked",
        ));
    }
    let kind = kind(direction, &code, is_payment);
    let template =
        x.s.templates
            .iter()
            .find(|t| t.kind() == kind)
            .ok_or_else(invalid)?
            .name
            .clone();
    let currency = x.value(doc, "Currency code")?.to_string();
    let books: Option<String> =
        sqlx::query_scalar("SELECT accounting_currency FROM schemas WHERE name = $1")
            .bind(&r.profile)
            .fetch_one(b.connection())
            .await
            .map_err(crate::error::database)?;
    if books.as_deref() != Some(&currency) {
        return Err(problem("server-wf-currency", &currency));
    }
    let payment_amount = |m| if credit(&code) { absolute(m) } else { m };
    let amounts = if combined {
        [(
            Amount::Total,
            payment_amount(read_money_proto_in(r.amount.as_ref(), &currency)?),
        )]
        .into()
    } else if let Some(row) = payment {
        [(Amount::Total, payment_amount(value(x, row, "Amount")?))].into()
    } else {
        figures(x, doc, source, &code, &currency)?
    };
    let date = if !r.date.is_empty() {
        r.date.clone()
    } else if let Some(row) = payment {
        x.value(row, "Date")?.to_string()
    } else {
        x.value(source, "Issue date")?.to_string()
    };
    let party = x.value(doc, "Firm")?.link_id().ok_or_else(invalid)?;
    let mut inputs = BTreeMap::from([
        ("firm".to_owned(), x.value(x.row(PARTIES, party)?, "Nazov")?),
        ("number".to_owned(), text(&number)),
    ]);
    let mut settings = x.s.clone();
    for &(ledger, _, amount) in accounts::lines(kind) {
        let money = amounts[&amount];
        if money.amount().is_zero() {
            continue;
        }
        let account = settings
            .accounts
            .iter_mut()
            .find(|a| a.ledger() == ledger)
            .ok_or_else(invalid)?;
        if account.number.is_empty()
            && let Some(supplied) = r
                .accounts
                .iter()
                .find(|a| a.ledger == account.ledger && x.out.chart.contains(&a.number))
        {
            account.number = supplied.number.clone();
        }
        if account.number.is_empty() {
            x.out.missing.push(ledger.into());
        }
        inputs.insert(accounts::key(ledger), text(&account.number));
        inputs.insert(amount.key().to_owned(), Cell::Money(money));
    }
    if !x.out.missing.is_empty() {
        return Ok(());
    }
    if r.apply && settings.accounts != x.s.accounts {
        let schema = grpc::enabled(b.connection(), &r.profile).await?;
        blueprint::save(b.connection(), schema, &r.profile, settings).await?;
    }
    let response = crate::modules::posting_templates::apply_in_batch(
        b,
        &r.profile,
        need(&x.s.entries)?.id,
        &template,
        &number,
        &date,
        &inputs,
        r.apply.then_some(x.w),
    )
    .await?;
    x.out.posting = response.posting;
    let booking = x.add(
        BOOKINGS,
        &[
            (key, link(id)),
            ("Date", Cell::Temporal(date)),
            ("Template name", text(template)),
        ],
    )?;
    for id in response.inserted_ids {
        x.add(
            ENTRIES,
            &[("Booking", booking.clone()), ("Entry", link(id))],
        )?;
    }
    Ok(())
}
