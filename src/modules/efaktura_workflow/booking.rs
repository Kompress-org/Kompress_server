use super::*;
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
    let payment = if r.payment > 0 {
        Some(x.row(PAYMENTS, r.payment)?)
    } else {
        None
    };
    let doc = if let Some(row) = payment {
        if x.value(row, "Year")? != text(&r.profile) {
            return Err(invalid());
        }
        x.row(
            DOCS,
            x.value(row, "Document")?.link_id().ok_or_else(invalid)?,
        )?
    } else {
        let doc = x.row(DOCS, r.document)?;
        if x.value(doc, "Year")? != text(&r.profile) {
            return Err(invalid());
        }
        doc
    };
    let direction = match x.value(doc, "Direction")?.to_string().as_str() {
        "sale" => api::Direction::Sale,
        "purchase" => api::Direction::Purchase,
        _ => return Err(invalid()),
    };
    let (key, source, received) = if let Some(id) = x.value(doc, "Sent")?.link_id() {
        let invoice = x.row(SENT, id)?;
        if invoice::status(x.value(invoice, "Status")?)? != invoice::Status::Issued {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-invoice-issued-required",
            ));
        }
        ("Sent", invoice, false)
    } else {
        (
            "Received",
            x.row(
                RECEIVED,
                x.value(doc, "Received")?.link_id().ok_or_else(invalid)?,
            )?,
            true,
        )
    };
    let code = x.value(source, "Type code")?.to_string();
    let number = x.value(source, "Number")?.to_string();
    let (key, source) = if let Some(row) = payment {
        ("Payment", row)
    } else {
        (key, source)
    };
    if !x.linked(BOOKINGS, key, source.id)?.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-workflow-booked",
        ));
    }
    let rule =
        x.s.rules
            .iter()
            .find(|rule| {
                rule.payment == payment.is_some()
                    && rule.direction() == direction
                    && (rule.payment || rule.received == received)
                    && (rule.type_code.is_empty() || rule.type_code == code)
            })
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-workflow-rule")
            })?;
    let template = rule.template.clone();
    let m = need(
        &x.s.mappings
            .iter()
            .find(|m| m.name == rule.mapping && m.purpose() == api::Purpose::Booking)
            .ok_or_else(invalid)?
            .mapping,
    )?;
    if need(&m.source)?.id != source.table || m.steps.iter().any(|s| s.target.is_some()) {
        return Err(invalid());
    }
    let plan = x.c.evaluate(
        &x.data,
        m,
        source.id,
        &r.answers.clone().unwrap_or_default(),
    )?;
    if !plan.questions.is_empty() {
        x.plan.questions = plan.questions;
        return Ok(());
    }
    let [values] = plan.rows.as_slice() else {
        return Err(invalid());
    };
    let date = if r.date.is_empty() {
        x.value(
            source,
            if payment.is_some() {
                "Date"
            } else {
                "Issue date"
            },
        )?
        .to_string()
    } else {
        r.date.clone()
    };
    let id = source.id;
    let response = crate::modules::posting_templates::apply_in_batch(
        b,
        &r.profile,
        need(&x.s.entries)?.id,
        &template,
        &number,
        &date,
        &values.inputs,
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
