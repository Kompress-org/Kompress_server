use super::*;
use crate::{auth::rbac::action, tables_data::operations::row_batch::RowBatch};
pub(super) use api::Action;
use std::collections::HashSet;
pub(super) const PARTIES: &str = "einvoice_adresar";
pub(super) const PAIRS: &str = "workflow_firms";
pub(super) const RULES: &str = "workflow_vat_rules";
pub(super) const SENT: &str = "einvoices";
pub(super) const RECEIVED: &str = "received_invoices";
pub(super) const DOCS: &str = "workflow_documents";
pub(super) const PAYMENTS: &str = "workflow_payments";
pub(super) const ORDERS: &str = "workflow_orders";
pub(super) const BOOKINGS: &str = "workflow_bookings";
pub(super) const ENTRIES: &str = "workflow_booking_entries";
pub(super) const ITEMS: &str = "workflow_items";
pub(super) const GOODS: &str = "workflow_goods";
pub(super) const LINES: &str = "einvoice_lines";
pub(super) const VAT: &str = "einvoice_vat";
pub(super) const ACCOUNTS: &str = "einvoice_accounts";
pub(super) const REFS: &str = "einvoice_references";
pub(super) const INLINES: &str = "received_lines";
pub(super) fn role(name: &str) -> Table {
    table(
        name,
        !matches!(name, ORDERS | BOOKINGS | ENTRIES | ITEMS | GOODS),
    )
}
pub(super) fn text(x: impl ToString) -> Cell {
    Cell::Text(x.to_string())
}
pub(super) struct Run<'a> {
    pub c: Catalog,
    pub data: Data,
    pub s: api::Settings,
    pub r: &'a api::Request,
    pub w: &'a Writer,
    pub action: Action,
    pub out: api::Result,
    pub plan: Plan,
}
impl Run<'_> {
    pub fn id(&self, t: &str) -> Result<i64> {
        Ok(self.c.get(&role(t))?.id)
    }
    pub fn rows(&self, t: &str) -> Result<&[Record]> {
        self.data.rows(self.id(t)?)
    }
    pub fn row(&self, t: &str, id: i64) -> Result<&Record> {
        self.data.row(self.id(t)?, id)
    }
    pub fn value(&self, r: &Record, k: &str) -> Result<Cell> {
        self.c.read(r, k)
    }
    pub fn linked<'a>(&'a self, t: &str, k: &str, id: i64) -> Result<Vec<&'a Record>> {
        let mut rows = vec![];
        for row in self.rows(t)? {
            if self.value(row, k)?.link_id() == Some(id) {
                rows.push(row)
            }
        }
        Ok(rows)
    }
    pub fn make(&self, t: &str, fields: &[(&str, Cell)]) -> Result<Planned> {
        self.c.planned(&role(t), fields)
    }
    pub fn add(&mut self, t: &str, fields: &[(&str, Cell)]) -> Result<Cell> {
        let row = self.make(t, fields)?;
        Ok(self.plan.push(row, false))
    }
    pub fn own(&self) -> Result<i64> {
        for row in self.rows(PAIRS)? {
            if matches!(self.value(row, "Our firm")?, Cell::Integer(1)) {
                return self
                    .value(row, "eFaktúra firm")?
                    .link_id()
                    .ok_or_else(invalid);
            }
        }
        Err(invalid())
    }
    pub async fn finish(&mut self, b: &mut RowBatch<'_>, existing: &[&Record]) -> Result<()> {
        self.out.preview = Some(self.plan.preview(&self.c, existing)?);
        if self.r.apply && self.plan.questions.is_empty() {
            self.out.ids = self.plan.apply(&self.c, b, self.w, existing).await?;
        }
        Ok(())
    }
}
pub(super) async fn attempt(
    service: &grpc::Service,
    r: &api::Request,
    who: &str,
    w: &Writer,
) -> Result<api::Result> {
    let mut batch = service.batch().await?;
    let conn = batch.connection();
    let schema = grpc::enabled(conn, &r.profile).await?;
    let s = blueprint::capture(conn, schema, Mode::Resolve)
        .await?
        .ok_or_else(invalid)?;
    let c = Catalog::load(conn, &r.profile).await?;
    let a = Action::try_from(r.action).map_err(|_| invalid())?;
    let mut reads = HashSet::new();
    let mut writes = vec![];
    let mut access = |tables: &[&str], ops: &[&'static str]| -> Result<()> {
        for t in tables {
            let id = c.get(&role(t))?.id;
            reads.insert(id);
            for op in ops {
                writes.push((id, *op));
            }
        }
        Ok(())
    };
    use action::{DELETE, INSERT, UPDATE};
    match a {
        Action::Pair => {
            access(&[PAIRS], &[INSERT])?;
            access(
                &[PARTIES],
                if r.party == 0 && r.apply {
                    &[INSERT]
                } else {
                    &[]
                },
            )?;
            reads.insert(need(&s.firms)?.id);
        }
        Action::Create
        | Action::Advance
        | Action::Refill
        | Action::Differences
        | Action::Discard => {
            let edit = match a {
                Action::Discard => &[DELETE][..],
                Action::Differences => &[],
                Action::Refill => &[UPDATE, INSERT, DELETE],
                _ => &[INSERT],
            };
            access(&[SENT, LINES, VAT, ACCOUNTS, REFS], edit)?;
            access(
                &[ORDERS, DOCS],
                match a {
                    Action::Refill => &[UPDATE],
                    _ => edit,
                },
            )?;
            if a != Action::Discard {
                access(&[PARTIES, RULES], &[])?;
                access(
                    &[PAIRS],
                    if matches!(a, Action::Create | Action::Advance) {
                        &[INSERT]
                    } else {
                        &[]
                    },
                )?;
                let mut m = invoice::mapping(&s)?.clone();
                let mut b = c.binder(Mode::Resolve);
                b.mapping(&mut m)?;
                if m.steps.len() != 4 || need(&m.source)?.id != need(&s.orders)?.id {
                    return Err(invalid());
                }
                for (step, expected) in m.steps.iter().zip([SENT, VAT, LINES, ACCOUNTS]) {
                    if need(&step.target)?.id != c.get(&role(expected))?.id {
                        return Err(invalid());
                    }
                }
                reads.extend(b.refs.tables);
                reads.insert(need(&s.firms)?.id);
            }
        }
        Action::Dashboard | Action::Available => {
            access(
                &[
                    SENT, RECEIVED, DOCS, PAYMENTS, BOOKINGS, ORDERS, GOODS, INLINES, REFS, PAIRS,
                    PARTIES, RULES,
                ],
                &[],
            )?;
            reads.extend([need(&s.orders)?.id, need(&s.firms)?.id]);
        }
        Action::Take => {
            access(&[if r.sent > 0 { SENT } else { RECEIVED }, PAIRS], &[])?;
            access(&[DOCS], &[INSERT])?;
            if r.received > 0 {
                access(&[PARTIES], &[])?;
            }
            if r.order > 0 {
                access(&[ORDERS], &[INSERT])?;
                reads.insert(need(&s.orders)?.id);
            }
        }
        Action::Pay | Action::Offset => {
            access(&[DOCS], &[])?;
            access(&[PAYMENTS], &[INSERT])?;
        }
        Action::AddParty => {
            access(&[RECEIVED], &[UPDATE])?;
            access(&[PARTIES], if r.party == 0 { &[INSERT] } else { &[] })?;
            access(&["received_seller_tax_ids"], &[])?;
        }
        Action::Receive => {
            access(&[INLINES, RECEIVED, DOCS], &[])?;
            access(&[ITEMS, GOODS], &[INSERT])?;
            let mut m = need(
                &s.mappings
                    .iter()
                    .find(|m| m.purpose() == api::Purpose::Goods)
                    .ok_or_else(invalid)?
                    .mapping,
            )?
            .clone();
            let mut b = c.binder(Mode::Resolve);
            b.mapping(&mut m)?;
            let warehouse = need(&s.warehouse)?;
            let card = need(&need(&warehouse.card_item)?.table)?;
            if m.steps.len() != 2
                || need(&m.source)?.id != c.get(&role(INLINES))?.id
                || need(&m.steps[0].target)?.id != card.id
                || need(&m.steps[1].target)?.id != need(&s.receipts)?.id
            {
                return Err(invalid());
            }
            reads.extend(b.refs.tables);
            reads.insert(need(&s.items)?.id);
            writes.extend(b.refs.targets.into_iter().map(|t| (t, INSERT)));
        }
        Action::Book | Action::Undo => {
            let op = if a == Action::Book { INSERT } else { DELETE };
            access(&[BOOKINGS, ENTRIES], &[op])?;
            if a == Action::Book {
                access(&[SENT, RECEIVED, DOCS, PAYMENTS], &[])?;
            }
            let target = need(&s.entries)?.id;
            reads.insert(target);
            writes.push((target, op));
            if a == Action::Book {
                for m in s
                    .mappings
                    .iter()
                    .filter(|m| m.purpose() == api::Purpose::Booking)
                {
                    let mut b = c.binder(Mode::Resolve);
                    b.mapping(&mut need(&m.mapping)?.clone())?;
                    reads.extend(b.refs.tables);
                }
            }
        }
        Action::AddRate => access(&[RULES], &[INSERT])?,
        _ => return Err(invalid()),
    }
    let data = match c.snapshot(conn, who, &reads, &writes).await {
        Err(e) if a == Action::Dashboard && e.code() == tonic::Code::PermissionDenied => {
            // A year reader can still see the order list and its own live
            // projections. No underlying invoice records are loaded here.
            let links = c.get(&role(ORDERS))?.id;
            let data = c
                .snapshot(conn, who, &[links, need(&s.orders)?.id].into(), &[])
                .await?;
            return documents::year_view(&c, &s, &data, links);
        }
        other => other?,
    };
    let mut x = Run {
        c,
        data,
        s,
        r,
        w,
        action: a,
        out: Default::default(),
        plan: Plan::default(),
    };
    match a {
        Action::Create
        | Action::Advance
        | Action::Refill
        | Action::Differences
        | Action::Discard => invoice::run(&mut x, &mut batch, who).await?,
        Action::Dashboard | Action::Available => documents::dashboard(&mut x)?,
        Action::Take => documents::take(&mut x)?,
        Action::AddParty => documents::add_party(&mut x, &mut batch).await?,
        Action::Pay | Action::Offset => documents::pay(&mut x)?,
        Action::Receive => receive::run(&mut x)?,
        Action::Book | Action::Undo => booking::run(&mut x, &mut batch).await?,
        Action::Pair => firms::pair(&mut x)?,
        Action::AddRate => {
            let rate = common::decimal::parse_decimal_exact(&r.rate).map_err(|_| invalid())?;
            x.add(
                RULES,
                &[
                    (
                        "Name",
                        text(format!("{} % {} {}", r.rate, r.category, r.reason).trim()),
                    ),
                    ("Rate", Cell::Decimal(rate)),
                    ("VAT category", text(&r.category)),
                    ("Exemption reason", text(&r.reason)),
                ],
            )?;
        }
        _ => return Err(invalid()),
    }
    if x.out.preview.is_none() {
        x.finish(&mut batch, &[]).await?;
    }
    if r.apply && x.plan.questions.is_empty() {
        batch.commit().await?;
    }
    Ok(x.out)
}

pub(super) fn problem(key: &'static str, label: impl ToString) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        key,
        &[("v0", label.to_string())],
    )
}
