use super::*;
use crate::{
    auth::rbac::{self, action},
    tables_data::operations::row_batch::RowBatch,
};
use api::{Ledger, Posting};
use common::proto::kompress::tables_data::PutTableDataRequest;
use std::collections::BTreeMap;

pub(super) const TEMPLATES: [&str; 4] =
    ["post_templates", "post_inputs", "post_lines", "post_values"];
const KINDS: [Posting; 12] = {
    use Posting::*;
    [
        SalesInvoice,
        SalesCredit,
        SalesAdvance,
        PurchaseInvoice,
        PurchaseCredit,
        PurchaseAdvance,
        CustomerPayment,
        CustomerDeposit,
        SupplierPayment,
        SupplierDeposit,
        CustomerRefund,
        SupplierRefund,
    ]
};
pub(super) async fn chart(
    c: &Catalog,
    conn: &mut sqlx::PgConnection,
    role: &str,
) -> Result<Vec<String>> {
    let Some((name, physical)) =
        crate::modules::accounting::account_source_for_profile(&mut *conn, &c.profile).await?
    else {
        return Ok(vec![]);
    };
    let t = c.get(&table(&name, false))?;
    let ledger = c.get(&table("ledger_accounts", false))?;
    for id in [t.id, ledger.id] {
        rbac::authorize_catalogue_on(conn, role, id, action::READ).await?;
    }
    let chart = crate::catalog::shared::table_source::load(&mut *conn, t.id).await?;
    let field = crate::catalog::shared::schema_qualifier::quote_identifier(&physical);
    // The chart stores a ledger ID even though the picker and template use its number.
    let sql = format!(
        "SELECT a.number
                     FROM {} c
                     JOIN ledger_accounts a ON a.id = c.{field} AND a.schema_id = $1
                     WHERE NOT c.deleted AND NOT a.deleted
                     ORDER BY a.number",
        chart.read_sql()
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(chart.schema_id)
        .fetch_all(conn)
        .await
        .map_err(crate::error::database)
}
pub(super) fn defaults(chart: &[String]) -> Result<Vec<api::Account>> {
    let mut s: api::Settings =
        serde_json::from_str(include_str!("erp.json")).map_err(crate::error::internal)?;
    for a in &mut s.accounts {
        a.number = chart
            .iter()
            .find(|n| n.starts_with(&a.number))
            .cloned()
            .unwrap_or_default();
    }
    Ok(s.accounts)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Amount {
    Total,
    Base,
    Tax,
    Deducted,
}
impl Amount {
    pub fn key(self) -> &'static str {
        match self {
            Self::Total => "total",
            Self::Base => "base",
            Self::Tax => "tax",
            Self::Deducted => "deducted",
        }
    }
}
#[derive(Clone, Copy)]
pub(super) enum Side {
    Debit,
    Credit,
}
pub(super) fn lines(kind: Posting) -> &'static [(Ledger, Side, Amount)] {
    use Amount::*;
    use Ledger::*;
    use Posting::*;
    use Side::*;
    match kind {
        SalesInvoice => &[
            (Receivables, Debit, Total),
            (Deposits, Debit, Deducted),
            (Sales, Credit, Base),
            (Vat, Credit, Tax),
        ],
        PurchaseInvoice => &[
            (Purchases, Debit, Base),
            (Vat, Debit, Tax),
            (Suppliers, Credit, Total),
            (Prepayments, Credit, Deducted),
        ],
        SalesCredit => &[
            (Sales, Debit, Base),
            (Vat, Debit, Tax),
            (Receivables, Credit, Total),
        ],
        PurchaseCredit => &[
            (Suppliers, Debit, Total),
            (Purchases, Credit, Base),
            (Vat, Credit, Tax),
        ],
        SalesAdvance => &[(Deposits, Debit, Tax), (Vat, Credit, Tax)],
        PurchaseAdvance => &[(Vat, Debit, Tax), (Prepayments, Credit, Tax)],
        CustomerPayment => &[(Bank, Debit, Total), (Receivables, Credit, Total)],
        CustomerDeposit => &[(Bank, Debit, Total), (Deposits, Credit, Total)],
        SupplierPayment => &[(Suppliers, Debit, Total), (Bank, Credit, Total)],
        SupplierDeposit => &[(Prepayments, Debit, Total), (Bank, Credit, Total)],
        CustomerRefund => &[(Receivables, Debit, Total), (Bank, Credit, Total)],
        SupplierRefund => &[(Bank, Debit, Total), (Suppliers, Credit, Total)],
    }
}
pub(super) fn key(ledger: Ledger) -> String {
    format!("account_{}", ledger.as_str_name().to_ascii_lowercase())
}
fn label(k: &str) -> String {
    crate::i18n::text_args(&format!("server-wf-{}", k.replace('_', "-")), &[])
}
pub(super) async fn install(
    c: &Catalog,
    b: &mut RowBatch<'_>,
    s: &mut api::Settings,
    w: &Writer,
) -> Result<()> {
    let target = need(&s.entries)?.id;
    let table_ref = table(TEMPLATES[0], false);
    for name in TEMPLATES {
        let id = c.get(&table(name, false))?.id;
        for op in [action::READ, action::INSERT, action::UPDATE] {
            rbac::authorize_catalogue_on(b.connection(), rbac::SUPERADMIN, id, op).await?;
        }
    }
    let schema = grpc::enabled(b.connection(), &c.profile).await?;
    let mut templates = vec![];
    for kind in KINDS {
        let name = s
            .templates
            .iter()
            .find(|t| t.kind() == kind)
            .map(|t| t.name.clone())
            .unwrap_or_else(|| format!("eFaktúra · {}", label(&kind.as_str_name().to_lowercase())));
        templates.push(api::Template {
            kind: kind.into(),
            name: name.clone(),
        });
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM post_templates
                WHERE schema_id = $1 AND target_table_id = $2 AND name = $3 AND NOT deleted
            )",
        )
        .bind(schema)
        .bind(target)
        .bind(&name)
        .fetch_one(b.connection())
        .await
        .map_err(crate::error::database)?;
        if exists {
            continue;
        }
        let mut plan = Plan::default();
        let parent = plan.push(
            c.planned(
                &table_ref,
                &[
                    ("name", text(&name)),
                    ("target_table_id", Cell::Integer(target)),
                    ("active", Cell::Boolean(false)),
                ],
            )?,
            false,
        );
        let mut inputs =
            BTreeMap::from([("firm".to_owned(), "text"), ("number".to_owned(), "text")]);
        for &(ledger, _, amount) in lines(kind) {
            inputs.insert(key(ledger), "account");
            inputs.insert(amount.key().to_owned(), "money");
        }
        for (i, (k, ty)) in inputs.into_iter().enumerate() {
            plan.rows.push(c.planned(
                &table(TEMPLATES[1], false),
                &[
                    ("template_id", parent.clone()),
                    ("ordinal", Cell::Integer(i as i64 + 1)),
                    ("key", text(&k)),
                    (
                        "label",
                        text(label(if k == "number" { "number-label" } else { &k })),
                    ),
                    ("kind", text(ty)),
                    ("required", Cell::Boolean(false)),
                ],
            )?);
        }
        for (i, &(ledger, side, amount)) in lines(kind).iter().enumerate() {
            plan.rows.push(c.planned(
                &table(TEMPLATES[2], false),
                &[
                    ("template_id", parent.clone()),
                    ("ordinal", Cell::Integer(i as i64 + 1)),
                    ("account_input", text(key(ledger))),
                    (
                        "side",
                        text(match side {
                            Side::Debit => "debit",
                            Side::Credit => "credit",
                        }),
                    ),
                    ("amount_kind", text("input")),
                    ("amount_input", text(amount.key())),
                    ("when_input", text(amount.key())),
                ],
            )?);
        }
        let id = plan.apply(c, b, w, &[]).await?[0];
        b.update(
            PutTableDataRequest {
                profile_name: c.profile.clone(),
                table_name: table_ref.name.clone(),
                id,
                expected_revision: 1,
                data: [("active".into(), Cell::Boolean(true).to_proto().into())].into(),
            },
            w.actor,
            &w.timezone,
            w.country.as_deref(),
            false,
            &[],
        )
        .await?;
    }
    s.templates = templates;
    Ok(())
}
