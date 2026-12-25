use super::*;
use crate::auth::rbac::{self, action};
use crate::{
    table_definition::operations::link_column_projection::execute_post_table_definition_with_projections,
    table_script::operations::post::*,
};
use common::{
    blueprint::ScriptEnforcement,
    proto::kompress::{
        common::CurrencyFill,
        table_definition::{
            ColumnDefinition as C, LinkMode, LinkedValueDefinition,
            PostTableDefinitionRequest as Definition, RowCurrencyDefinition, UniqueGroup,
        },
    },
};

fn field(name: &str, kind: &str) -> C {
    C {
        name: name.into(),
        field_type: kind.into(),
        ..Default::default()
    }
}
fn required(mut c: C) -> C {
    c.required = true;
    c
}
fn unique(mut c: C) -> C {
    c.unique = true;
    c
}
fn reference(name: &str, t: &str) -> C {
    field(name, &format!("link({t})"))
}
fn lookup(name: &str, via: &str, source: &str) -> C {
    C {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: via.into(),
            source_column: source.into(),
            mode: LinkMode::Lookup as i32,
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn money(name: &str, payment: bool) -> C {
    let mut rc = RowCurrencyDefinition {
        column: "Currency code".into(),
        fill: CurrencyFill::Manual as i32,
        ..Default::default()
    };
    if payment {
        rc.fill = CurrencyFill::LockedToSource as i32;
        rc.source_link_column = "Document".into();
        rc.source_column = "Currency code".into();
    }
    C {
        row_currency: Some(rc),
        ..field(name, "money")
    }
}
fn definitions(p: &str, s: &api::Settings) -> Result<Vec<Definition>> {
    let def = |name: &str, global: bool, columns: Vec<C>, group: &[&str]| Definition {
        profile_name: if global { "global" } else { p }.into(),
        global,
        table_name: name.into(),
        columns,
        unique_groups: if group.is_empty() {
            vec![]
        } else {
            vec![UniqueGroup {
                columns: group.iter().map(|x| x.to_string()).collect(),
            }]
        },
        ..Default::default()
    };
    let sent = || unique(reference("Sent", "einvoices"));
    let received = || unique(reference("Received", "received_invoices"));
    let mut documents = vec![
        sent(),
        received(),
        required(field("Direction", "text")),
        required(field("Year", "text")),
        field("Origin", "text"),
        lookup("Status", "Sent", "Status"),
        reference("Firm", "einvoice_adresar"),
        money("To pay", false),
        money("Paid", false),
        money("Unpaid", false),
    ];
    for via in ["Sent", "Received"] {
        for key in ["Number", "Issue date", "Counted amount", "Payable amount"] {
            documents.push(lookup(&format!("{via} {key}"), via, key));
        }
    }
    Ok(vec![
        def(
            "workflow_firms",
            true,
            vec![
                unique(reference("Firm", &need(&s.firms)?.name)),
                required(unique(reference("eFaktúra firm", "einvoice_adresar"))),
                unique(field("Our firm", "int")),
            ],
            &[],
        ),
        def(
            "workflow_vat_rules",
            true,
            vec![
                required(unique(field("Name", "text"))),
                required(field("Rate", "numeric")),
                required(field("VAT category", "text")),
                field("Exemption reason code", "text"),
                field("Exemption reason", "text"),
            ],
            &[],
        ),
        def("workflow_documents", true, documents, &[]),
        def(
            "workflow_payments",
            true,
            vec![
                required(reference("Document", "workflow_documents")),
                required(field("Date", "date")),
                required(money("Amount", true)),
                required(field("Year", "text")),
                field("Note", "text"),
                field("Offset", "boolean"),
            ],
            &[],
        ),
        def(
            "workflow_orders",
            false,
            vec![
                required(reference("Order", &need(&s.orders)?.name)),
                required(sent()),
                field("Final", "int"),
                lookup("Number", "Sent", "Number"),
                lookup("Type code", "Sent", "Type code"),
                lookup("Status", "Sent", "Status"),
                lookup("Counted amount", "Sent", "Counted amount"),
            ],
            &["Order", "Final"],
        ),
        def(
            "workflow_bookings",
            false,
            vec![
                sent(),
                received(),
                unique(reference("Payment", "workflow_payments")),
                required(field("Date", "date")),
                required(field("Template name", "text")),
            ],
            &[],
        ),
        def(
            "workflow_booking_entries",
            false,
            vec![
                required(reference("Booking", "workflow_bookings")),
                required(reference("Entry", &need(&s.entries)?.name)),
            ],
            &[],
        ),
        def(
            "workflow_items",
            false,
            vec![
                required(reference("Supplier", "einvoice_adresar")),
                required(field("Supplier item", "text")),
                reference("Item", &need(&s.items)?.name),
                field("Quantity in one piece", "numeric"),
            ],
            &["Supplier", "Supplier item"],
        ),
        def(
            "workflow_goods",
            false,
            vec![
                unique(required(reference("Line", "received_lines"))),
                reference("Goods row", &need(&s.receipts)?.name),
            ],
            &[],
        ),
    ])
}
pub(super) fn preset(catalog: &Catalog) -> Option<api::Settings> {
    let mut s: api::Settings = serde_json::from_str(include_str!("erp.json")).ok()?;
    resolve_fields(catalog, &mut s)?;
    Some(s)
}

pub(super) fn resolve_fields(catalog: &Catalog, s: &mut api::Settings) -> Option<References> {
    let mut b = catalog.binder(Mode::Resolve);
    for t in [
        &mut s.orders,
        &mut s.firms,
        &mut s.entries,
        &mut s.items,
        &mut s.receipts,
    ]
    .into_iter()
    .flatten()
    {
        if b.table(t).is_err() {
            t.id = 0;
        }
    }
    let a = s.starter.as_mut()?;
    let h = s.warehouse.as_mut()?;
    for c in [
        &mut s.register,
        &mut s.tax_id,
        &mut s.registration_id,
        &mut s.country,
        &mut s.bank_account,
        &mut a.number,
        &mut a.buyer,
        &mut a.date,
        &mut a.order_reference,
        &mut a.sales_reference,
        &mut a.delivery_note,
        &mut a.parent,
        &mut a.item,
        &mut a.item_id,
        &mut a.quantity,
        &mut a.price,
        &mut a.rate,
        &mut a.firm_name,
        &mut h.card_item,
        &mut h.card_date,
        &mut h.card_number,
        &mut h.card_rate,
        &mut h.card_supplier,
        &mut h.receipt_card,
        &mut h.receipt_quantity,
        &mut h.receipt_price,
        &mut h.receipt_date,
        &mut h.receipt_number,
        &mut h.item_name,
        &mut h.item_number,
    ]
    .into_iter()
    .flatten()
    {
        if let Some(t) = &mut c.table {
            let _ = b.table(t);
        }
        if b.column(c).is_err() && c.id != 0 {
            // A replacement with the same name needs an explicit choice.
            c.id = 0;
            c.name.clear();
        }
    }
    Some(b.refs)
}
pub(super) async fn install(
    service: &grpc::Service,
    p: &str,
    mut s: api::Settings,
    w: &Writer,
    seller: i64,
    firm: i64,
    iban: &str,
) -> Result<api::Settings> {
    let gate = crate::catalog::shared::read_plan_cache::begin_schema_change(&service.db).await;
    let mut batch = service.batch().await?;
    let id = grpc::enabled(batch.connection(), p).await?;
    let c = Catalog::load(batch.connection(), p).await?;
    s.mappings.clear();
    s.confirmed = true;
    blueprint::bind(&c, &mut s, Mode::Resolve)?;
    crate::catalog::repo::profile_modules::insert_if_missing(batch.connection(), "global", ID)
        .await
        .map_err(crate::error::database)?;
    let mut created = std::collections::HashSet::new();
    for def in definitions(p, &s)? {
        let t = table(&def.table_name, def.global);
        if let Ok(existing) = c.get(&t) {
            for col in &def.columns {
                let actual = c.field(&column(existing, &col.name))?;
                if col.linked_value.is_some() {
                    continue;
                }
                let expected =
                    common::field_type::FieldType::parse(&col.field_type).map_err(|_| invalid())?;
                if let Some(target) = expected.link_target() {
                    let linked = c
                        .links
                        .get(&actual.id)
                        .and_then(|id| c.tables.get(id))
                        .ok_or_else(invalid)?;
                    if linked.name != target {
                        return Err(invalid());
                    }
                } else if actual.field_type != expected {
                    return Err(invalid());
                }
            }
            continue;
        }
        let owner = (def.table_name == "workflow_booking_entries").then(|| {
            common::lifecycle_policy::TableLifecyclePolicy {
                owner_link_column: Some("Booking".into()),
                ..Default::default()
            }
        });
        created.insert(def.table_name.clone());
        execute_post_table_definition_with_projections(batch.transaction(), def, owner).await?;
    }
    let c = Catalog::load(batch.connection(), p).await?;
    let mut changes = ScriptChanges::default();
    // Paid always supplies a zero in the workflow row's own currency, even
    // when an incoming correction has no counted amount.
    let zero = r#"(money-mul (steel_get_column "Paid") 0)"#;
    let signed = |via: &str| {
        let counted = format!(r#"(steel_get_column "{via} Counted amount")"#);
        let payable = format!(r#"(steel_get_column "{via} Payable amount")"#);
        // A credit counts negative whatever sign its payable amount has. Anything
        // else keeps its own, so an overpaid faktúra stays a refund.
        format!(
            r#"(if (has-var? "{via} Counted amount")
                    (if (money-gt {counted} {zero}) {payable}
                        (if (money-lt {counted} {zero}) (money-mul (money-abs {payable}) -1) {zero}))
                    {zero})"#
        )
    };
    let to_pay = format!(
        r#"(if (has-var? "Sent Payable amount") {}
               (if (has-var? "Received Payable amount") {} {zero}))"#,
        signed("Sent"),
        signed("Received")
    );
    for (t, k, script, enforcement) in [
        (
            "workflow_documents",
            "Paid",
            r#"(steel_related_aggregate "sum" "workflow_payments" "Amount" "workflow_payments")"#,
            ScriptEnforcement::Strict,
        ),
        (
            "workflow_documents",
            "To pay",
            to_pay.as_str(),
            ScriptEnforcement::Strict,
        ),
        (
            "workflow_documents",
            "Unpaid",
            r#"(money-sub (steel_get_column "To pay") (steel_get_column "Paid"))"#,
            ScriptEnforcement::Strict,
        ),
        (
            "workflow_items",
            "Quantity in one piece",
            r#"(decimal "1")"#,
            ScriptEnforcement::Overridable,
        ),
    ] {
        if !created.contains(t) {
            continue;
        }
        store_table_script(
            batch.transaction(),
            ScriptDefinition {
                table_definition_id: c.get(&table(t, t == "workflow_documents"))?.id,
                target_column: k.into(),
                script: script.into(),
                description: None,
                display_equation: None,
                enforcement,
            },
            ScriptWritePolicy::Edit,
            &mut changes,
        )
        .await?;
    }
    changes.follow(batch.transaction(), Some(w.actor)).await?;
    let mut plan = Plan::default();
    for target in [RULES, PAIRS] {
        rbac::authorize_catalogue_on(
            batch.connection(),
            rbac::SUPERADMIN,
            c.get(&role(target))?.id,
            action::INSERT,
        )
        .await?;
    }
    if created.contains("workflow_vat_rules") {
        for (rate, category, code) in [
            (23, "S", ""),
            (19, "S", ""),
            (5, "S", ""),
            (0, "Z", ""),
            (0, "AE", "VATEX-EU-AE"),
            (0, "G", "VATEX-EU-G"),
            (0, "K", "VATEX-EU-IC"),
            (0, "E", ""),
            (0, "O", ""),
        ] {
            plan.rows.push(c.planned(
                &table("workflow_vat_rules", true),
                &[
                    (
                        "Name",
                        text(if rate == 0 {
                            crate::i18n::text(&format!(
                                "server-wf-zero-{}",
                                category.to_lowercase()
                            ))
                        } else {
                            format!("{rate} %")
                        }),
                    ),
                    ("Rate", Cell::Decimal(rate.into())),
                    ("VAT category", Cell::Text(category.into())),
                    ("Exemption reason code", Cell::Text(code.into())),
                ],
            )?);
        }
    }
    let pairs = c.get(&role(PAIRS))?.id;
    let parties = c.get(&role(PARTIES))?.id;
    let erp = need(&s.firms)?.id;
    let data = c
        .snapshot(
            batch.connection(),
            rbac::SUPERADMIN,
            &[pairs, parties, erp].into(),
            &[(parties, action::INSERT)],
        )
        .await?;
    let mut own = None;
    for row in data.rows(pairs)? {
        if c.read(row, "Our firm")? == Cell::Integer(1) {
            own = c.read(row, "eFaktúra firm")?.link_id();
        }
    }
    let mut selected = own.unwrap_or(seller);
    if selected == 0 && firm > 0 {
        let f = data.row(erp, firm)?;
        for (src, k) in [
            (&s.register, "Firma"),
            (&s.tax_id, "DIC"),
            (&s.registration_id, "ICO"),
        ] {
            let Some(col) = src else { continue };
            let v = f.read(col)?;
            if v.is_empty() {
                continue;
            }
            if let Some(row) = data
                .rows(parties)?
                .iter()
                .find(|row| c.read(row, k).is_ok_and(|value| value.same_value(&v)))
            {
                selected = row.id;
                break;
            }
        }
    }
    // Structural roles may insert a firm, but cannot rewrite an existing one.
    let mut account_override = None;
    let party = if selected > 0 {
        let row = data.row(parties, selected)?;
        if !iban.is_empty() && c.read(row, "Ucet")? != text(iban) {
            account_override = Some(iban);
        }
        link(selected)
    } else {
        let mut fields = firms::fields(&s, data.row(erp, firm)?)?;
        if !iban.is_empty() {
            fields.push(("Ucet", text(iban)));
        }
        fields.push(("Currency code", text("EUR")));
        plan.push(c.planned(&role(PARTIES), &fields)?, false)
    };
    if own.is_none() {
        let mut pair = vec![("eFaktúra firm", party), ("Our firm", Cell::Integer(1))];
        if firm > 0 {
            pair.push(("Firm", link(firm)));
        }
        plan.rows.push(c.planned(&role(PAIRS), &pair)?);
    }
    plan.apply(&c, &mut batch, w, &[]).await?;
    batch.begin_module_writes(crate::capabilities::RowOptions::new(
        crate::capabilities::ModuleRowOptions {
            posting_templates: Some(Default::default()),
            ..Default::default()
        },
        vec![],
    ))?;
    accounts::install(&c, &mut batch, &mut s, w).await?;
    starter::build(&c, &mut s, account_override)?;
    receive::build(&mut s)?;
    let saved = blueprint::save(batch.connection(), id, p, s).await?;
    batch.finish(Some(gate)).await?;
    Ok(saved)
}
