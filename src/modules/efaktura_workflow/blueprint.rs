use super::*;
use common::blueprint::BlueprintSettings;
use serde::Serialize;
use sqlx::PgConnection;

pub(super) fn bind(c: &Catalog, s: &mut api::Settings, mode: Mode) -> Result<References> {
    let mut b = c.binder(mode);
    for (t, global) in [
        (&mut s.firms, true),
        (&mut s.orders, false),
        (&mut s.entries, false),
        (&mut s.items, false),
        (&mut s.receipts, false),
    ] {
        let t = t.as_mut().ok_or_else(invalid)?;
        b.table(t)?;
        if t.global != global {
            return Err(invalid());
        }
    }
    for col in [
        &mut s.country,
        &mut s.register,
        &mut s.tax_id,
        &mut s.registration_id,
        &mut s.bank_account,
    ]
    .into_iter()
    .flatten()
    {
        if b.column(col)? != c.get(need(&s.firms)?)?.id {
            return Err(invalid());
        }
    }
    if let Some(x) = &mut s.starter {
        for col in [
            &mut x.number,
            &mut x.buyer,
            &mut x.date,
            &mut x.order_reference,
            &mut x.delivery_note,
            &mut x.sales_reference,
            &mut x.parent,
            &mut x.item,
            &mut x.item_id,
            &mut x.quantity,
            &mut x.price,
            &mut x.rate,
            &mut x.firm_name,
        ]
        .into_iter()
        .flatten()
        {
            b.column(col)?;
        }
    }
    if let Some(x) = &mut s.warehouse {
        for col in [
            &mut x.card_item,
            &mut x.card_date,
            &mut x.card_rate,
            &mut x.card_supplier,
            &mut x.card_number,
            &mut x.receipt_card,
            &mut x.receipt_quantity,
            &mut x.receipt_price,
            &mut x.receipt_date,
            &mut x.receipt_number,
            &mut x.item_name,
            &mut x.item_number,
        ]
        .into_iter()
        .flatten()
        {
            b.column(col)?;
        }
    }
    let mut names = std::collections::HashSet::new();
    for n in &mut s.mappings {
        if n.purpose() == api::Purpose::Unspecified
            || n.name.trim().is_empty()
            || !names.insert(n.name.clone())
        {
            return Err(invalid());
        }
        b.mapping(n.mapping.as_mut().ok_or_else(invalid)?)?;
    }
    api::Unit::try_from(s.unit).map_err(|_| invalid())?;
    let mut ledgers = std::collections::HashSet::new();
    for a in &s.accounts {
        if !ledgers.insert(api::Ledger::try_from(a.ledger).map_err(|_| invalid())?) {
            return Err(invalid());
        }
    }
    for t in &s.templates {
        api::Posting::try_from(t.kind).map_err(|_| invalid())?;
    }
    Ok(b.refs)
}
pub(super) async fn save(
    c: &mut PgConnection,
    id: i64,
    profile: &str,
    mut s: api::Settings,
) -> Result<api::Settings> {
    let catalog = Catalog::load(c, profile).await?;
    let refs = bind(&catalog, &mut s, Mode::Resolve)?;
    sqlx::query(
        "INSERT INTO workflow_settings (schema_id, settings) VALUES ($1, $2)
         ON CONFLICT (schema_id) DO UPDATE SET settings = EXCLUDED.settings",
    )
    .bind(id)
    .bind(sqlx::types::Json(&s))
    .execute(&mut *c)
    .await
    .map_err(crate::error::database)?;
    guard(c, id, refs).await?;
    Ok(s)
}

pub(super) async fn release(c: &mut PgConnection, id: i64) -> Result<()> {
    sqlx::query("DELETE FROM workflow_columns WHERE schema_id=$1")
        .bind(id)
        .execute(&mut *c)
        .await
        .map_err(crate::error::database)?;
    Ok(())
}

async fn guard(c: &mut PgConnection, id: i64, refs: References) -> Result<()> {
    release(c, id).await?;
    sqlx::query(
        "INSERT INTO workflow_columns (schema_id,column_id) SELECT $1,unnest($2::bigint[])",
    )
    .bind(id)
    .bind(refs.columns.into_iter().collect::<Vec<_>>())
    .execute(c)
    .await
    .map_err(crate::error::database)?;
    Ok(())
}

pub(super) async fn restore(c: &mut PgConnection, ctx: ModuleContext<'_>) -> Result<()> {
    let Some(mut s) = stored(c, ctx.schema_id).await? else {
        return Ok(());
    };
    let catalog = Catalog::load(c, ctx.profile_name).await?;
    let refs = match bind(&catalog, &mut s, Mode::Resolve) {
        Ok(refs) => refs,
        Err(_) => {
            s.confirmed = false;
            let refs = setup::resolve_fields(&catalog, &mut s).ok_or_else(invalid)?;
            sqlx::query("UPDATE workflow_settings SET settings = $2 WHERE schema_id = $1")
                .bind(ctx.schema_id)
                .bind(sqlx::types::Json(&s))
                .execute(&mut *c)
                .await
                .map_err(crate::error::database)?;
            refs
        }
    };
    guard(c, ctx.schema_id, refs).await
}

async fn stored(c: &mut PgConnection, id: i64) -> Result<Option<api::Settings>> {
    sqlx::query_scalar::<_, sqlx::types::Json<api::Settings>>(
        "SELECT settings FROM workflow_settings WHERE schema_id=$1",
    )
    .bind(id)
    .fetch_optional(c)
    .await
    .map(|s| s.map(|v| v.0))
    .map_err(crate::error::database)
}

pub(super) async fn capture(
    c: &mut PgConnection,
    id: i64,
    mode: Mode,
) -> Result<Option<api::Settings>> {
    let Some(mut s) = stored(c, id).await? else {
        return Ok(None);
    };
    let profile = crate::catalog::repo::profiles::name_by_id(&mut *c, id)
        .await
        .map_err(crate::error::database)?
        .ok_or_else(invalid)?;
    let catalog = Catalog::load(c, &profile).await?;
    if let Err(e) = bind(&catalog, &mut s, mode) {
        if s.confirmed || mode == Mode::Portable {
            return Err(e);
        }
        setup::resolve_fields(&catalog, &mut s).ok_or_else(invalid)?;
    }
    Ok(Some(s))
}
#[derive(Serialize)]
pub(crate) struct Install(api::Settings);
fn decode(s: &BlueprintSettings) -> Result<Option<api::Settings>> {
    s.get(ID)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| invalid())
}
async fn shared_table(c: &mut PgConnection, name: &str) -> Result<Option<i64>> {
    Ok(crate::catalog::repo::tables::find_visible(c, "global", name)
        .await
        .map_err(crate::error::database)?
        .filter(|t| t.is_global)
        .map(|t| t.table_definition_id))
}

pub(super) async fn copy_settings(
    tx: &mut Transaction<'_, Postgres>,
    ctx: &ProfileCopyContext<'_>,
) -> Result<()> {
    let Some(mut s) = capture(tx, ctx.source_schema_id, Mode::Resolve).await? else {
        return Ok(());
    };
    let profile = crate::catalog::repo::profiles::name_by_id(&mut **tx, ctx.source_schema_id)
        .await.map_err(crate::error::database)?.ok_or_else(invalid)?;
    let catalog = Catalog::load(tx, &profile).await?;
    let mut refs = bind(&catalog, &mut s, Mode::Portable)?;
    for name in [ORDERS, BOOKINGS, ENTRIES, ITEMS, GOODS] {
        refs.tables.insert(catalog.get(&role(name))?.id);
    }
    if refs.tables.iter().any(|id| {
        !catalog.tables[id].global && !ctx.table_id_map.contains_key(id)
    }) {
        return Ok(());
    }
    s.confirmed = false;
    save(tx, ctx.target_schema_id, ctx.target_profile_name, s).await?;
    Ok(())
}

impl ProfileBlueprint for WorkflowCapability {
    type ImportOperation = Install;
    fn fields(&self) -> &'static [&'static str] {
        &[ID]
    }
    fn validate(&self, s: &BlueprintSettings) -> Result<()> {
        decode(s).map(|_| ())
    }
    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        _: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>> {
        if table.global || table.name != ORDERS {
            return Ok(vec![]);
        }
        let mut dependencies = vec![];
        for name in [PAIRS, RULES] {
            if let Some(id) = shared_table(tx, name).await? {
                dependencies.push((id, ID.to_owned()));
            }
        }
        Ok(dependencies)
    }
    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        id: i64,
        _: &[i64],
    ) -> Result<BlueprintSettings> {
        let mut out = BlueprintSettings::new();
        if let Some(settings) = capture(tx, id, Mode::Portable).await? {
            out.insert(
                ID.into(),
                serde_json::to_value(settings).map_err(crate::error::internal)?,
            );
        }
        Ok(out)
    }
    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &BlueprintPlanContext<'_>,
        s: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<Install>>> {
        let Some(settings) = decode(s)? else {
            return Ok(vec![]);
        };
        let mut missing = vec![];
        for name in [PAIRS, RULES] {
            let planned = ctx.created_tables.iter().any(|t| t.global && t.name == name);
            if !planned && shared_table(tx, name).await?.is_none() {
                missing.push(BlueprintStep::Conflict {
                    resource: ID.into(),
                    detail: name.into(),
                });
            }
        }
        if !missing.is_empty() {
            return Ok(missing);
        }
        if let Some(id) = ctx.target_schema_id
            && let Some(old) = capture(tx, id, Mode::Portable).await?
        {
            let resource = ID.into();
            let detail = ctx.target_profile_name.into();
            return Ok(vec![if old == settings {
                BlueprintStep::Reuse { resource, detail }
            } else {
                BlueprintStep::Conflict { resource, detail }
            }]);
        }
        Ok(vec![BlueprintStep::Execute(Install(settings))])
    }
}
impl BlueprintOperation for Install {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterScripts
    }
    fn action(&self) -> BlueprintAction {
        BlueprintAction {
            action: BlueprintActionKind::Create,
            resource: ID.into(),
            detail: self
                .0
                .mappings
                .iter()
                .map(|x| x.name.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            differences: None,
        }
    }
    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult> {
        save(
            tx,
            ctx.target_schema_id,
            ctx.target_profile_name,
            api::Settings {
                confirmed: false,
                ..self.0.clone()
            },
        )
        .await?;
        Ok(Default::default())
    }
}
