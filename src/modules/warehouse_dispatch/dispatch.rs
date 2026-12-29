use super::{
    api::{DispatchOutcome as Outcome, DispatchResult, DispatchState, OrderRequest},
    definition::{self, Binding},
    *,
};
use crate::{
    auth::rbac::{self, action},
    capabilities::{RowOptions, runtime::selection::for_profile_on},
    catalog::shared::{cell::Cell, row_data::PhysicalRow, table_resolution::resolve_visible_table},
    db::DatabaseContext,
    modules::connect_tables::transfer::{self, Filter, Record, Store},
    search::IndexCommand,
    tables_data::{
        grpc::{UserTablePreferences, load_user_table_preferences},
        operations::{
            post_table_data::{IncomingRow, TransactionalInsert},
            row_batch::{MappedLinks, MappedRow, RowBatch},
        },
        write_transaction,
    },
};
use common::proto::kompress::tables_data::PutTableDataRequest;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashMap};
use tonic::{Request, Response};
use uuid::Uuid;
use warehouse_dispatch::{Difference, Plan, Quantities};

pub(crate) struct Service {
    pub db: DatabaseContext,
    pub indexer: tokio::sync::mpsc::Sender<IndexCommand>,
}

#[tonic::async_trait]
impl api::warehouse_dispatch_server::WarehouseDispatch for Service {
    async fn get_status(
        &self,
        request: Request<OrderRequest>,
    ) -> Result<Response<api::DispatchStatus>> {
        let role = rbac::role_of(&self.db, &request).await?;
        let input = request.into_inner();
        let mut tx = write_transaction::begin(&self.db).await?;
        let state = match status(&mut tx, &role, &input).await {
            Err(s) if s.code() == Code::PermissionDenied => DispatchState::Disabled,
            other => other?,
        };
        Ok(Response::new(api::DispatchStatus {
            state: state.into(),
        }))
    }

    async fn dispatch(&self, request: Request<OrderRequest>) -> Result<Response<DispatchResult>> {
        let role = rbac::role_of(&self.db, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let preferences = load_user_table_preferences(&self.db, actor).await?;
        let input = request.into_inner();
        write_transaction::retry(|| async {
            let options = RowOptions::new(Default::default(), vec![]);
            let mut batch = RowBatch::begin(&self.db, &self.indexer, options).await?;
            let result = execute(&mut batch, &role, actor, &preferences, &input).await?;
            if matches!(result.outcome(), Outcome::Issued | Outcome::AlreadyIssued) {
                batch.commit().await?;
            }
            // All refusals drop the transaction, including locks and any staged writes.
            Ok(Response::new(result))
        })
        .await
    }
}

async fn configuration(
    db: &mut PgConnection,
    input: &OrderRequest,
    role: &str,
) -> Result<Option<api::Definition>> {
    if !for_profile_on(db, &input.profile).await?.contains(ID) {
        return Ok(None);
    }
    let table = resolve_visible_table(&mut *db, &input.profile, &input.table).await?;
    if table.is_global {
        return Ok(None);
    }
    rbac::authorize_catalogue_read_on(db, role, table.table_definition_id).await?;
    definition::load(db, table.schema_id, Some(table.table_definition_id)).await
}

async fn authorize(store: &mut Store<'_>, binding: &Binding<'_>) -> Result<()> {
    let issues = need(&binding.target.table)?.id;
    let posting = need(&binding.posting.table)?.id;
    for id in [
        issues,
        posting,
        need(&binding.each.table)?.id,
        need(&binding.stock.table)?.id,
    ] {
        store.relation(id).await?;
    }
    rbac::authorize_catalogue_on(store.db, store.role, issues, action::INSERT).await?;
    rbac::authorize_catalogue_on(store.db, store.role, posting, action::UPDATE).await
}

async fn linked_issues(
    store: &mut Store<'_>,
    binding: &Binding<'_>,
    order: i64,
) -> Result<Vec<Record>> {
    let mut filter = Filter::linked(binding.issue_order, order);
    // Retiring a movement does not remove its ledger contribution.
    filter.include_retired = true;
    store.rows(need(&binding.target.table)?.id, filter).await
}

async fn status(db: &mut PgConnection, role: &str, input: &OrderRequest) -> Result<DispatchState> {
    let Some(def) = configuration(db, input, role).await? else {
        return Ok(DispatchState::Unavailable);
    };
    if input.row_id <= 0 {
        return Ok(DispatchState::Disabled);
    }
    let binding = Binding::from(&def)?;
    let mut store = Store::new(db, role);
    let order = store.get(binding.order.id, input.row_id).await?;
    let Cell::Text(value) = order.read(binding.state)? else {
        return Err(invalid());
    };
    if value == def.issued_state {
        return Ok(DispatchState::Issued);
    }
    if value == def.ready_state {
        if transfer::revision(store.db, order.table, order.id).await? != Some(input.row_revision) {
            return Ok(DispatchState::Disabled);
        }
        authorize(&mut store, &binding).await?;
        return Ok(DispatchState::Ready);
    }
    // A final invoice may have been issued directly from the ready state.
    let relation = store.relation(binding.order.id).await?;
    let state = relation.column(binding.state.id)?;
    if state
        .field_type
        .enum_ledger_options()
        .is_some_and(|o| o.is_final(&value))
    {
        let issues = linked_issues(&mut store, &binding, order.id).await?;
        if !issues.is_empty() {
            match quantities(&mut store, &binding, &order, issues).await {
                Ok((requested, issued, _))
                    if matches!(
                        requested.plan(&issued, &BTreeMap::new()),
                        Ok(Plan::AlreadyIssued)
                    ) =>
                {
                    return Ok(DispatchState::Issued);
                }
                Err(status) if status.code() != Code::FailedPrecondition => return Err(status),
                _ => {}
            }
        }
    }
    Ok(DispatchState::Disabled)
}

fn add_line(
    quantities: &mut Quantities,
    table: &str,
    row: i64,
    card: &Cell,
    quantity: &Cell,
) -> Result<()> {
    let bad_line = || {
        crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-dispatch-line",
            &[("table", table.into()), ("row", row.to_string())],
        )
    };
    let card = card.link_id().ok_or_else(bad_line)?;
    let Cell::Decimal(amount) = quantity else {
        return Err(bad_line());
    };
    quantities.add(card, *amount).map_err(|_| bad_line())
}

async fn quantities(
    store: &mut Store<'_>,
    binding: &Binding<'_>,
    order: &Record,
    issues: Vec<Record>,
) -> Result<(Quantities, Quantities, Vec<PhysicalRow<Cell>>)> {
    let line_table = need(&binding.each.table)?;
    let issue_table = need(&binding.target.table)?;
    let lines = store
        .rows(line_table.id, Filter::linked(binding.each, order.id))
        .await?;
    if lines.is_empty() {
        return Err(refused("server-dispatch-empty"));
    }
    let destination = store.relation(issue_table.id).await?;
    let card_key = &destination.column(binding.issue_card.id)?.physical_name;
    let quantity_key = &destination.column(binding.issue_quantity.id)?.physical_name;
    let mut requested = Quantities::default();
    let mut mapped = Vec::with_capacity(lines.len());
    for line in lines {
        let fields = transfer::direct_row(binding.target, &destination, order, &line)?;
        add_line(
            &mut requested,
            &line_table.name,
            line.id,
            fields.get(card_key).ok_or_else(invalid)?,
            fields.get(quantity_key).ok_or_else(invalid)?,
        )?;
        mapped.push(fields);
    }
    let mut issued = Quantities::default();
    for issue in issues {
        add_line(
            &mut issued,
            &issue_table.name,
            issue.id,
            &issue.read(binding.issue_card)?,
            &issue.read(binding.issue_quantity)?,
        )?;
    }
    Ok((requested, issued, mapped))
}

fn discrepancies(
    outcome: Outcome,
    differences: Vec<Difference>,
    cards: &BTreeMap<i64, Record>,
    binding: &Binding<'_>,
) -> Result<DispatchResult> {
    let discrepancies = differences
        .into_iter()
        .map(|d| {
            let card = cards.get(&d.card).ok_or_else(invalid)?;
            let name = |column| -> Result<String> {
                match card.read(column)? {
                    Cell::Text(text) => Ok(text),
                    Cell::Empty => Ok(String::new()),
                    _ => Err(invalid()),
                }
            };
            Ok(api::Discrepancy {
                card_id: d.card,
                card: name(binding.number)?,
                product: name(binding.product)?,
                required: d.required.to_string(),
                available: d.actual.to_string(),
                missing: d
                    .required
                    .checked_sub(d.actual)
                    .ok_or_else(invalid)?
                    .to_string(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(DispatchResult {
        outcome: outcome.into(),
        discrepancies,
        issue_ids: vec![],
    })
}

async fn execute(
    batch: &mut RowBatch<'_>,
    role: &str,
    actor: Uuid,
    preferences: &UserTablePreferences,
    input: &OrderRequest,
) -> Result<DispatchResult> {
    let def = configuration(batch.connection(), input, role)
        .await?
        .ok_or_else(invalid)?;
    let binding = Binding::from(&def)?;
    let issue_table = need(&binding.target.table)?;
    let card_table = need(&binding.stock.table)?;
    let mut store = Store::new(batch.connection(), role);
    authorize(&mut store, &binding).await?;
    store.lock(binding.order.id, input.row_id).await?;
    let order = store.get(binding.order.id, input.row_id).await?;
    let Cell::Text(current) = order.read(binding.state)? else {
        return Err(invalid());
    };
    if current != def.ready_state && current != def.issued_state {
        return Err(refused("server-dispatch-not-ready"));
    }
    let issues = linked_issues(&mut store, &binding, order.id).await?;
    let mut issue_ids = issues.iter().map(|r| r.id).collect::<Vec<_>>();
    if current == def.issued_state {
        return Ok(DispatchResult {
            outcome: Outcome::AlreadyIssued.into(),
            issue_ids,
            ..Default::default()
        });
    }
    if transfer::revision(store.db, order.table, order.id).await? != Some(input.row_revision) {
        return Err(crate::modules::stale_change(crate::i18n::status(
            Code::Aborted,
            "server-dispatch-stale",
        )));
    }

    let (requested, issued, mapped) = quantities(&mut store, &binding, &order, issues).await?;
    let ids = requested.cards(&issued);
    for id in &ids {
        store.lock(card_table.id, *id).await?;
    }
    let mut cards = BTreeMap::new();
    let mut stock = BTreeMap::new();
    for card in store
        .rows(
            card_table.id,
            Filter {
                ids: ids.iter().copied().collect(),
                include_retired: !issued.is_empty(),
                ..Default::default()
            },
        )
        .await?
    {
        let amount = match card.read(binding.stock)? {
            Cell::Decimal(value) => value,
            Cell::Empty => Decimal::ZERO,
            _ => return Err(invalid()),
        };
        stock.insert(card.id, amount);
        cards.insert(card.id, card);
    }
    if cards.len() != ids.len() {
        return Err(refused("server-dispatch-card"));
    }
    let outcome = match requested.plan(&issued, &stock).map_err(|_| invalid())? {
        Plan::Shortage(items) => return discrepancies(Outcome::Shortage, items, &cards, &binding),
        Plan::Mismatch(items) => return discrepancies(Outcome::Mismatch, items, &cards, &binding),
        Plan::AlreadyIssued => Outcome::AlreadyIssued,
        Plan::Issue => Outcome::Issued,
    };

    let posting_table = need(&binding.posting.table)?;
    let writers = store
        .rows(
            posting_table.id,
            Filter::linked(binding.posting_order, order.id),
        )
        .await?;
    let [writer] = writers.as_slice() else {
        return Err(refused("server-dispatch-writer"));
    };
    let posting_relation = store.relation(posting_table.id).await?;
    let key = posting_relation
        .column(binding.posting.id)?
        .physical_name
        .clone();
    store.lock(posting_table.id, writer.id).await?;
    let expected_revision = transfer::revision(store.db, posting_table.id, writer.id)
        .await?
        .ok_or_else(invalid)?;
    if outcome == Outcome::Issued {
        for data in mapped {
            let row = batch
                .insert(TransactionalInsert {
                    profile_name: input.profile.clone(),
                    table_name: issue_table.name.clone(),
                    actor,
                    row: IncomingRow::Connected(MappedRow { data, sources: &[] }),
                    user_timezone: preferences.timezone.clone(),
                    phone_country: Some(preferences.phone_country.clone()),
                })
                .await?;
            issue_ids.push(row);
        }
    }

    let request = PutTableDataRequest {
        profile_name: input.profile.clone(),
        table_name: posting_table.name.clone(),
        id: writer.id,
        expected_revision,
        data: Default::default(),
    };
    let data =
        PhysicalRow::from_storage(HashMap::from([(key, Cell::Text(def.issued_state.clone()))]));
    let permission = state::Posting {
        order: (order.table, order.id),
        writer: (posting_table.id, writer.id),
    };
    state::POSTING
        .scope(
            permission,
            batch.update_mapped(
                request,
                MappedRow { data, sources: &[] },
                MappedLinks::RequireReview,
                &[],
                actor,
                &preferences.timezone,
                Some(&preferences.phone_country),
            ),
        )
        .await?;
    let mut store = Store::new(batch.connection(), role);
    if store
        .get(order.table, order.id)
        .await?
        .read(binding.state)?
        != Cell::Text(def.issued_state.clone())
    {
        return Err(refused("server-dispatch-writer"));
    }
    Ok(DispatchResult {
        outcome: outcome.into(),
        issue_ids,
        ..Default::default()
    })
}
