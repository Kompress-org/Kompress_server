//! Capture the balances that the ordinary update writer is about to change.
//! Read both existing contributions and incoming links so a reversal, a new
//! posting and a transfer all show the affected records before confirmation.
use std::collections::{BTreeMap, BTreeSet};

use common::field_type::RateMode;
use common::proto::kompress::exchange_rates::ConversionEvidence;
use common::proto::kompress::tables_data::{ConversionChange, LedgerTargetChange};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::auth::rbac;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::error::internal;
use crate::ledgers::TouchedTarget;
use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;
use crate::table_definition::models::companion_role;
use crate::tables_data::row_locks::linked_row_id;
use super::ledger_correction::{Snapshot, Table, negative, unsupported};

pub(super) async fn can_post(
    tx: &mut Transaction<'_, Postgres>, table_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
             SELECT 1 FROM table_definition_ledger_postings posting
             JOIN table_definition_columns source ON source.id = posting.source_column_id
             WHERE source.table_definition_id = $1
         ) OR EXISTS (
             SELECT 1 FROM table_scripts script
             JOIN script_dependencies dependency ON dependency.script_id = script.id
             WHERE script.table_definitions_id = $1 AND dependency.dependency_type = $2
         )",
    ).bind(table_id).bind(crate::table_script::dependencies::DependencyKind::LedgerEffect.as_str())
        .fetch_one(&mut **tx).await.map_err(internal)
}

pub(crate) struct Effects {
    pub(super) role: String,
    // Source revisions are captured before any posting changes them.
    pub(super) references: Vec<(i64, i64, i64)>,
    profile: String,
    tables: BTreeMap<i64, Table>,
    before: BTreeMap<TouchedTarget, Snapshot>,
    pub(super) changes: Vec<LedgerTargetChange>,
    pub(super) refresh: BTreeSet<(i64, String)>,
    pub(super) conversions: Vec<ConversionChange>,
    pub(super) conversion_proof: Vec<u8>,
    pub(super) unlisted_records: u32,
    pub(super) changed_rates: BTreeMap<(String, String), BTreeSet<i64>>,
    pub(super) generated_dates: BTreeMap<(String, i64, String), String>,
    pub(super) related: BTreeMap<TouchedTarget, BTreeSet<TouchedTarget>>,
}

impl Effects {
    pub(super) fn new(role: &str, profile: &str) -> Self {
        Self {
            role: role.to_owned(), profile: profile.to_owned(), references: Vec::new(),
            changed_rates: BTreeMap::new(), generated_dates: BTreeMap::new(), related: BTreeMap::new(),
            tables: BTreeMap::new(), before: BTreeMap::new(), changes: Vec::new(),
            refresh: BTreeSet::new(), conversions: Vec::new(), conversion_proof: Vec::new(), unlisted_records: 0,
        }
    }

    pub(super) fn owners(&mut self, row: TouchedTarget, chain: Option<&crate::tables_data::row_locks::OwnerChain>) {
        let Some(chain) = chain else { return };
        for level in &chain.levels {
            for owner in &level.rows {
                let parent = (level.table_id, owner.id);
                self.related.entry(row).or_default().insert(parent);
                self.related.entry(parent).or_default().insert(row);
            }
        }
    }

    pub(super) fn authorize_rates(&self) -> Result<(), Status> {
        rbac::guard::authorize_exchange_rates_for_role(&self.role, &self.profile)
    }

    pub(super) async fn evidence(
        &mut self,
        tx: &mut sqlx::PgConnection,
        id: Option<i64>,
        provisional: bool,
    ) -> Result<Option<ConversionEvidence>, Status> {
        let Some(id) = id else { return Ok(None) };
        let (mut evidence, selection) = crate::modules::exchange_rates::application::review_evidence(
            tx, &self.profile, id,
        ).await?;
        if let Some(table) = evidence.custom_rate_table_definition_id {
            rbac::authorize_catalogue_read_on(tx, &self.role, table).await?;
        }
        if provisional {
            // Preview rolls back the insert. Confirmation allocates its own ID and creation time.
            evidence.evidence_id = 0;
            evidence.evidence_created_at.clear();
        }
        serde_json::to_writer(&mut self.conversion_proof, &selection).map_err(internal)?;
        Ok(Some(evidence))
    }

    pub(super) async fn acceptance(
        &mut self,
        tx: &mut sqlx::PgConnection,
        id: Option<i64>,
    ) -> Result<Option<common::proto::kompress::exchange_rates::AcceptedRate>, Status> {
        let Some(id) = id else { return Ok(None) };
        let quote = crate::modules::exchange_rates::application::accepted_quote(tx, &self.profile, id).await?;
        let public = quote.to_proto();
        if let Some(table) = public.custom_rate_table_definition_id {
            rbac::authorize_catalogue_read_on(tx, &self.role, table).await?;
        }
        // Never bind the provisional metadata ID, which changes at confirmation.
        serde_json::to_writer(&mut self.conversion_proof, &(&quote.selection, &quote.details.evidence))
            .map_err(internal)?;
        Ok(Some(public))
    }

    pub(super) async fn capture_rate(
        &mut self,
        tx: &mut sqlx::PgConnection,
        table: &str,
        id: i64,
        rate_column: &str,
        before: (Option<i64>, bool),
        after: (Option<i64>, bool),
    ) -> Result<(), Status> {
        let before_rate = self.acceptance(tx, before.0).await?;
        let after_rate = self.acceptance(tx, after.0).await?;
        self.conversions.push(ConversionChange {
            table_name: table.to_owned(), id, rate_column: rate_column.to_owned(),
            before_rate, after_rate, before_waiting: before.1, waiting: after.1,
            ..Default::default()
        });
        Ok(())
    }

    pub(super) async fn capture_conversions(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table: &Table,
        id: i64,
        before: &Snapshot,
        after: &Snapshot,
    ) -> Result<(), Status> {
        let links = table.columns.iter()
            .filter(|column| column.generated_role.as_deref() == Some(companion_role::CONVERSION));
        if links.clone().next().is_none() && !table.columns.iter().any(|column| column.field_type.is_exchange_rate()) { return Ok(()) }
        let conversions = crate::column_types::conversion::load(&mut **tx, table.id, &table.columns).await?;
        // Pricing and posting have their own proof links, outside the ordinary
        // conversion definitions. Keep binding those results to the review too.
        for column in links.filter(|link| !conversions.iter().any(|column| column.member.as_ref().is_some_and(|member| member.link == link.physical_name))) {
            let old = before.values[&column.physical_name].link_id();
            let new = after.values[&column.physical_name].link_id();
            if old == new { continue }
            let proof = self.evidence(tx, new, true).await?;
            serde_json::to_writer(&mut self.conversion_proof, &(column.id, old, proof)).map_err(internal)?;
        }
        let names = ColumnNames::from_mappings(&table.columns)?;
        let mut header_rates = BTreeSet::new();
        for column in &conversions {
            let has_amount = |member: &crate::column_types::conversion::ConversionMember| {
                !before.values[&member.amount].is_empty() || !after.values[&member.amount].is_empty()
            };
            let member = column.member.as_ref().filter(|member| has_amount(member));
            if member.is_none() && (conversions.iter().any(|other| other.accepted == column.accepted
                && other.member.as_ref().is_some_and(has_amount)) || !header_rates.insert(&column.accepted)) {
                continue;
            }
            let receipt = |row: &Snapshot| member.and_then(|m| row.values[&m.link].link_id());
            let acceptance = |row: &Snapshot| match &row.values[&column.accepted] {
                Cell::Integer(id) => Some(*id),
                _ => None,
            };
            let old = receipt(before);
            let new = receipt(after);
            let rate_waiting = |row: &Snapshot| {
                let currency = column.fixed_currency.as_deref().or_else(|| {
                    if let Some(field) = column.row_currency.source_currency_field() {
                        return row.source_currencies.get(field).map(String::as_str);
                    }
                    match row.values.get(column.row_currency.stored_currency_column()?) {
                        Some(Cell::Text(code)) => Some(code.as_str()),
                        _ => None,
                    }
                });
                acceptance(row).is_none() && currency.is_some_and(|code| code != column.target.iso_alpha_code)
            };
            let waiting = |row: &Snapshot| match member {
                Some(member) => receipt(row).is_none()
                    && matches!(&row.values[&member.amount], Cell::Money(value) if value.currency() != column.target),
                None => rate_waiting(row),
            };
            let inputs_changed = column.inputs().any(|key| before.values.get(key) != after.values.get(key));
            let requested = self.refresh.contains(&(table.id, column.accepted.clone()));
            let pending = waiting(after);
            if old == new && acceptance(before) == acceptance(after) && !requested && !(inputs_changed && (pending || waiting(before))) {
                continue;
            }
            self.authorize_rates()?;
            if acceptance(before) != acceptance(after) {
                self.changed_rates.entry((table.name.clone(), column.rate_column.clone())).or_default().insert(id);
                // Automatic dates are outputs of the quote, not inputs to it.
                if let Some(local) = &column.selectors
                    && let Some(Cell::Text(mode)) = after.values.get(&local.mode)
                    && matches!(RateMode::parse(mode).map_err(internal)?, RateMode::None | RateMode::Rate)
                {
                    self.generated_dates.insert((table.name.clone(), id, column.rate_column.clone()), names.alias(&local.date)?.to_owned());
                }
            }
            if column.owner_rate.is_some() {
                let (owner, _) = crate::tables_data::row_locks::owner_link(tx, table.id).await?.ok_or_else(unsupported)?;
                rbac::authorize_catalogue_read_on(tx, &self.role, owner).await?;
            }
            serde_json::to_writer(&mut self.conversion_proof, &(
                table.id, table.revision, id, before.revision, after.revision, &column.accepted, member.map(|m| &m.amount),
            )).map_err(internal)?;
            let original = self.evidence(tx, old, false).await?;
            let replacement = self.evidence(tx, new, old != new).await?;
            // The first amount can be added (or the last cleared) during
            // a refresh. Its missing proof cannot describe that side's rate.
            let unrepresented = |row: &Snapshot| {
                !conversions.iter().filter(|other| other.accepted == column.accepted)
                    .filter_map(|other| other.member.as_ref()).any(|m| !row.values[&m.amount].is_empty())
            };
            if member.is_none() || (acceptance(before) != acceptance(after)
                && (unrepresented(before) || unrepresented(after)) && header_rates.insert(&column.accepted))
            {
                self.capture_rate(tx, &table.name, id, &column.rate_column,
                    (acceptance(before), rate_waiting(before)), (acceptance(after), rate_waiting(after))).await?;
                if member.is_none() { continue; }
            }
            self.conversions.push(ConversionChange {
                table_name: table.name.clone(), id,
                amount_column: member.map(|member| names.alias(&member.amount)).transpose()?.unwrap_or_default().to_owned(),
                rate_column: column.rate_column.clone(),
                before: original, after: replacement, before_waiting: waiting(before), waiting: pending,
                ..Default::default()
            });
        }
        Ok(())
    }

    pub(super) async fn capture(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        row_id: i64,
        values: &PhysicalRow<Cell>,
    ) -> Result<Vec<TouchedTarget>, Status> {
        let mut first_seen = Vec::new();
        let mut targets: BTreeSet<TouchedTarget> = sqlx::query_as(
            "SELECT target_table_definition_id, target_row_id FROM quantity_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
             UNION ALL
             SELECT target_table_definition_id, target_row_id FROM boolean_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
             UNION ALL
             SELECT target_table_definition_id, target_row_id FROM enum_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
             UNION ALL
             SELECT target_table_id, target_row_id FROM pending_ledger_inputs
             WHERE source_table_id = $1 AND source_row_id = $2",
        ).bind(table_id).bind(row_id).fetch_all(&mut **tx).await.map_err(internal)?
            .into_iter().collect();
        let links: Vec<(i64, String)> = sqlx::query_as(
            "SELECT l.linked_table_id, c.physical_name
             FROM table_definition_links l
             JOIN table_definition_columns c ON c.id = l.column_id
             WHERE l.source_table_id = $1 AND (
                 EXISTS (SELECT 1 FROM table_definition_ledger_postings p WHERE p.link_column_id = c.id)
                 OR EXISTS (SELECT 1 FROM script_dependencies d WHERE d.link_column_id = c.id AND d.dependency_type = 'quantity_effect')
             )",
        ).bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?;
        for (target, link) in links {
            if let Some(id) = values.get(&link).and_then(linked_row_id) {
                targets.insert((target, id));
            }
        }
        for (target, id) in targets {
            if !self.tables.contains_key(&target) {
                let name: String = sqlx::query_scalar(
                    "SELECT table_name FROM table_definitions WHERE id = $1 AND NOT deleted",
                ).bind(target).fetch_one(&mut **tx).await.map_err(internal)?;
                let table = Table::for_review(tx, &self.role, &self.profile, &name).await?;
                if table.id != target { return Err(unsupported()) }
                self.tables.insert(target, table);
            }
            if !self.before.contains_key(&(target, id)) {
                let mut before = self.tables[&target].read(tx, id).await?;
                for column in crate::table_script::waiting::load(tx, target, id).await?.into_keys() {
                    before.values.insert(column, Cell::Empty);
                }
                self.before.insert((target, id), before);
                first_seen.push((target, id));
            }
        }
        Ok(first_seen)
    }

    pub(super) async fn finish(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        touched: &BTreeSet<TouchedTarget>,
    ) -> Result<(), Status> {
        for &(target, id) in touched {
            let before = self.before.get(&(target, id)).ok_or_else(unsupported)?;
            let table = &self.tables[&target];
            let mut after = table.read(tx, id).await?;
            let policy = load_table_lifecycle_policy(&mut **tx, target).await?;
            let blocked_columns = table.columns.iter()
                .filter(|column| policy.nonnegative_ledger_columns.contains(&column.physical_name)
                    && negative(&after.values[&column.physical_name]))
                .map(|column| column.display_name.clone()).collect();
            // The physical balance can be partial while another contribution
            // waits. Apply the same visibility rule as the record reader.
            for column in crate::table_script::waiting::load(tx, target, id).await?.into_keys() {
                after.values.insert(column, Cell::Empty);
            }
            let mut changes = table.changes(id, before, &after, false).changes;
            changes.retain(|change| !table.columns.iter().any(|column| {
                column.display_name == change.column && (column.field_type.is_exchange_rate()
                    || column.generated_role.as_deref() == Some(companion_role::CONVERSION))
            }));
            self.changes.push(LedgerTargetChange {
                table_name: table.name.clone(), id, blocked_columns, changes,
            });
        }
        Ok(())
    }
}
