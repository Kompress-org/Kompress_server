//! Show live uses of an accepted rate, including headers with no amounts.
//! A later unrelated edit can advance the row revision without replacing a proof.
use common::proto::kompress::exchange_rates::{
    CustomRateUsageAmount, CustomRateUsageRow, CustomRateUsageState as State,
    ListCustomRateUsageRequest, ListCustomRateUsageResponse,
};
use sqlx::{PgConnection, PgPool};
use tonic::{Code, Status};

use super::{CUSTOM_EXCHANGE_RATES_TABLE_NAME, storage};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings,
    row_data::ColumnNames,
    table_source::{self, quote},
};
use crate::column_types::conversion::{self, ConversionColumn};
use crate::error::internal;
use crate::modules::accounting::posting::{ManualConversionLines, manual_conversion_lines};
use crate::table_definition::{
    managed_table::ManagedTableKind,
    models::companion_role,
    operations::post_table_definition::{
        TableIdentifierKind, validate_table_identifier, validate_user_profile,
    },
};
use crate::tables_data::{RetirementView, row_locks::FreezeState};

const PAGE_SIZE: usize = 100;

fn validate(request: &ListCustomRateUsageRequest) -> Result<(), Status> {
    validate_user_profile(&request.profile_name)?;
    if request.custom_rate_record_id <= 0 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-7c0c276b5d95",
        ));
    }
    let table = &request.after_table_name;
    if table.is_empty() && request.after_record_id == 0 {
        return Ok(());
    }
    if request.after_record_id <= 0
        || validate_table_identifier(
            table,
            TableIdentifierKind::Reference {
                label: "after_table_name",
            },
        )
        .is_err()
    {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-custom-rate-usage-cursor",
        ));
    }
    Ok(())
}

#[derive(sqlx::FromRow)]
struct Table {
    id: i64,
    table_name: String,
    root_name: String,
    table_kind: ManagedTableKind,
    proof_columns: Vec<i64>,
}

struct Amount {
    alias: String,
    link: String,
    origin: Origin,
}

enum Origin {
    Ordinary(ConversionColumn),
    Acceptance(ConversionColumn),
    Pricing(String),
    Posting(String),
}

impl Amount {
    fn conversion(&self) -> Option<&ConversionColumn> {
        match &self.origin {
            Origin::Ordinary(column) | Origin::Acceptance(column) => Some(column),
            Origin::Pricing(_) | Origin::Posting(_) => None,
        }
    }

    fn target(&self) -> Option<&str> {
        match &self.origin {
            Origin::Ordinary(column) => column.member.as_ref().map(|member| member.converted.as_str()),
            Origin::Acceptance(_) => None,
            Origin::Pricing(physical) => Some(physical),
            // A posting's evidence refers to the journal line, not the source row.
            Origin::Posting(_) => None,
        }
    }
}

#[derive(sqlx::FromRow)]
struct Record {
    id: i64,
    row_revision: i64,
    freeze_states: Vec<Option<String>>,
    locked_columns: Vec<String>,
    positions: Vec<i32>,
    versions: Vec<i64>,
}

impl Record {
    fn into_row(
        self,
        table: &str,
        amounts: &[Amount],
        can_update: bool,
    ) -> Result<CustomRateUsageRow, Status> {
        let mut freeze = FreezeState::Open;
        for state in &self.freeze_states {
            let state = state
                .as_deref()
                .ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
            freeze = freeze.max(FreezeState::parse(state)?);
        }
        let mut state = match freeze {
            FreezeState::Open => State::ReadOnly,
            FreezeState::Frozen => State::Locked,
            FreezeState::Sealed => State::Sealed,
        };
        let mut matched = Vec::new();
        for (index, version) in self.positions.into_iter().zip(self.versions) {
            let amount = &amounts[index as usize];
            let column = amount.conversion();
            let inherited = column.is_some_and(|c| c.inherit_owner_rate);
            let mut refreshable = false;
            if can_update
                && freeze == FreezeState::Open
                && let Some(local) = column.filter(|_| !inherited)
            {
                // A refresh writes the entire shared selector, even if the
                // user opened the review from just one member.
                let locked = amounts
                    .iter()
                    .filter_map(Amount::conversion)
                    .filter(|c| c.rate == local.rate)
                    .any(|c| {
                        c.outputs().chain([c.rate.as_str(), c.rate_mode.as_str()])
                            .any(|name| self.locked_columns.iter().any(|locked| locked == name))
                    });
                if !locked {
                    state = State::Editable;
                    refreshable = true;
                } else if state != State::Editable {
                    state = State::Locked;
                }
            }
            matched.push(CustomRateUsageAmount {
                amount_column: amount.alias.clone(),
                rate_column: column.map(|c| c.rate_column.clone()).unwrap_or_default(),
                custom_rate_version: version,
                inherit_owner_rate: inherited,
                refreshable,
            });
        }
        Ok(CustomRateUsageRow {
            table_name: table.to_owned(),
            record_id: self.id,
            row_revision: self.row_revision,
            state: state.into(),
            amounts: matched,
        })
    }
}

struct Proofs {
    sql: String,
    schema_id: i64,
    rates_id: i64,
    rate_id: i64,
}

impl Proofs {
    async fn manual_rows(
        &self,
        conn: &mut PgConnection,
        table: &Table,
        lines: &ManualConversionLines,
        after: i64,
        limit: usize,
    ) -> Result<Vec<CustomRateUsageRow>, Status> {
        let mappings = load_table_column_mappings(&mut *conn, table.id, &[])
            .await
            .map_err(internal)?;
        let names = ColumnNames::from_mappings(&mappings)?;
        let alias = names.alias(lines.amount_column)?;
        let rows = sqlx::query_as::<_, (i64, i64, i64)>(sqlx::AssertSqlSafe(format!(
            "WITH proofs AS ({})
             SELECT live.id, live.row_revision, proof.version
             FROM proofs proof JOIN {} live ON live.proof_id = proof.id
               AND live.id = (proof.usage ->> 'record_id')::BIGINT
             WHERE live.id > $4 AND NOT proof.is_rate AND proof.usage -> 'table_definition_id' = to_jsonb($5::BIGINT)
               AND proof.usage ->> 'column_physical_name' = $6
             ORDER BY live.id LIMIT $7",
            self.sql, lines.relation,
        )))
        .bind(self.schema_id)
        .bind(self.rates_id)
        .bind(self.rate_id)
        .bind(after)
        .bind(table.id)
        .bind(lines.amount_column)
        .bind(limit as i64)
        .fetch_all(conn)
        .await
        .map_err(internal)?;
        Ok(rows.into_iter().map(|(record_id, row_revision, custom_rate_version)| {
            CustomRateUsageRow {
                table_name: table.table_name.clone(),
                record_id,
                row_revision,
                state: State::ReadOnly.into(),
                amounts: vec![CustomRateUsageAmount {
                    amount_column: alias.to_owned(),
                    custom_rate_version,
                    ..Default::default()
                }],
            }
        }).collect())
    }

    async fn rows(
        &self,
        conn: &mut PgConnection,
        modules: &crate::capabilities::CapabilityRegistry,
        table: Table,
        can_update: bool,
        after: i64,
        limit: usize,
    ) -> Result<Vec<CustomRateUsageRow>, Status> {
        let mappings = load_table_column_mappings(&mut *conn, table.id, &[])
            .await
            .map_err(internal)?;
        let names = ColumnNames::from_mappings(&mappings)?;
        let visibility = modules.column_visibility(&table.table_name, &mappings)?;
        let conversions = conversion::load(&mut *conn, table.id, &mappings).await?;
        let accounting = if modules.contains("accounting") {
            crate::modules::accounting::accounting_columns(conn, table.id).await?
        } else {
            None
        };
        let mut amounts = Vec::new();
        for link in mappings
            .iter()
            .filter(|c| table.proof_columns.contains(&c.id))
        {
            let physical = link
                .generated_from_physical_column
                .as_deref()
                .ok_or_else(|| internal("Conversion proof has no source amount"))?;
            if !visibility.is_visible(&link.display_name) {
                continue;
            }
            let mut add = |physical: &str, origin| -> Result<(), Status> {
                let alias = names.alias(physical)?;
                if visibility.is_visible(alias) {
                    amounts.push(Amount {
                        alias: alias.to_owned(),
                        link: link.physical_name.clone(),
                        origin,
                    });
                }
                Ok(())
            };
            if let Some(column) = conversions.iter().find(|c| c.member.as_ref().is_some_and(|member| member.link == link.physical_name)) {
                if visibility.is_visible(&column.rate_column) { add(physical, Origin::Ordinary(column.clone()))?; }
            } else if let Some(posting) = accounting
                .as_ref()
                .filter(|posting| posting.debit == physical)
            {
                // Both sides use one companion. Only the nonzero side was posted.
                for side in [&posting.debit, &posting.credit] {
                    add(side, Origin::Posting(side.clone()))?;
                }
            } else {
                add(physical, Origin::Pricing(physical.to_owned()))?;
            }
        }
        let mut seen = std::collections::BTreeSet::new();
        for column in &conversions {
            if seen.insert(&column.accepted) && visibility.is_visible(&column.rate_column) {
                amounts.push(Amount {
                    alias: String::new(),
                    link: column.accepted.clone(),
                    origin: Origin::Acceptance(column.clone()),
                });
            }
        }
        if amounts.is_empty() {
            return Ok(Vec::new());
        }
        let source = table_source::load(&mut *conn, table.id).await?;
        let can_update = can_update
            && table.table_kind == ManagedTableKind::Dynamic
            && source.storage.is_none()
            && mappings
                .iter()
                .all(|c| visibility.is_visible(&c.display_name));
        let status = RetirementView::load(conn, table.id, &source).await?;
        let live = source.read_sql();
        let targets = amounts.iter().map(Amount::target).collect::<Vec<_>>();
        // Each branch can use the generated link index. Collapse hits by
        // live record before applying the page limit, keeping every amount.
        let links = amounts
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let side = match &column.origin {
                    Origin::Posting(side) => format!(" AND NOT proof.is_rate AND live.{} <> 0", quote(side)),
                    Origin::Acceptance(rate) => {
                        let mut clause = " AND proof.is_rate".to_string();
                        for member in conversions.iter().filter(|c| c.accepted == rate.accepted).filter_map(|c| c.member.as_ref()) {
                            clause.push_str(&format!(" AND live.{} IS NULL", quote(&member.link)));
                        }
                        clause
                    }
                    _ => " AND NOT proof.is_rate".to_string(),
                };
                format!(
                    "SELECT live.id, {index} AS slot, proof.version
                     FROM {live} live JOIN proofs proof ON proof.id = live.{}
                     WHERE live.id > $4 AND NOT live.deleted{side}
                       AND (($7::TEXT[])[{slot}] IS NULL OR (
                           proof.usage -> 'table_definition_id' = to_jsonb($5::BIGINT)
                           AND proof.usage -> 'record_id' = to_jsonb(live.id)
                           AND proof.usage ->> 'column_physical_name' = ($7::TEXT[])[{slot}]
                       ))",
                    quote(&column.link),
                    slot = index + 1,
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        let records = sqlx::query_as::<_, Record>(sqlx::AssertSqlSafe(format!(
            "WITH proofs AS ({}), hits AS ({links}), grouped AS (
                SELECT id, array_agg(slot ORDER BY slot) AS positions, array_agg(version ORDER BY slot) AS versions
                FROM hits GROUP BY id
             )
             SELECT grouped.*, status.row_revision, status.freeze_states,
                    ARRAY(SELECT unnest(held.locked_columns) FROM table_row_locks held
                          WHERE held.schema_id = $1 AND held.table_definition_id = $5
                            AND held.row_id = grouped.id) AS locked_columns
             FROM grouped JOIN {} status ON status.id = grouped.id
             WHERE status.retired_at IS NULL
             ORDER BY grouped.id LIMIT $6",
            self.sql, status.relation,
        )))
        .bind(self.schema_id)
        .bind(self.rates_id)
        .bind(self.rate_id)
        .bind(after)
        .bind(table.id)
        .bind(limit as i64)
        .bind(targets)
        .fetch_all(conn)
        .await
        .map_err(internal)?;
        records
            .into_iter()
            .map(|r| r.into_row(&table.table_name, &amounts, can_update))
            .collect()
    }
}

pub(super) async fn list(
    pool: &PgPool,
    role: &str,
    request: ListCustomRateUsageRequest,
) -> Result<ListCustomRateUsageResponse, Status> {
    validate(&request)?;
    let profile = &request.profile_name;
    rbac::guard::authorize_exchange_rates_for_role(role, profile)?;
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    let modules = crate::capabilities::for_profile_on(&mut tx, profile).await?;
    if !modules.contains("exchange_rates") {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-final-879da0eef430",
        ));
    }
    let (rates_id, rates) = storage::source(&mut *tx, profile, CUSTOM_EXCHANGE_RATES_TABLE_NAME)
        .await?
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
    rbac::authorize_catalogue_read_on(&mut tx, role, rates_id).await?;
    let current_rate_version = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT version FROM {} rates WHERE id = $1 AND NOT deleted",
        rates.read_sql(),
    )))
    .bind(request.custom_rate_record_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-60de363f3674"))?;

    let (conversions_id, conversions) = storage::source(&mut *tx, profile, storage::CONVERSIONS)
        .await?
        .ok_or_else(|| crate::i18n::status(Code::FailedPrecondition, "server-72018ff7d239"))?;
    let (_, metadata) = storage::source(&mut *tx, profile, storage::METADATA)
        .await?
        .ok_or_else(|| crate::i18n::status(Code::FailedPrecondition, "server-073f1d742542"))?;
    let proofs = Proofs {
        schema_id: rates.schema_id,
        rates_id,
        rate_id: request.custom_rate_record_id,
        sql: format!(
            "SELECT COALESCE(conversion.id, evidence.id) AS id, evidence.usage,
                    evidence.usage ->> 'kind' = 'accepted_rate' AS is_rate,
                    (evidence.provider_evidence ->> 'custom_rate_version')::BIGINT AS version
             FROM {} evidence LEFT JOIN {} conversion ON conversion.metadata_id = evidence.id AND conversion.schema_id = $1
             WHERE evidence.schema_id = $1 AND evidence.module_id = 'exchange_rates'
               AND ((evidence.usage ->> 'kind' = 'record' AND conversion.id IS NOT NULL)
                    OR evidence.usage ->> 'kind' = 'accepted_rate')
               AND evidence.provider_evidence ->> 'custom_rate_record_id' IS NOT NULL
               AND evidence.provider_evidence -> 'custom_rate_table_definition_id' = to_jsonb($2::BIGINT)
               AND evidence.provider_evidence -> 'custom_rate_record_id' = to_jsonb($3::BIGINT)",
            metadata.physical_relation(), conversions.physical_relation(),
        ),
    };
    let manual = if modules.contains("accounting") {
        manual_conversion_lines(&mut tx, profile, role, conversions_id).await?
    } else {
        None
    };
    let tables = sqlx::query_as::<_, Table>(
        r#"SELECT t.id, t.table_name, COALESCE(root.table_name, t.table_name) AS root_name, t.table_kind,
                  array_remove(array_agg(CASE WHEN col.generated_role = $3 THEN col.id END), NULL) AS proof_columns
           FROM active_table_definitions t
           LEFT JOIN table_definition_links link ON link.source_table_id = t.id AND link.linked_table_id = $2
           LEFT JOIN table_definition_columns col ON col.id = link.column_id AND col.table_definition_id = t.id
           LEFT JOIN active_table_definitions root ON root.id = t.root_table_definition_id AND root.schema_id = t.schema_id
           WHERE t.schema_id = $1 AND NOT t.is_global AND (col.generated_role = $3 OR t.id = $5
               OR EXISTS (SELECT 1 FROM table_definition_rates rate JOIN table_definition_columns c ON c.id = rate.rate_column_id
                          WHERE c.table_definition_id = t.id))
             AND t.table_name COLLATE "C" >= $4
             AND (t.root_table_definition_id IS NULL OR root.id IS NOT NULL)
           GROUP BY t.id, t.table_name, root.table_name, t.table_kind
           ORDER BY t.table_name COLLATE "C""#,
    )
    .bind(rates.schema_id)
    .bind(conversions_id)
    .bind(companion_role::CONVERSION)
    .bind(&request.after_table_name)
    .bind(manual.as_ref().map(|lines| lines.table_id))
    .fetch_all(&mut *tx)
    .await
    .map_err(internal)?;
    let mut rows = Vec::new();
    for table in tables {
        let object = rbac::table_object(profile, &table.root_name);
        let allowed =
            rbac::allowed_table_actions(role, &object, false, &[action::READ, action::UPDATE])?;
        if !allowed.contains(&action::READ) {
            continue;
        }
        let after = if table.table_name == request.after_table_name {
            request.after_record_id
        } else {
            0
        };
        let remaining = PAGE_SIZE + 1 - rows.len();
        let page = if let Some(lines) = manual.as_ref().filter(|lines| lines.table_id == table.id) {
            proofs.manual_rows(&mut tx, &table, lines, after, remaining).await?
        } else {
            proofs
                .rows(
                    &mut tx,
                    &modules,
                    table,
                    allowed.contains(&action::UPDATE),
                    after,
                    remaining,
                )
                .await?
        };
        rows.extend(page);
        if rows.len() > PAGE_SIZE {
            break;
        }
    }
    tx.commit().await.map_err(internal)?;
    let has_more = rows.len() > PAGE_SIZE;
    rows.truncate(PAGE_SIZE);
    Ok(ListCustomRateUsageResponse {
        rows,
        has_more,
        current_rate_version,
    })
}
