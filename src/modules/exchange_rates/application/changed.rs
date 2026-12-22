//! Tell a record that a rate it uses was corrected afterwards. The record
//! keeps its accepted rate until someone reviews and accepts the new one.
use std::collections::BTreeSet;

use common::proto::kompress::exchange_rates::{
    ChangedRate, ListChangedRatesRequest, ListChangedRatesResponse,
};
use sqlx::PgPool;
use tonic::{Code, Status};

use super::{AcceptedQuote, accepted_quote};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{column_mapping::load_table_column_mappings, table_source};
use crate::column_types::{conversion, row_currency::CurrencySources};
use crate::currency_conversion::{ConversionDetails, RateRequest};
use crate::error::internal;
use crate::tables_data::{RetirementView, row_locks::FreezeState};

/// Another publication of the same number is not a change worth a review.
fn same_rate(used: &ConversionDetails, current: &ConversionDetails) -> bool {
    let ratio = match (used.target_units, used.source_units, current.target_units, current.source_units) {
        (Some(target), Some(source), Some(new_target), Some(new_source)) => {
            target.checked_mul(new_source) == new_target.checked_mul(source)
        }
        _ => true,
    };
    ratio && used.rate_date == current.rate_date
}

pub(super) async fn list(
    pool: &PgPool,
    role: &str,
    request: ListChangedRatesRequest,
) -> Result<ListChangedRatesResponse, Status> {
    let profile = &request.profile_name;
    rbac::guard::authorize_exchange_rates_for_role(role, profile)?;
    rbac::authorize_table_for_role(pool, role, profile, &request.table_name, action::READ).await?;
    let table = crate::catalog::shared::table_resolution::resolve_visible_table(pool, profile, &request.table_name)
        .await?.table_definition_id;
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx).await.map_err(internal)?;
    let modules = crate::capabilities::for_profile_on(&mut tx, profile).await?;
    if !modules.contains("exchange_rates") {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-final-879da0eef430"));
    }
    let mappings = load_table_column_mappings(&mut *tx, table, &[]).await.map_err(internal)?;
    let visibility = modules.column_visibility(&request.table_name, &mappings)?;
    let columns = conversion::load(&mut *tx, table, &mappings).await?;
    let source = table_source::load(&mut *tx, table).await?;
    if columns.is_empty() || source.storage.is_some() {
        return Ok(ListChangedRatesResponse::default());
    }
    let status = RetirementView::load(&mut tx, table, &source).await?;
    let Some((states, locked)) = sqlx::query_as::<_, (Vec<Option<String>>, Vec<String>)>(sqlx::AssertSqlSafe(format!(
        "SELECT status.freeze_states,
                ARRAY(SELECT unnest(held.locked_columns) FROM table_row_locks held
                      WHERE held.schema_id = $2 AND held.table_definition_id = $3 AND held.row_id = status.id)
         FROM {} status WHERE status.id = $1 AND NOT status.deleted AND status.retired_at IS NULL",
        status.relation,
    )))
    .bind(request.record_id)
    .bind(source.schema_id)
    .bind(table)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal)?
    else {
        return Ok(ListChangedRatesResponse::default());
    };
    let mut open = rbac::authorize_table_for_role(pool, role, profile, &request.table_name, action::UPDATE).await.is_ok();
    for state in &states {
        let state = state.as_deref().ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
        open &= FreezeState::parse(state)? == FreezeState::Open;
    }

    let sources = CurrencySources::load(&mut tx, table, &mappings).await?;
    let saved = conversion::read_saved(&mut tx, &columns, &sources, &source, request.record_id).await?;
    let mut seen = BTreeSet::new();
    let mut rates = Vec::new();
    for (column, value) in columns.iter().zip(&saved) {
        // An owned record follows its owner, which is told instead.
        let Some(id) = value.accepted.filter(|_| column.owner_rate.is_none()) else { continue };
        if !seen.insert(&column.accepted) || !visibility.is_visible(&column.rate_column) { continue }
        let used = accepted_quote(&mut tx, profile, id).await?;
        if let Some(custom) = used.details.evidence["custom_rate_table_definition_id"].as_i64() {
            match rbac::authorize_catalogue_read_on(&mut tx, role, custom).await {
                Ok(()) => {}
                Err(status) if status.code() == Code::PermissionDenied => continue,
                Err(status) => return Err(status),
            }
        }
        let choice = RateRequest {
            profile_name: profile.clone(),
            basis_date: used.basis,
            original_currency: crate::column_types::money::require_iso_currency_code(&used.original_currency)
                .map_err(internal)?,
            target_currency: column.target,
            options: value.current_choice()?,
        };
        // A source that no longer has this rate leaves nothing to review.
        let details = match crate::currency_conversion::quote_row(&mut tx, &choice).await {
            Ok(Some(details)) => details,
            Ok(None) => continue,
            Err(status) if matches!(status.code(), Code::InvalidArgument | Code::FailedPrecondition | Code::NotFound) => continue,
            Err(status) => return Err(status),
        };
        if same_rate(&used.details, &details) { continue }
        let refreshable = open && !columns.iter().filter(|other| other.accepted == column.accepted)
            .flat_map(|other| other.outputs().chain(other.selector_inputs()))
            .any(|name| locked.iter().any(|held| held == name));
        let current = AcceptedQuote { details, ..used.clone() };
        rates.push(ChangedRate {
            rate_column: column.rate_column.clone(),
            used: Some(used.to_proto()),
            current: Some(current.to_proto()),
            refreshable,
        });
    }
    tx.commit().await.map_err(internal)?;
    Ok(ListChangedRatesResponse { rates })
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn only_another_number_or_date_is_a_change() {
        let rate = |target, source, date: &str| ConversionDetails {
            target_units: Some(target), source_units: Some(source), rate_date: Some(date.parse().unwrap()),
            ..Default::default()
        };
        let used = rate(dec!(1), dec!(25), "2026-03-05");
        assert!(same_rate(&used, &rate(dec!(2), dec!(50.0), "2026-03-05")));
        assert!(!same_rate(&used, &rate(dec!(1), dec!(24), "2026-03-05")));
        assert!(!same_rate(&used, &rate(dec!(1), dec!(25), "2026-03-04")));
    }
}
