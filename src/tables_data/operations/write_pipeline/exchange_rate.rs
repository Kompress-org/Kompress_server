use super::*;
use crate::column_types::{
    exchange_rate::RateColumns, require_iso_currency_code, temporal::parse_civil_date,
};
use rust_decimal::Decimal;

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::tables_data::operations) enum RateInput {
    #[default]
    Unchanged,
    Refresh,
    Currency { date_supplied: bool, rate_supplied: bool },
}

impl<'a> ResolvedRow<'a> {
    pub(in crate::tables_data::operations) async fn evaluate_rate(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        input: RateInput,
    ) -> Result<EvaluatedRow<'a>, Status> {
        let columns = self.row.schema.rate.as_ref().ok_or_else(|| internal("Missing exchange rate definition"))?;
        self.fill_exchange_rate(tx, columns, input, false).await?;
        Ok(EvaluatedRow { row: self.row, timings: Default::default() })
    }

    pub(super) async fn fill_exchange_rate(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        columns: &RateColumns,
        input: RateInput,
        locked: bool,
    ) -> Result<(), Status> {
        let row = &mut self.row;
        let schema = row.schema;
        let old = |key: &str| row.existing.and_then(|stored| stored.data.get(key));
        let current = |key: &str| row.effective.get(key).unwrap_or(&Cell::Empty);
        let manual = |key: &str| {
            value_overrides::resolve(
                self.modes.get(key).copied(),
                row.changes.get(key),
                old(key).filter(|_| row.stored_manual.contains(key)),
            )
        };
        let changed = |key: &str| old(key).is_none_or(|value| !value.same_value(current(key)));
        let currency_changed = matches!(input, RateInput::Currency { .. }) || changed(&columns.currency);
        // Both overrides belong to the currency they were typed for.
        let date = manual(&columns.date)?.filter(|_| !currency_changed || row.changes.contains_key(&columns.date)
            || matches!(input, RateInput::Currency { date_supplied: true, .. }));
        let rate = manual(&columns.rate)?.filter(|_| !currency_changed || row.changes.contains_key(&columns.rate)
            || matches!(input, RateInput::Currency { rate_supplied: true, .. }));
        let mode_changed =
            |key: &str, value: &Option<Cell>| row.stored_manual.contains(key) != value.is_some();
        if input == RateInput::Unchanged && !currency_changed
            && !changed(&columns.basis)
            && !changed(&columns.date)
            && !changed(&columns.rate)
            && !mode_changed(&columns.date, &date)
            && !mode_changed(&columns.rate, &rate)
            && (locked || (!current(&columns.rate).is_empty() && !current(&columns.date).is_empty()))
        {
            return Ok(());
        }
        if let Some(value) = &rate
            && !matches!(value, Cell::Decimal(n) if *n > Decimal::ZERO)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-009be6f5da44",
            ));
        }
        let publication = match &date {
            Some(Cell::Temporal(value)) => {
                Some(parse_civil_date(value, schema.names.alias(&columns.date)?)?)
            }
            Some(_) => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9d0407511b22",
                ));
            }
            None => None,
        };
        let mut automatic_date = Cell::Empty;
        let mut automatic_rate = Cell::Empty;
        let mut same_currency = false;
        if let Cell::Text(code) = current(&columns.currency) {
            let foreign = require_iso_currency_code(code).map_err(Status::invalid_argument)?;
            let accounting = crate::catalog::repo::profiles::accounting_currency_by_id(
                &mut **tx,
                schema.table.schema_id,
            )
            .await
            .map_err(internal)?
            .flatten()
            .ok_or_else(|| internal("Profile has no accounting currency"))?;
            let accounting = require_iso_currency_code(&accounting).map_err(internal)?;
            same_currency = foreign == accounting;
            if same_currency {
                automatic_rate = Cell::Decimal(Decimal::ONE);
            } else if (publication.is_none() || rate.is_none())
                && let Cell::Temporal(value) = current(&columns.basis)
            {
                let basis = parse_civil_date(value, schema.names.alias(&columns.basis)?)?;
                let quote = crate::currency_conversion::record_rate(
                    tx,
                    &schema.table.schema_name,
                    accounting,
                    foreign,
                    basis,
                    publication,
                )
                .await?;
                if let Some((day, units)) = quote {
                    automatic_date = Cell::Temporal(day.to_string());
                    automatic_rate = Cell::Decimal(units);
                } else if let Some(day) = publication
                    && rate.is_none()
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-final-90088b4cc444",
                        &[("v0", code.clone()), ("v1", day.to_string())],
                    ));
                }
            }
        }
        for (key, manual, automatic) in [
            (&columns.date, date, automatic_date),
            (&columns.rate, rate, automatic_rate),
        ] {
            let previous = row.existing.and_then(|stored| stored.data.get(key));
            let value = if let Some(value) = manual.filter(|_| !same_currency) {
                let mut entry = ManualOverride::script(&automatic);
                if row.stored_manual.contains(key)
                    && previous.is_some_and(|old| old.same_value(&value))
                {
                    entry = entry.retained();
                }
                row.overrides.push((key.clone(), Some(entry)));
                value
            } else {
                if row.stored_manual.contains(key) {
                    row.overrides.push((key.clone(), None));
                }
                automatic
            };
            if previous.is_none_or(|old| !old.same_value(&value)) || row.changes.contains_key(key) {
                row.changes.insert(key.clone(), value.clone());
                self.changed.insert(key.clone());
            }
            row.effective.insert(key.clone(), value);
        }
        Ok(())
    }
}
