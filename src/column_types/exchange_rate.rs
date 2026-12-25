use common::alias::canonical_alias;
use common::field_type::{ExchangeRatesField, FieldType};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use tonic::{Code, Status};

use crate::capabilities::contracts::ExpansionContext;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::table_source::{self, quote};
use crate::error::internal;
use crate::table_definition::models::{
    ColumnDeclaration, ExpandedColumn,
    companion_role::{EXCHANGE_RATE, EXCHANGE_RATE_DATE},
};

pub(crate) const KIND: FieldType = FieldType::ExchangeRates(ExchangeRatesField::ExchangeRate);

pub(crate) fn invalid_definition() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-exchange-rate-definition")
}

pub(crate) fn bound_columns<'a>(
    binding: &common::proto::kompress::table_definition::ExchangeRateDefinition,
    columns: &'a [ColumnDeclaration],
) -> Option<(&'a str, &'a str)> {
    let find = |name: &str| columns.iter().find(|c| canonical_alias(&c.name) == canonical_alias(name));
    let currency = find(&binding.currency_column)?;
    let basis = find(&binding.basis_date_column)?;
    (currency.field_type == FieldType::Currency && basis.field_type == FieldType::Date && basis.required)
        .then_some((&currency.name, &basis.name))
}

pub(crate) fn expand(
    column: &ColumnDeclaration,
    context: &mut ExpansionContext<'_>,
) -> Result<Option<Vec<ExpandedColumn>>, Status> {
    if column.field_type != KIND {
        return Ok(None);
    }
    let binding = column
        .exchange_rate
        .as_ref()
        .ok_or_else(invalid_definition)?;
    let mut expanded = Vec::new();
    for (default, field, parent, role) in [
        (
            "rate date",
            FieldType::Date,
            &binding.basis_date_column,
            EXCHANGE_RATE_DATE,
        ),
        (
            "rate",
            FieldType::Numeric,
            &binding.currency_column,
            EXCHANGE_RATE,
        ),
    ] {
        context.claimed_aliases.insert(default.to_owned());
        let name = context.aliases.of(default);
        if (canonical_alias(&column.name) != canonical_alias(name)
            && context.requested_names.contains(&canonical_alias(name)))
            || !context.generated_names.insert(canonical_alias(name))
        {
            return Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-34c320955266",
                &[("v0", name.to_owned())],
            ));
        }
        expanded.push(ExpandedColumn {
            definition: ColumnDeclaration::new(name, field),
            generated_from: Some(parent.clone()),
            generated_role: Some(role),
        });
    }
    Ok(Some(expanded))
}

pub(crate) fn is_output(role: Option<&str>) -> bool {
    matches!(role, Some(EXCHANGE_RATE | EXCHANGE_RATE_DATE))
}

// Each companion keeps one of the two bindings through renames and profile copies.
#[derive(Clone)]
pub(crate) struct RateColumns {
    pub currency: String,
    pub basis: String,
    pub date: String,
    pub rate: String,
}

impl RateColumns {
    pub fn from_mappings(columns: &[TableColumnMapping]) -> Result<Option<Self>, Status> {
        let find = |role| {
            columns
                .iter()
                .find(|c| c.generated_role.as_deref() == Some(role))
        };
        let Some(rate) = find(EXCHANGE_RATE) else {
            return Ok(None);
        };
        let date =
            find(EXCHANGE_RATE_DATE).ok_or_else(|| internal("Missing exchange rate date"))?;
        Ok(Some(Self {
            currency: rate
                .generated_from_physical_column
                .clone()
                .ok_or_else(invalid_definition)?,
            basis: date
                .generated_from_physical_column
                .clone()
                .ok_or_else(invalid_definition)?,
            date: date.physical_name.clone(),
            rate: rate.physical_name.clone(),
        }))
    }
}

pub(crate) async fn require_rates_until(
    connection: &mut PgConnection,
    schema_id: i64,
    until: Date,
) -> Result<(), Status> {
    let tables = sqlx::query!(
        r#"SELECT t.id, t.table_name, s.accounting_currency, rate.physical_name AS rate,
                  rate.generated_from_physical_column AS "currency!", d.generated_from_physical_column AS "basis!"
           FROM table_definitions t
           JOIN schemas s ON s.id = t.schema_id
           JOIN table_definition_columns rate ON rate.table_definition_id = t.id AND rate.generated_role = $2
           JOIN table_definition_columns d ON d.table_definition_id = t.id AND d.generated_role = $3
           WHERE t.schema_id = $1 AND NOT t.deleted ORDER BY t.id"#,
        schema_id, EXCHANGE_RATE, EXCHANGE_RATE_DATE,
    ).fetch_all(&mut *connection).await.map_err(internal)?;
    let mut missing = Vec::new();
    for table in tables {
        let source = table_source::load(&mut *connection, table.id).await?;
        let sql = format!(
            "SELECT id FROM {} records WHERE NOT deleted AND {} <= $1 AND {} <> $2 AND {} IS NULL ORDER BY id",
            source.read_sql(),
            quote(&table.basis),
            quote(&table.currency),
            quote(&table.rate),
        );
        let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(until.to_sqlx())
            .bind(table.accounting_currency)
            .fetch_all(&mut *connection)
            .await
            .map_err(internal)?;
        missing.extend(
            ids.into_iter()
                .map(|id| format!("{} #{id}", table.table_name)),
        );
    }
    if missing.is_empty() {
        return Ok(());
    }
    let count = missing.len().to_string();
    missing.truncate(10);
    Err(crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-conversion-close-without-rate",
        &[("v0", count), ("v1", missing.join(", "))],
    ))
}
