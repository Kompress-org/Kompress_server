use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::{Code, Status};

use crate::modules::accounting::posting::AccountNumber;

use super::model::{
    AmountKind, ConstantValue, InputDef, InputKey, InputKind, LineAccount, LineAmount, LineDef,
    TargetColumn, TargetTable, Template, parse_side,
};
use super::script::AmountScript;

/// Template edits take this lock exclusively and applications share it, so a
/// template cannot change between validation and the rows it produces.
pub(super) async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    exclusive: bool,
) -> Result<(), Status> {
    let query = if exclusive {
        "SELECT pg_advisory_xact_lock(hashtextextended('posting-templates:' || $1::TEXT, 0))"
    } else {
        "SELECT pg_advisory_xact_lock_shared(hashtextextended('posting-templates:' || $1::TEXT, 0))"
    };
    sqlx::query(query)
        .bind(schema_id.to_string())
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn target_table(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
) -> Result<TargetTable, Status> {
    let name: String = sqlx::query_scalar(
        "SELECT table_name FROM table_definitions WHERE id = $1 AND schema_id = $2 AND deleted = FALSE",
    )
    .bind(table_id)
    .bind(schema_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::InvalidArgument, "server-d9bfa034aea8"))?;
    let accounting = crate::modules::accounting::accounting_columns(&mut *connection, table_id)
        .await?
        .ok_or_else(|| {
            crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-12b7437d92cc",
                &[("v0", name.clone())],
            )
        })?;
    // A template writes in the books' currency. A row it writes on an account
    // kept in another currency is refused when the row's currency is settled.
    let currency = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE id = $1",
    )
    .bind(schema_id)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-template-06891ffa2bfb",
            &[("v0", name.clone())],
        )
    })?;
    let columns = sqlx::query(
        "SELECT column_meta.id, column_meta.physical_name, column_meta.display_name, link.linked_table_id,
                column_meta.field_type, column_meta.currency, column_meta.currency_column,
                column_meta.currency_fill, column_meta.currency_source_link, column_meta.currency_source_column
         FROM table_definition_columns column_meta
         LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
         WHERE column_meta.table_definition_id = $1 ORDER BY column_meta.ordinal",
    )
    .bind(table_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|row| {
        Ok(TargetColumn {
            id: row.try_get("id").map_err(crate::error::internal)?,
            physical: row.try_get("physical_name").map_err(crate::error::internal)?,
            public_name: row.try_get("display_name").map_err(crate::error::internal)?,
            linked_table: row.try_get("linked_table_id").map_err(crate::error::internal)?,
            field_type: crate::table_definition::models::read_field_type(row, "field_type")
                .map_err(crate::error::internal)?,
            currency: if crate::column_types::row_currency::RowCurrency::read(row)
                .map_err(crate::error::internal)?
                .is_row_money()
            {
                Some(currency.clone())
            } else {
                row.try_get("currency").map_err(crate::error::internal)?
            },
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;
    Ok(TargetTable {
        id: table_id,
        name,
        currency,
        document_column: accounting.name,
        date_column: accounting.tax_point_date,
        account_column: accounting.account,
        debit_column: accounting.debit,
        credit_column: accounting.credit,
        columns,
    })
}

/// How amount scripts are checked while loading a template.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scripts {
    /// A template row was just written: run the full sandbox check.
    Validate,
    /// Applying a template: scripts were validated when they were saved.
    Stored,
}

pub(super) async fn load(
    connection: &mut PgConnection,
    schema_id: i64,
    template_id: i64,
    scripts: Scripts,
) -> Result<Template, Status> {
    let row = sqlx::query(
        "SELECT name, target_table_id, active, version FROM post_templates
         WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
    )
    .bind(schema_id)
    .bind(template_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-c374838a346a"))?;
    let target = target_table(
        &mut *connection,
        schema_id,
        row.try_get("target_table_id")
            .map_err(crate::error::internal)?,
    )
    .await?;

    let inputs = sqlx::query(
        "SELECT key, label, kind, required, target_column_id FROM post_inputs
         WHERE schema_id = $1 AND template_id = $2 AND deleted = FALSE ORDER BY ordinal, id",
    )
    .bind(schema_id)
    .bind(template_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|row| {
        let target_column = row
            .try_get::<Option<i64>, _>("target_column_id")
            .map_err(crate::error::internal)?
            .map(|id| target.column(id).cloned())
            .transpose()?;
        Ok(InputDef {
            key: InputKey::parse(
                &row.try_get::<String, _>("key")
                    .map_err(crate::error::internal)?,
            )?,
            label: row.try_get("label").map_err(crate::error::internal)?,
            kind: InputKind::parse(
                &row.try_get::<String, _>("kind")
                    .map_err(crate::error::internal)?,
            )?,
            required: row.try_get("required").map_err(crate::error::internal)?,
            target_column,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;

    let lines = sqlx::query(
        "SELECT id, account, account_input, side, amount_kind, amount_input, amount_rate, amount_script, when_input FROM post_lines
         WHERE schema_id = $1 AND template_id = $2 AND deleted = FALSE ORDER BY ordinal, id",
    )
    .bind(schema_id)
    .bind(template_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|row| line(row, scripts))
    .collect::<Result<Vec<_>, Status>>()?;

    let values = sqlx::query(
        "SELECT line_id, column_id, value FROM post_values
         WHERE schema_id = $1 AND template_id = $2 AND deleted = FALSE ORDER BY id",
    )
    .bind(schema_id)
    .bind(template_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|row| {
        Ok(ConstantValue {
            line: row.try_get("line_id").map_err(crate::error::internal)?,
            column: target
                .column(row.try_get("column_id").map_err(crate::error::internal)?)?
                .clone(),
            value: row.try_get("value").map_err(crate::error::internal)?,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;

    Ok(Template {
        id: template_id,
        version: row.try_get("version").map_err(crate::error::internal)?,
        name: row.try_get("name").map_err(crate::error::internal)?,
        active: row.try_get("active").map_err(crate::error::internal)?,
        target,
        inputs,
        lines,
        values,
    })
}

fn line(row: &sqlx::postgres::PgRow, scripts: Scripts) -> Result<LineDef, Status> {
    let text = |name: &str| -> Result<Option<String>, Status> {
        Ok(row
            .try_get::<Option<String>, _>(name)
            .map_err(crate::error::internal)?
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty()))
    };
    let account = match (text("account")?, text("account_input")?) {
        (Some(account), None) => {
            LineAccount::Fixed(AccountNumber::parse(&account).map_err(Status::invalid_argument)?)
        }
        (None, Some(input)) => LineAccount::Input(InputKey::parse(&input)?),
        _ => {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-7a2d95caeab2",
            ));
        }
    };
    Ok(LineDef {
        id: row.try_get("id").map_err(crate::error::internal)?,
        account,
        side: parse_side(
            &row.try_get::<String, _>("side")
                .map_err(crate::error::internal)?,
        )?,
        amount: amount(row, scripts)?,
        when: text("when_input")?
            .map(|key| InputKey::parse(&key))
            .transpose()?,
    })
}

/// Reads the amount columns of a line. Only the columns of the line's kind may
/// be filled, so a stale value cannot stay hidden behind another kind.
fn amount(row: &sqlx::postgres::PgRow, scripts: Scripts) -> Result<LineAmount, Status> {
    let kind = AmountKind::parse(
        &row.try_get::<String, _>("amount_kind")
            .map_err(crate::error::internal)?,
    )?;
    let input = optional_text(row, "amount_input")?;
    let rate = crate::column_types::stored_decimal::read_optional(row, "amount_rate")
        .map_err(crate::error::internal)?;
    let script = optional_text(row, "amount_script")?;
    let filled = [
        ("amount_input", input.is_some()),
        ("amount_rate", rate.is_some()),
        ("amount_script", script.is_some()),
    ]
    .into_iter()
    .filter_map(|(name, filled)| filled.then_some(name))
    .collect::<Vec<_>>();
    if filled != kind.fields() {
        return Err(crate::i18n::status_args(
            Code::InvalidArgument,
            "server-template-a07c36d5f1b8",
            &[
                ("v0", kind.as_str().to_string()),
                (
                    "v1",
                    if kind.fields().is_empty() {
                        "none".to_string()
                    } else {
                        kind.fields().join(", ")
                    },
                ),
            ],
        ));
    }
    Ok(match (kind, input, rate, script) {
        (AmountKind::Input, Some(input), _, _) => LineAmount::input(InputKey::parse(&input)?)?,
        (AmountKind::Rate, Some(input), Some(rate), _) => {
            LineAmount::rate(InputKey::parse(&input)?, rate)?
        }
        (AmountKind::Script, _, _, Some(script)) if scripts == Scripts::Validate => {
            LineAmount::Script(AmountScript::parse(&script)?)
        }
        (AmountKind::Script, _, _, Some(script)) => {
            LineAmount::Script(AmountScript::stored(&script)?)
        }
        _ => LineAmount::Balance,
    })
}

fn optional_text(row: &sqlx::postgres::PgRow, name: &str) -> Result<Option<String>, Status> {
    Ok(row
        .try_get::<Option<String>, _>(name)
        .map_err(crate::error::internal)?
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty()))
}
