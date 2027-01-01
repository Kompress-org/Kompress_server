//! The token of a posting preview. It names everything the shown rows were made
//! from and the rows themselves, so applying posts those rows and no others.
//!
//! The inputs, lines and constants of a template are rows of their own and
//! change without the revision of the template. They are counted in full.

use common::domain::{ReviewDigest, ReviewToken};
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use crate::column_types::money::{format_decimal, money_text};
use crate::modules::accounting::posting::AccountSide;

use super::evaluate::{Filled, Generated, GeneratedRow};
use super::model::{
    ConstantValue, InputDef, LineAccount, LineAmount, LineDef, TargetTable, Template,
    side_to_proto,
};

/// Whose review it is. A token counts for one person in one profile.
pub(super) struct Scope<'a> {
    pub actor: Uuid,
    pub schema_id: i64,
    pub profile_name: &'a str,
}

/// What the rows depend on outside the template. A script or a validation rule
/// of the target table advances only its import revision.
pub(super) struct Target {
    pub table_revision: i64,
    pub import_revision: i64,
    /// The account of each generated row in the chart, in order.
    pub accounts: Vec<i64>,
}

/// Reads the target within the caller's transaction. An account outside the
/// chart is reported here, in the preview and again before anything is posted.
pub(super) async fn token(
    connection: &mut PgConnection,
    scope: &Scope<'_>,
    template: &Template,
    filled: &Filled,
    generated: &Generated,
) -> Result<ReviewToken, Status> {
    let (table_revision, import_revision) = sqlx::query_as(
        "SELECT row_revision, import_revision FROM table_definitions WHERE id = $1 AND schema_id = $2 AND deleted = FALSE",
    )
    .bind(template.target.id)
    .bind(scope.schema_id)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut accounts = Vec::with_capacity(generated.rows.len());
    for row in &generated.rows {
        accounts.push(
            crate::modules::accounting::resolve_external_account_id_on(
                &mut *connection,
                scope.profile_name,
                &row.line.account().to_string(),
            )
            .await?,
        );
    }
    let target = Target { table_revision, import_revision, accounts };
    Ok(digest(scope, template, &target, filled, generated))
}

// The structs are taken apart without `..`, so a new field has to be placed here.
pub(super) fn digest(
    scope: &Scope<'_>,
    template: &Template,
    target: &Target,
    filled: &Filled,
    generated: &Generated,
) -> ReviewToken {
    let mut review = ReviewDigest::new("apply-posting-template");
    review.field(scope.actor.as_bytes()).number(scope.schema_id);
    add_template(&mut review, template);
    add_target(&mut review, &template.target, target);
    let Filled { document, date, inputs } = filled;
    review.field(document).field(date.to_string()).number(inputs.len() as i64);
    for (key, value) in inputs {
        review.field(key.as_str()).field(value.column_text());
    }
    let Generated { rows, posting } = generated;
    review.number(rows.len() as i64);
    for (row, account_id) in rows.iter().zip(&target.accounts) {
        let GeneratedRow { line_id, line, values } = row;
        review.number(*line_id).field(line.account().to_string()).number(*account_id);
        add_side(&mut review, line.side());
        review.field(money_text(&line.money())).field(line.currency_code());
        review.number(values.len() as i64);
        for (column, value) in values {
            review.number(column.id).field(value.to_string());
        }
    }
    review.field(money_text(&posting.total_debit())).field(money_text(&posting.total_credit()));
    review.finish()
}

fn add_template(review: &mut ReviewDigest, template: &Template) {
    // Only an active template is previewed or applied at all.
    let Template { id, revision, name, active: _, target: _, inputs, lines, values } = template;
    review.number(*id).number(*revision).field(name);
    review.number(inputs.len() as i64);
    for InputDef { key, label, kind, required, target_column } in inputs {
        review.field(key.as_str()).field(label);
        review.number((kind.to_proto() as i32).into()).number((*required).into());
        review.number(target_column.as_ref().map_or(0, |column| column.id));
    }
    review.number(lines.len() as i64);
    for LineDef { id, account, side, amount, when } in lines {
        review.number(*id);
        match account {
            LineAccount::Fixed(account) => review.number(1).field(account.to_string()),
            LineAccount::Input(key) => review.number(2).field(key.as_str()),
        };
        add_side(review, *side);
        match amount {
            LineAmount::Input { key, script: _ } => review.number(1).field(key.as_str()),
            LineAmount::Rate { key, rate, script: _ } => {
                review.number(2).field(key.as_str()).field(format_decimal(rate))
            }
            LineAmount::Script(script) => review.number(3).field(script.source()),
            LineAmount::Balance => review.number(4),
        };
        review.optional(when.as_ref().map(|key| key.as_str()));
    }
    review.number(values.len() as i64);
    for ConstantValue { line, column, value } in values {
        review.number(line.unwrap_or_default()).number(column.id).field(value);
    }
}

fn add_target(review: &mut ReviewDigest, table: &TargetTable, target: &Target) {
    // The other columns belong to the definition, which its revision names.
    let TargetTable {
        id, name, currency, document_column, date_column, account_column, debit_column, credit_column, columns: _,
    } = table;
    review.number(*id).number(target.table_revision).number(target.import_revision);
    for text in [name, currency, document_column, date_column, account_column, debit_column, credit_column] {
        review.field(text);
    }
}

fn add_side(review: &mut ReviewDigest, side: AccountSide) {
    review.number((side_to_proto(side) as i32).into());
}
