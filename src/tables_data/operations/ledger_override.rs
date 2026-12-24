//! A decision changes the effective cell. Its reference and amount stay
//! independent of the append-only movement stream.
use super::value_overrides::OverrideWrite;
use crate::catalog::shared::cell::Cell;
use crate::column_types::money::{IsoMoney, zero};
use crate::column_types::stored_money::read_money_in_currency;
use crate::error::{data_loss, internal};
use crate::ledgers::numeric::column_ledger_name;
use common::iso_money::money_to_proto;
use common::proto::kompress::common::{LedgerPoint, LedgerReference};
use sqlx::{PgConnection, Row};
use tonic::{Code, Status};
use uuid::Uuid;

pub(super) struct Head {
    pub reference: LedgerReference,
    pub balance: IsoMoney,
}

impl Head {
    pub fn carry(
        &self,
        original: &Self,
        actual: &Cell,
        rounding: common::money::MoneyRounding,
    ) -> Option<common::proto::kompress::common::Money> {
        use crate::ledgers::numeric::ledger::exact_quantity_add;
        let Cell::Money(manual) = actual else {
            return None;
        };
        if self.reference == original.reference
            || manual.currency() != self.balance.currency()
            || original.balance.currency() != self.balance.currency()
        {
            return None;
        }
        let difference = exact_quantity_add(*manual.amount(), -*original.balance.amount())?;
        let amount = exact_quantity_add(*self.balance.amount(), difference)?;
        let amount = IsoMoney::from_decimal(amount, manual.currency());
        Some(money_to_proto(&common::iso_money::round_money(
            amount, rounding,
        )))
    }

    pub fn point(&self) -> LedgerPoint {
        LedgerPoint {
            reference: Some(self.reference),
            balance: Some(money_to_proto(&self.balance)),
        }
    }
}

pub(super) async fn head(
    conn: &mut PgConnection,
    schema: i64,
    table: i64,
    row: i64,
    column: &str,
    currency: &str,
) -> Result<Head, Status> {
    let entry = sqlx::query(
        "SELECT id, balance, unit FROM quantity_ledger
         WHERE schema_id = $1 AND name = $2 ORDER BY id DESC LIMIT 1",
    )
    .bind(schema)
    .bind(column_ledger_name(table, row, column))
    .fetch_optional(conn)
    .await
    .map_err(internal)?;
    let (entry_id, balance) = match entry {
        Some(entry) => (
            Some(entry.try_get("id").map_err(internal)?),
            read_money_in_currency(&entry, "balance", "unit", currency)?,
        ),
        None => (None, zero(currency)?),
    };
    Ok(Head {
        reference: LedgerReference { entry_id },
        balance,
    })
}

pub(super) struct Decision {
    pub column: String,
    head: Head,
    manual: Option<IsoMoney>,
}

pub(super) fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-ledger-decision-stale")
}

// Existing rows are locked by the writer before this read, just as for
// capturing a row version. Inserts cannot have movements yet.
pub(super) async fn decide(
    conn: &mut PgConnection,
    schema: i64,
    table: i64,
    row: Option<i64>,
    column: &str,
    currency: &str,
    mode: OverrideWrite,
    rounding: common::proto::kompress::table_definition::MoneyRounding,
    submitted: Option<&Cell>,
) -> Result<Option<Decision>, Status> {
    let head = match (row, mode) {
        (Some(row), OverrideWrite::Ledger(reference)) => {
            let current = head(conn, schema, table, row, column, currency).await?;
            if current.reference != reference {
                return Err(stale());
            }
            current
        }
        (None, OverrideWrite::Automatic) => return Ok(None),
        (None, OverrideWrite::Manual) => Head {
            reference: LedgerReference::default(),
            balance: zero(currency)?,
        },
        _ => return Err(stale()),
    };
    let manual = match submitted {
        Some(Cell::Money(value)) if value.currency() == head.balance.currency() => {
            Some(crate::column_types::money::round_money(*value, rounding))
        }
        None => None,
        _ => {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-ledger-decision-money",
            ));
        }
    };
    Ok(Some(Decision {
        column: column.into(),
        head,
        manual,
    }))
}

impl Decision {
    pub fn effective(&self) -> IsoMoney {
        self.manual.unwrap_or(self.head.balance)
    }

    pub async fn persist(
        &self,
        conn: &mut PgConnection,
        table: i64,
        row: i64,
        actor: Option<Uuid>,
    ) -> Result<(), Status> {
        let actor = actor.filter(|id| !id.is_nil());
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO table_row_ledger_decisions
                (table_definition_id, row_id, target_column, entry_id, currency, balance, manual_amount, decided_by)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id",
        ).bind(table).bind(row).bind(&self.column).bind(self.head.reference.entry_id)
            .bind(self.head.balance.currency().iso_alpha_code).bind(*self.head.balance.amount())
            .bind(self.manual.map(|money| *money.amount())).bind(actor)
            .fetch_one(&mut *conn).await.map_err(internal)?;
        if self.manual.is_some() {
            sqlx::query(
                "INSERT INTO table_row_value_overrides
                    (table_definition_id, row_id, target_column, ledger_decision_id, overridden_by)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (table_definition_id, row_id, target_column) DO UPDATE SET
                    ledger_decision_id = EXCLUDED.ledger_decision_id,
                    overridden_by = EXCLUDED.overridden_by, overridden_at = EXCLUDED.overridden_at",
            )
            .bind(table)
            .bind(row)
            .bind(&self.column)
            .bind(id)
            .bind(actor)
            .execute(conn)
            .await
            .map_err(internal)?;
        } else {
            sqlx::query(
                "DELETE FROM table_row_value_overrides
                 WHERE table_definition_id = $1 AND row_id = $2 AND target_column = $3",
            )
            .bind(table)
            .bind(row)
            .bind(&self.column)
            .execute(conn)
            .await
            .map_err(internal)?;
        }
        Ok(())
    }
}

pub(super) async fn evidence(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    column: &str,
    decision: i64,
    actual: &Cell,
) -> Result<(Head, Head), Status> {
    let Cell::Money(actual) = actual else {
        return Err(data_loss("Missing manual ledger amount"));
    };
    let currency = actual.currency().iso_alpha_code;
    let saved = sqlx::query(
        "SELECT t.schema_id, d.entry_id, d.balance, d.currency, d.manual_amount
         FROM table_row_ledger_decisions d JOIN table_definitions t ON t.id = d.table_definition_id
         WHERE d.id = $1 AND t.id = $2 AND d.row_id = $3 AND d.target_column = $4",
    )
    .bind(decision)
    .bind(table)
    .bind(row)
    .bind(column)
    .fetch_one(&mut *conn)
    .await
    .map_err(internal)?;
    if read_money_in_currency(&saved, "manual_amount", "currency", currency)? != *actual {
        return Err(data_loss(
            "Manual ledger amount disagrees with its decision",
        ));
    }
    let original = Head {
        reference: LedgerReference {
            entry_id: saved.try_get("entry_id").map_err(internal)?,
        },
        balance: read_money_in_currency(&saved, "balance", "currency", currency)?,
    };
    let current = head(
        conn,
        saved.try_get("schema_id").map_err(internal)?,
        table,
        row,
        column,
        currency,
    )
    .await?;
    Ok((original, current))
}
