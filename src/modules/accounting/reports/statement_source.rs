//! Typed accounting exports. Classification is resolved from field types and
//! physical columns, never catalogue aliases or account-number conventions.

use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use std::collections::{BTreeMap, BTreeSet};

use jiff_sqlx::ToSqlx;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use common::field_type::{AccountingField, FieldType};

use crate::capabilities::runtime::{Module, data_access};
use crate::column_types::money::{IsoMoney, money_from_decimal};
use crate::column_types::stored_decimal::StoredDecimal;
use crate::modules::accounting::AccountNumber;
use crate::modules::accounting::account_values::{AccountBalanceSide, StatementClass};
use crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation;
use crate::modules::accounting::data_exports::{REPORT_ACCOUNT_METADATA, REPORT_CLOSING_ACTIVITY};
use crate::modules::accounting::periods::lifecycle::parse_accounting_date;
use crate::modules::accounting::relations::resolve_accounting_relations_in_transaction;

use super::PeriodSnapshot;
use common::proto::kompress::accounting::{
    AccountingPeriod, TechnicalClosingJournal, TechnicalClosingKind,
};

#[derive(Clone, Debug)]
pub(crate) struct ClosingJournal {
    pub(crate) id: i64,
    pub(crate) kind: TechnicalClosingKind,
    pub(crate) account: AccountNumber,
}

impl ClosingJournal {
    pub(crate) fn parse(value: &TechnicalClosingJournal) -> Result<Self, Status> {
        let kind = TechnicalClosingKind::try_from(value.kind).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7d8f5c6641cd")
        })?;
        if value.journal_id <= 0 || kind == TechnicalClosingKind::Unspecified {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ce859347b622",
            ));
        }
        let account =
            AccountNumber::parse(&value.closing_account).map_err(Status::invalid_argument)?;
        Ok(Self {
            id: value.journal_id,
            kind,
            account,
        })
    }

    pub(crate) fn to_proto(&self) -> TechnicalClosingJournal {
        TechnicalClosingJournal {
            journal_id: self.id,
            kind: self.kind.into(),
            closing_account: self.account.to_string(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AccountMetadata {
    pub(crate) denomination_currency: String,
    pub(crate) statement_class: Option<StatementClass>,
    pub(crate) balance_side: Option<AccountBalanceSide>,
}

pub(crate) struct ReportingInput {
    pub(crate) snapshot: PeriodSnapshot,
    pub(crate) periods: Vec<AccountingPeriod>,
    pub(crate) catalogue_id: i64,
    pub(crate) catalogue_name: String,
    pub(crate) metadata: BTreeMap<AccountNumber, AccountMetadata>,
    pub(crate) closing_activity: BTreeMap<AccountNumber, (IsoMoney, IsoMoney)>,
    pub(crate) generated_closing_activity: BTreeMap<AccountNumber, (IsoMoney, IsoMoney)>,
    pub(crate) generated_closing_journals: Vec<ClosingJournal>,
}

pub(crate) async fn report_catalogue<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    profile: &str,
) -> Result<(i64, String, String), Status> {
    sqlx::query!(
        r#"SELECT definition.id, definition.table_name, account_column.physical_name
           FROM profile_account_definitions catalogue
           JOIN schemas profile ON profile.id = catalogue.schema_id
           JOIN table_definitions definition ON definition.id = catalogue.table_definition_id
           JOIN table_definition_columns account_column ON account_column.id = catalogue.account_column_id
           WHERE definition.deleted = FALSE AND profile.name = $1"#,
        profile,
    )
    .fetch_optional(executor)
    .await
    .map_err(crate::error::internal)?
    .map(|catalogue| (catalogue.id, catalogue.table_name, catalogue.physical_name))
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-c1dd7f81e4db"))
}

pub(crate) async fn load_reporting_input_on(
    tx: &mut Transaction<'_, Postgres>,
    requester: Module,
    profile: &str,
    period_id: i64,
    first_period_id: i64,
    closing_journals: &[ClosingJournal],
    journal_scope: crate::modules::accounting::periods::JournalScope,
) -> Result<ReportingInput, Status> {
    let belongs: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM periods period
               JOIN schemas profile ON profile.id = period.schema_id
               WHERE period.id = $1 AND profile.name = $2
           ) AS "exists!""#,
        period_id,
        profile,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !belongs {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-d1a003dbe900",
        ));
    }
    let (snapshot, periods) = super::period_snapshot::load_period_range_on(
        tx,
        requester,
        profile,
        first_period_id,
        period_id,
        journal_scope,
    )
    .await?;
    data_access::require_on(tx, requester, profile, REPORT_ACCOUNT_METADATA.id()).await?;
    let (catalogue_id, catalogue_name, account_column) =
        report_catalogue(&mut **tx, profile).await?;
    let columns = sqlx::query!(
        r#"SELECT field_type, physical_name FROM table_definition_columns
           WHERE table_definition_id = $1 AND LOWER(field_type) = ANY($2::text[])"#,
        catalogue_id,
        &["account_statement_class", "account_balance_side"] as &[&str],
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let columns = columns.into_iter().map(|row| {
        Ok((FieldType::parse(&row.field_type).map_err(crate::error::internal)?, row.physical_name))
    }).collect::<Result<Vec<_>, Status>>()?;
    let class_column = optional_column(&columns, AccountingField::StatementClass.into())?;
    let side_column = optional_column(&columns, AccountingField::BalanceSide.into())?;
    let tracking = resolve_account_tracking_relation(&mut **tx, profile).await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT ledger.number, ledger.denomination_currency,
                  {class_column} AS statement_class, {side_column} AS balance_side
           FROM {ledger} ledger
           JOIN {profile}.{catalogue} source ON source.{account_column} = ledger.id AND source.deleted = FALSE
           WHERE ledger.deleted = FALSE
           ORDER BY ledger.number"#,
        ledger = tracking.table(), profile = quote(profile), catalogue = quote(&catalogue_name),
        account_column = quote(&account_column),
    ))).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut metadata = BTreeMap::new();
    for row in rows {
        let path: String = row.try_get("number").map_err(crate::error::internal)?;
        let class: Option<String> = row
            .try_get("statement_class")
            .map_err(crate::error::internal)?;
        let side: Option<String> = row
            .try_get("balance_side")
            .map_err(crate::error::internal)?;
        let value = AccountMetadata {
            denomination_currency: row
                .try_get("denomination_currency")
                .map_err(crate::error::internal)?,
            statement_class: parse_optional(
                class.as_deref(),
                StatementClass::parse,
                &path,
                "account_statement_class",
            )?,
            balance_side: parse_optional(
                side.as_deref(),
                AccountBalanceSide::parse,
                &path,
                "account_balance_side",
            )?,
        };
        let segments = AccountNumber::parse(&path)
            .map_err(crate::error::internal)?;
        if metadata.insert(segments, value).is_some() {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-c2aaf47013f7",
                &[("v0", format!("{}", path))],
            ));
        }
    }
    let generated_closing_journals = generated_transfers(tx, &snapshot).await?;
    for selection in closing_journals {
        if let Some(generated) = generated_closing_journals
            .iter()
            .find(|generated| generated.id == selection.id)
        {
            if selection.kind != generated.kind || selection.account != generated.account {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-a819ab68d715",
                ));
            }
        }
    }
    let manual: Vec<_> = closing_journals
        .iter()
        .filter(|selection| {
            !generated_closing_journals
                .iter()
                .any(|generated| generated.id == selection.id)
        })
        .cloned()
        .collect();
    let mut all_closings = manual.clone();
    all_closings.extend(generated_closing_journals.iter().cloned());
    let closing_activity = load_closing_activity(
        tx,
        requester,
        &snapshot,
        &metadata,
        &manual,
        false,
        &all_closings,
    )
    .await?;
    // Balance transfers are already excluded by the period balance source.
    let included_generated: Vec<_> = generated_closing_journals.iter()
        .filter(|journal| journal.kind == TechnicalClosingKind::IncomeTransfer)
        .cloned()
        .collect();
    let generated_closing_activity = load_closing_activity(
        tx,
        requester,
        &snapshot,
        &metadata,
        &included_generated,
        true,
        &all_closings,
    )
    .await?;
    Ok(ReportingInput {
        snapshot,
        periods,
        catalogue_id,
        catalogue_name,
        metadata,
        closing_activity,
        generated_closing_activity,
        generated_closing_journals,
    })
}

async fn generated_transfers(
    tx: &mut Transaction<'_, Postgres>,
    snapshot: &PeriodSnapshot,
) -> Result<Vec<ClosingJournal>, Status> {
    let relations =
        resolve_accounting_relations_in_transaction(tx, &snapshot.period.profile_name).await?;
    let start = parse_accounting_date(&snapshot.period.period_start, "period_start")?;
    let end = parse_accounting_date(&snapshot.period.period_end, "period_end")?;
    let rows = sqlx::query!(
        "SELECT journal.id, account.number FROM pl_transfers run
         JOIN journal_books journal ON journal.schema_id = $1
           AND (journal.id = run.journal_id OR journal.id = run.reversal_journal_id)
         JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
         JOIN ledger_accounts account ON account.schema_id = $1 AND account.id = (run.evidence->>'result_account')::bigint
         WHERE run.schema_id = $1 AND journal.closed_at IS NOT NULL
           AND period.period_start >= $2 AND period.period_end <= $3 ORDER BY journal.id",
        relations.schema_id(),
        start.to_sqlx() as _,
        end.to_sqlx() as _,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut journals: Vec<ClosingJournal> = rows.into_iter()
        .map(|row| {
            Ok(ClosingJournal {
                id: row.id,
                kind: TechnicalClosingKind::IncomeTransfer,
                account: AccountNumber::parse(&row.number)
                    .map_err(crate::error::internal)?,
            })
        })
        .collect::<Result<_, Status>>()?;
    if crate::modules::carry_accounts::touches_source(tx, relations.schema_id()).await? {
        let rows = sqlx::query!(
            "SELECT journal.id, run.settings_snapshot->>'closing_number' AS closing_number FROM carry_account_rows row
             JOIN carry_account_runs run ON run.id = row.run_id
             JOIN journal_books journal ON journal.schema_id = $1
               AND (journal.id = row.closing_journal_id OR journal.id = row.closing_reversal_id)
             JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
             WHERE run.source_schema_id = $1 AND journal.closed_at IS NOT NULL
               AND period.period_start >= $2 AND period.period_end <= $3 ORDER BY journal.id",
            relations.schema_id(),
            start.to_sqlx() as _,
            end.to_sqlx() as _,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        for row in rows {
            let number = row.closing_number
                .ok_or_else(|| crate::error::internal("Missing carry-account closing number"))?;
            journals.push(ClosingJournal {
                id: row.id,
                kind: TechnicalClosingKind::BalanceTransfer,
                account: AccountNumber::parse(&number).map_err(crate::error::internal)?,
            });
        }
    }
    Ok(journals)
}

fn optional_column(columns: &[(FieldType, String)], field_type: FieldType) -> Result<String, Status> {
    let mut matches = columns.iter().filter(|(kind, _)| *kind == field_type);
    let column = matches.next();
    if matches.next().is_some() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-5ab6f5525d97",
            &[("v0", format!("{}", field_type))],
        ));
    }
    Ok(column
        .map(|(_, name)| format!("source.{}", quote(name)))
        .unwrap_or_else(|| "NULL::text".into()))
}

fn parse_optional<T>(
    value: Option<&str>,
    parse: impl FnOnce(&str) -> Option<T>,
    account: &str,
    field: &str,
) -> Result<Option<T>, Status> {
    match value {
        None | Some("") => Ok(None),
        Some(value) => parse(value).map(Some).ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-8fb015597b74",
                &[
                    ("v0", format!("{}", account)),
                    ("v1", format!("{}", field)),
                    ("v2", format!("{}", value)),
                ],
            )
        }),
    }
}

async fn load_closing_activity(
    tx: &mut Transaction<'_, Postgres>,
    requester: Module,
    snapshot: &PeriodSnapshot,
    metadata: &BTreeMap<AccountNumber, AccountMetadata>,
    selections: &[ClosingJournal],
    generated: bool,
    all_closings: &[ClosingJournal],
) -> Result<BTreeMap<AccountNumber, (IsoMoney, IsoMoney)>, Status> {
    let ids: Vec<i64> = selections.iter().map(|s| s.id).collect();
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    if ids.iter().any(|id| *id <= 0) || ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-32c483b60718",
        ));
    }
    let profile = &snapshot.period.profile_name;
    data_access::require_on(tx, requester, profile, REPORT_CLOSING_ACTIVITY.id()).await?;
    let relations = resolve_accounting_relations_in_transaction(tx, profile).await?;
    let start = parse_accounting_date(&snapshot.period.period_start, "period_start")?;
    let end = parse_accounting_date(&snapshot.period.period_end, "period_end")?;
    let count = sqlx::query_scalar!(
        r#"SELECT COUNT(*) AS "count!" FROM journal_books journal
           JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
           WHERE journal.id = ANY($1) AND period.period_start >= $2 AND period.period_end <= $3
             AND journal.closed_at IS NOT NULL AND ($4 OR period.period_end = $3)
             AND journal.schema_id = $5"#,
        &ids,
        start.to_sqlx() as _,
        end.to_sqlx() as _,
        generated,
        relations.schema_id(),
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if count != ids.len() as i64 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-bd1617ca1ffa",
        ));
    }
    let revaluation: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM fx_runs run
               JOIN schemas profile ON profile.id = run.schema_id
               WHERE profile.name = $1
                 AND (run.journal_id = ANY($2) OR run.reversal_journal_id = ANY($2))
           ) AS "exists!""#,
        profile,
        &ids,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if revaluation {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-5e4e34dbf0ad",
        ));
    }
    let rows = sqlx::query!(
        r#"SELECT journal.id, account.number, journal.currency,
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0) AS "debit!: StoredDecimal",
                  COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS "credit!: StoredDecimal"
           FROM journal_lines line
           JOIN journal_books journal ON journal.id = line.journal_book_id AND journal.schema_id = line.schema_id
           JOIN ledger_accounts account ON account.id = line.account_ref AND account.schema_id = line.schema_id
           WHERE journal.id = ANY($1) AND line.schema_id = $2 AND line.deleted = FALSE
           GROUP BY journal.id, account.number, journal.currency"#,
        &ids,
        relations.schema_id(),
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut journals: BTreeMap<i64, BTreeMap<AccountNumber, (IsoMoney, IsoMoney)>> = BTreeMap::new();
    for row in rows {
        if row.currency != snapshot.currency {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-8b6e67cdf8fc",
            ));
        }
        let segments = AccountNumber::parse(&row.number)
            .map_err(crate::error::internal)?;
        let amounts = (
            money_from_decimal(row.debit.0, &row.currency).map_err(crate::error::internal)?,
            money_from_decimal(row.credit.0, &row.currency).map_err(crate::error::internal)?,
        );
        if journals
            .entry(row.id)
            .or_default()
            .insert(segments, amounts)
            .is_some()
        {
            return Err(crate::error::internal("Duplicate closing activity account"));
        }
    }
    let mut activity = BTreeMap::new();
    for selection in selections {
        let rows = journals.get(&selection.id).ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-51340245946a")
        })?;
        if !generated {
            validate_closing_journal(selection, rows, metadata, all_closings)?;
        }
        for (path, &(debit, credit)) in rows {
            let zero = crate::column_types::money::money_from_decimal(
                rust_decimal::Decimal::ZERO,
                &snapshot.currency,
            )
            .map_err(crate::error::internal)?;
            let entry = activity.entry(path.clone()).or_insert((zero, zero));
            entry.0 = entry.0.add(debit)
                .map_err(crate::error::money)?;
            entry.1 = entry.1.add(credit)
                .map_err(crate::error::money)?;
        }
    }
    Ok(activity)
}

fn validate_closing_journal(
    selection: &ClosingJournal,
    rows: &BTreeMap<AccountNumber, (IsoMoney, IsoMoney)>,
    metadata: &BTreeMap<AccountNumber, AccountMetadata>,
    selections: &[ClosingJournal],
) -> Result<(), Status> {
    let class = |path: &AccountNumber| metadata.get(path).and_then(|m| m.statement_class);
    let control = class(&selection.account);
    let valid_control = match selection.kind {
        TechnicalClosingKind::IncomeTransfer => {
            control.is_none() || control == Some(StatementClass::EquityAndLiabilities)
        }
        TechnicalClosingKind::BalanceTransfer => control.is_none(),
        TechnicalClosingKind::Unspecified => false,
    };
    if !valid_control || !rows.contains_key(&selection.account) || rows.len() < 2 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-35a55530c0e0",
        ));
    }
    for path in rows.keys().filter(|p| **p != selection.account) {
        let valid = match selection.kind {
            TechnicalClosingKind::IncomeTransfer => matches!(
                class(path),
                Some(StatementClass::Expenses | StatementClass::Revenue)
            ),
            TechnicalClosingKind::BalanceTransfer => {
                matches!(
                    class(path),
                    Some(StatementClass::Assets | StatementClass::EquityAndLiabilities)
                ) || selections
                    .iter()
                    .any(|s| s.kind == TechnicalClosingKind::IncomeTransfer && s.account == *path)
            }
            TechnicalClosingKind::Unspecified => false,
        };
        if !valid {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-23f7889e969e",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn lock_report_period_on(
    tx: &mut Transaction<'_, Postgres>,
    requester: Module,
    profile: &str,
    period_id: i64,
    first_period_id: i64,
) -> Result<(), Status> {
    data_access::require_on(
        tx,
        requester,
        profile,
        super::super::data_exports::PERIOD_BALANCES.id(),
    )
    .await?;
    let ids: Vec<i64> = sqlx::query_scalar!(
        r#"SELECT period.id FROM periods period
           JOIN schemas profile ON profile.id = period.schema_id
           JOIN periods first ON first.id = $3 AND first.schema_id = profile.id
           JOIN periods last ON last.id = $1 AND last.schema_id = profile.id
           WHERE profile.name = $2 AND period.period_start >= first.period_start
             AND period.period_end <= last.period_end
             AND first.financial_year_id IS NOT DISTINCT FROM last.financial_year_id
             AND period.financial_year_id IS NOT DISTINCT FROM first.financial_year_id
           ORDER BY period.period_start FOR SHARE OF period"#,
        period_id,
        profile,
        if first_period_id == 0 {
            period_id
        } else {
            first_period_id
        },
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if ids.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-a73c1fd4fb00",
        ));
    }
    Ok(())
}

pub(crate) async fn current_report_period_on(
    tx: &mut Transaction<'_, Postgres>,
    requester: Module,
    profile: &str,
    period_id: i64,
) -> Result<Option<common::proto::kompress::accounting::AccountingPeriod>, Status> {
    data_access::require_on(
        tx,
        requester,
        profile,
        super::super::data_exports::PERIOD_BALANCES.id(),
    )
    .await?;
    let exists: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM periods period
               JOIN schemas profile ON profile.id = period.schema_id
               WHERE period.id = $1 AND profile.name = $2
           ) AS "exists!""#,
        period_id,
        profile,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !exists {
        return Ok(None);
    }
    super::super::periods::lifecycle::load_period(&mut **tx, period_id)
        .await
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_uses_physical_columns_and_rejects_ambiguity() {
        let class = || FieldType::from(AccountingField::StatementClass);
        let columns = vec![(class(), "renamed\"physical".into())];
        assert_eq!(
            optional_column(&columns, class()).unwrap(),
            "source.\"renamed\"\"physical\""
        );
        assert_eq!(
            optional_column(&columns, AccountingField::BalanceSide.into()).unwrap(),
            "NULL::text"
        );
        let mut duplicate = columns.clone();
        duplicate.push((class(), "other".into()));
        assert_eq!(
            optional_column(&duplicate, class())
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[test]
    fn unknown_classification_is_not_silently_missing() {
        assert!(parse_optional(Some("X"), StatementClass::parse, "a", "class").is_err());
        assert_eq!(
            parse_optional(Some("A"), StatementClass::parse, "a", "class").unwrap(),
            Some(StatementClass::Assets)
        );
        assert_eq!(
            parse_optional(None, StatementClass::parse, "a", "class").unwrap(),
            None
        );
    }
    #[test]
    fn ordinary_currency_gain_and_loss_cannot_be_declared_technical_closing() {
        use crate::column_types::money::money_from_decimal;
        use rust_decimal::Decimal;
        let money = |n| money_from_decimal(Decimal::from(n), "EUR").unwrap();
        let metadata: BTreeMap<_, _> = [
            ("211", StatementClass::Assets),
            ("663", StatementClass::Revenue),
            ("563", StatementClass::Expenses),
            ("411", StatementClass::EquityAndLiabilities),
        ]
        .into_iter()
        .map(|(path, class)| {
            (
                AccountNumber::parse(path).unwrap(),
                AccountMetadata {
                    denomination_currency: "EUR".into(),
                    statement_class: Some(class),
                    balance_side: None,
                },
            )
        })
        .collect();
        let gain = BTreeMap::from([
            (AccountNumber::parse("211").unwrap(), (money(50), money(0))),
            (AccountNumber::parse("663").unwrap(), (money(0), money(50))),
        ]);
        for control in ["211", "663", "411"] {
            let selection = ClosingJournal {
                id: 1,
                kind: TechnicalClosingKind::IncomeTransfer,
                account: AccountNumber::parse(control).unwrap(),
            };
            assert!(validate_closing_journal(&selection, &gain, &metadata, &[]).is_err());
        }
        let loss = BTreeMap::from([
            (AccountNumber::parse("563").unwrap(), (money(50), money(0))),
            (AccountNumber::parse("211").unwrap(), (money(0), money(50))),
        ]);
        for control in ["211", "563", "411"] {
            for kind in [
                TechnicalClosingKind::IncomeTransfer,
                TechnicalClosingKind::BalanceTransfer,
            ] {
                let selection = ClosingJournal {
                    id: 1,
                    kind,
                    account: AccountNumber::parse(control).unwrap(),
                };
                assert!(validate_closing_journal(&selection, &loss, &metadata, &[]).is_err());
            }
        }
        let transfer = BTreeMap::from([
            (AccountNumber::parse("663").unwrap(), (money(50), money(0))),
            (AccountNumber::parse("411").unwrap(), (money(0), money(50))),
        ]);
        let selection = ClosingJournal {
            id: 2,
            kind: TechnicalClosingKind::IncomeTransfer,
            account: AccountNumber::parse("411").unwrap(),
        };
        validate_closing_journal(&selection, &transfer, &metadata, &[]).unwrap();
        let selection = ClosingJournal {
            kind: TechnicalClosingKind::BalanceTransfer,
            ..selection
        };
        assert!(validate_closing_journal(&selection, &transfer, &metadata, &[]).is_err());
    }
}
