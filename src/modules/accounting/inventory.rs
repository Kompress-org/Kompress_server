use crate::modules::inventory_valuation::integration::{BusinessDate, RecordIdentity};
use common::iso_money::serde as money;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DocumentPosting {
    pub source: RecordIdentity,
    pub line_id: i64,
    pub account: i64,
    pub date: BusinessDate,
    #[serde(with = "money")]
    pub amount: crate::column_types::money::IsoMoney,
}

pub(crate) fn authorize_read(role: &str, profile: &str) -> Result<(), Status> {
    crate::auth::rbac::authorize_journal_for_role(role, profile, crate::auth::rbac::action::READ)
}

pub(super) async fn uses_binding(
    connection: &mut PgConnection,
    schema_id: i64,
    binding_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM stock_rules WHERE schema_id = $1 AND binding_id = $2 AND deleted = FALSE) AS "exists!""#,
        schema_id, binding_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)
}

pub(super) async fn validate_deactivation(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<(), Status> {
    let installed: bool =
        sqlx::query_scalar!(r#"SELECT to_regclass('stock_rules') IS NOT NULL AS "installed!""#)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    if !installed {
        return Ok(());
    }
    let configured: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM stock_rules WHERE schema_id = $1 AND deleted = FALSE)
             OR EXISTS (SELECT 1 FROM stock_obligations WHERE schema_id = $1) AS "configured!""#,
        schema_id,
    ).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if configured {
        return Err(Status::failed_precondition(
            "Remove inventory accounting rules before changing the accounting engine; recorded obligations require a data transition",
        ));
    }
    Ok(())
}

pub(super) async fn delete_profile(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<(), Status> {
    let installed: bool =
        sqlx::query_scalar!(r#"SELECT to_regclass('stock_rules') IS NOT NULL AS "installed!""#)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    if !installed {
        return Ok(());
    }
    let history: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM stock_obligations WHERE schema_id = $1) AS "exists!""#,
        schema_id,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if history {
        return Err(Status::failed_precondition(
            "A profile with inventory accounting history cannot be deleted",
        ));
    }
    for table in [
        super::inventory_tables::ACCOUNTING_RULE_REVISIONS,
        super::inventory_tables::ACCOUNTING_RULES,
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE schema_id = $1"
        )))
        .bind(schema_id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(crate) async fn profile_currency(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<String, Status> {
    let relations =
        super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    super::relations::accounting_currency(tx, &relations).await
}

pub(crate) async fn validate_account(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    id: i64,
    currency: &str,
) -> Result<(), Status> {
    let relations =
        super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    if super::relations::accounting_currency(tx, &relations).await? != currency {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-2da72a660280",
        ));
    }
    let accounts = super::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        relations.profile_name(),
    )
    .await?;
    let path: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT number FROM {} WHERE schema_id = $1 AND id = $2 AND deleted = FALSE AND denomination_currency = $3", accounts.storage(),
    ))).bind(schema_id).bind(id).bind(currency).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let path =
        super::accounts::AccountNumber::parse(&path.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-c7ea194d2f66")
        })?)
        .map_err(Status::invalid_argument)?;
    if super::accounts::tracking::resolve_account_number_id(tx, &relations, &path, currency).await?
        != id
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-c93ade138169",
        ));
    }
    Ok(())
}

pub(crate) async fn source_posting(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table: i64,
    row: i64,
) -> Result<Option<DocumentPosting>, Status> {
    use sqlx::Row;
    let date_column: Option<String> = sqlx::query_scalar!(
        "SELECT tax_point_date_physical_column FROM table_accounting_definitions WHERE schema_id = $1 AND table_definition_id = $2",
        schema_id, table,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(date_column) = date_column else {
        return Ok(None);
    };
    let relations =
        super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
    let posting = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT line.id, line.account_ref, line.side, line.amount, source.{date} AS business_date FROM journal_lines line
         JOIN {source} source ON source.id = line.source_record_id
         WHERE line.source_table_definition_id = $1 AND line.source_record_id = $2 AND line.source_component = 'primary'
           AND line.schema_id = $3 AND NOT line.deleted AND line.reverses_line_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $3 AND reversal.reverses_line_id = line.id)",
        date = crate::catalog::shared::table_source::quote(&date_column), source = source.read_sql(),
    ))).bind(table).bind(row).bind(relations.schema_id()).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(posting) = posting else {
        return Ok(None);
    };
    let currency = super::relations::accounting_currency(tx, &relations).await?;
    let amount = crate::column_types::stored_decimal::read(&posting, "amount")
        .map_err(crate::error::internal)?;
    let side: super::posting::AccountSide = posting
        .try_get::<String, _>("side")
        .map_err(crate::error::internal)?
        .parse()
        .map_err(Status::data_loss)?;
    let amount = crate::column_types::money::money_from_decimal(amount, &currency)
        .map_err(Status::data_loss)?;
    let amount = match side {
        super::posting::AccountSide::Debit => amount,
        super::posting::AccountSide::Credit => -amount,
    };
    Ok(Some(DocumentPosting {
        source: RecordIdentity {
            table_id: table,
            row_id: row,
        },
        line_id: posting.try_get("id").map_err(crate::error::internal)?,
        account: posting
            .try_get("account_ref")
            .map_err(crate::error::internal)?,
        date: BusinessDate(
            posting
                .try_get::<jiff_sqlx::Date, _>("business_date")
                .map_err(crate::error::internal)?
                .to_jiff(),
        ),
        amount,
    }))
}

pub(crate) async fn posting_revisions(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<(i64, i64, bool)>, Status> {
    let relations =
        super::relations::resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    sqlx::query!(
        "SELECT id, row_revision, deleted FROM journal_lines WHERE schema_id = $1 ORDER BY id",
        relations.schema_id(),
    )
    .fetch_all(&mut **tx)
    .await
    .map(|rows| rows.into_iter().map(|row| (row.id, row.row_revision, row.deleted)).collect())
    .map_err(crate::error::internal)
}
