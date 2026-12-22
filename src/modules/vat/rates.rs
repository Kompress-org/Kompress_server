use super::*;
use crate::catalog::shared::table_source::{self, TableSource};
use crate::table_definition::models::ColumnDeclaration as Column;
use Role::*;
use calculate::Problem;
use configuration::{Family, Fields};
use jiff::civil::{Date as Day, date};
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use vat_calculation::VatCategory;

pub(super) fn declarations() -> [(Role, Column); 7] {
    [
        (RateName, Column::new("Name", FieldType::Text)),
        (RateValue, Column::new("Rate", FieldType::Numeric)),
        (RateCategory, Column::new("Category", FieldType::Text)),
        (ValidFrom, Column::new("Valid from", FieldType::Date)),
        (ValidTo, Column::new("Valid to", FieldType::Date)),
        (Exemption, Column::new("Exemption reason", FieldType::Text)),
        (
            ExemptionCode,
            Column::new("Exemption reason code", FieldType::Text),
        ),
    ]
}

pub(super) async fn seed(tx: Tx<'_, '_>, family: &Family) -> Result<(), Status> {
    let source = table_source::load(&mut **tx, family.rates).await?;
    let table = source.physical_relation();
    if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {table})"
    )))
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?
    {
        return Ok(());
    }
    let fields = family.fields(tx).await?;
    let names = declarations().map(|(role, _)| fields.sql(role)).join(", ");
    let old = Some(date(2024, 12, 31));
    let now = Some(date(2025, 1, 1));
    use VatCategory::*;
    let exempt = "dodanie je oslobodené od dane";
    let reverse = "prenesenie daňovej povinnosti";
    // One wording for both reasons to charge no VAT at all. A second row would leave category O ambiguous.
    let outside = "dodávateľ nie je platiteľom DPH alebo dodanie nie je predmetom DPH";
    for (name, rate, kind, from, to, reason, code) in [
        ("23 %", Some(23), Standard, now, None, None, None),
        ("19 %", Some(19), Standard, now, None, None, None),
        ("5 %", Some(5), Standard, now, None, None, None),
        (
            "20 %",
            Some(20),
            Standard,
            Some(date(2011, 1, 1)),
            old,
            None,
            None,
        ),
        (
            "10 %",
            Some(10),
            Standard,
            Some(date(2007, 1, 1)),
            old,
            None,
            None,
        ),
        (
            "5 %",
            Some(5),
            Standard,
            Some(date(2023, 1, 1)),
            old,
            None,
            None,
        ),
        ("0 %", Some(0), Zero, None, None, None, None),
        (exempt, Some(0), Exempt, None, None, Some(exempt), None),
        (
            reverse,
            Some(0),
            ReverseCharge,
            None,
            None,
            Some(reverse),
            Some("VATEX-EU-AE"),
        ),
        (
            "mimo DPH",
            None,
            OutsideScope,
            None,
            None,
            Some(outside),
            Some("VATEX-EU-O"),
        ),
        (
            "Dodanie do iného členského štátu",
            Some(0),
            IntraCommunity,
            None,
            None,
            Some(exempt),
            Some("VATEX-EU-IC"),
        ),
        (
            "Vývoz tovaru",
            Some(0),
            Export,
            None,
            None,
            Some(exempt),
            Some("VATEX-EU-G"),
        ),
    ] {
        let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {table} ({names}) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id"
        )))
        .bind(name)
        .bind(rate.map(Decimal::from))
        .bind(kind.code())
        .bind(from.map(|d| d.to_sqlx()))
        .bind(to.map(|d| d.to_sqlx()))
        .bind(reason)
        .bind(code)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
        crate::search::enqueue_search_index_job(
            tx,
            &source.schema,
            &source.relation,
            id,
            crate::search::SearchIndexOperation::Upsert,
        )
        .await
        .map_err(internal)?;
    }
    let digest = contents(tx, &source).await?;
    sqlx::query(
        "INSERT INTO vat_seeds (rates, digest) VALUES ($1, $2) ON CONFLICT (rates) DO UPDATE SET digest = EXCLUDED.digest",
    )
    .bind(family.rates)
    .bind(digest)
    .execute(&mut **tx)
    .await
    .map_err(internal)?;
    Ok(())
}

async fn contents(conn: &mut PgConnection, source: &TableSource) -> Result<String, Status> {
    let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT to_jsonb(rate)::text FROM {} rate ORDER BY id",
        source.physical_relation()
    )))
    .fetch_all(conn)
    .await
    .map_err(internal)?;
    Ok(crate::digest::sha256_hex(rows.join("\n").as_bytes()))
}

/// Whether the table still holds exactly the prefilled rows.
pub(super) async fn unmodified(conn: &mut PgConnection, table: i64) -> Result<bool, Status> {
    let seeded: Option<String> = sqlx::query_scalar("SELECT digest FROM vat_seeds WHERE rates = $1")
        .bind(table)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal)?;
    let Some(seeded) = seeded else { return Ok(false) };
    let source = table_source::load(&mut *conn, table).await?;
    Ok(contents(conn, &source).await? == seeded)
}

#[derive(sqlx::FromRow)]
pub(super) struct ReasonFields {
    pub text: Option<String>,
    pub code: Option<String>,
}

/// The one matching rate valid that day.
pub(super) async fn valid(
    tx: Tx<'_, '_>,
    source: &TableSource,
    fields: &Fields,
    day: Day,
    category: VatCategory,
    rate: Option<Decimal>,
) -> Result<Result<ReasonFields, Problem>, Status> {
    let table = source.read_sql();
    let [code, percent, start, end, reason, reason_code] = [
        RateCategory,
        RateValue,
        ValidFrom,
        ValidTo,
        Exemption,
        ExemptionCode,
    ]
    .map(|role| fields.sql(role));
    let mut choices = sqlx::query_as::<_, ReasonFields>(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT {reason} AS text, {reason_code} AS code FROM {table}
         WHERE NOT deleted AND retired_at IS NULL AND {code} = $1 AND {percent} IS NOT DISTINCT FROM $2
           AND ({start} IS NULL OR {start} <= $3) AND ({end} IS NULL OR {end} >= $3)
         LIMIT 2"
    )))
    .bind(category.code())
    .bind(rate)
    .bind(day.to_sqlx())
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    if choices.len() == 1 {
        return Ok(Ok(choices.remove(0)));
    }
    let key = if choices.is_empty() {
        "server-vat-invalid-rate"
    } else {
        "server-vat-ambiguous-rate"
    };
    Ok(Err(Problem {
        key,
        args: vec![
            ("rate", rate.map(|r| format!(" {r} %")).unwrap_or_default()),
            ("category", category.code().into()),
            ("date", day.to_string()),
        ],
    }))
}
