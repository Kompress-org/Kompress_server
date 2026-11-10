use super::{Feed, SyncStep, progress, response_file};
use anyhow::{Context, Result, anyhow, bail};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use reqwest::{
    Client, StatusCode,
    header::{ETAG, IF_NONE_MATCH},
};
use serde_json::{Map, Value};
use sqlx::{Connection, PgConnection, PgPool, Postgres, QueryBuilder};
use std::{
    fs::File,
    io::{Read, Seek},
};
use tokio::sync::mpsc;

const URL: &str = "https://opendata.csu.gov.cz/soubory/od/od_org03/res_data.csv";
const BATCH: usize = 1000;
const COLUMNS: &[&str] = &[
    "ICO",
    "OKRESLAU",
    "DDATVZN",
    "DDATZAN",
    "ZPZAN",
    "DDATPAKT",
    "FORMA",
    "ROSFORMA",
    "KATPO",
    "NACE",
    "NACE2025",
    "ICZUJ",
    "FIRMA",
    "CISS2010",
    "KODADM",
    "TEXTADR",
    "PSC",
    "OBEC_TEXT",
    "COBCE_TEXT",
    "ULICE_TEXT",
    "TYPCDOM",
    "CDOM",
    "COR",
    "DATPLAT",
    "PRIZNAK",
];

pub(super) struct Company {
    pub ico: String,
    pub name: String,
    pub legal_form: String,
    pub address: String,
    pub street: String,
    pub postal_code: String,
    pub city: String,
    pub established: Option<Date>,
    pub terminated: Option<Date>,
    pub payload: Value,
    pub updated: Date,
}
pub(super) async fn upsert(companies: &[Company], connection: &mut PgConnection) -> Result<()> {
    let mut query = QueryBuilder::<Postgres>::new("INSERT INTO cz_registry
        (ico, name, legal_form, address, street, postal_code, city, established_on, terminated_on, payload, updated_on) ");
    query.push_values(companies, |mut row, company| {
        row.push_bind(&company.ico)
            .push_bind(&company.name)
            .push_bind(&company.legal_form)
            .push_bind(&company.address)
            .push_bind(&company.street)
            .push_bind(&company.postal_code)
            .push_bind(&company.city)
            .push_bind(company.established.map(|v| v.to_sqlx()))
            .push_bind(company.terminated.map(|v| v.to_sqlx()))
            .push_bind(&company.payload)
            .push_bind(company.updated.to_sqlx());
    });
    query.push(" ON CONFLICT (ico) DO UPDATE SET name = EXCLUDED.name, legal_form = EXCLUDED.legal_form,
        address = EXCLUDED.address, street = EXCLUDED.street, postal_code = EXCLUDED.postal_code,
        city = EXCLUDED.city, established_on = EXCLUDED.established_on, terminated_on = EXCLUDED.terminated_on,
        payload = EXCLUDED.payload, updated_on = EXCLUDED.updated_on, removed_on = NULL");
    query.build().execute(connection).await?;
    Ok(())
}

pub(super) async fn counts(connection: &mut PgConnection) -> Result<()> {
    sqlx::query("UPDATE cz_sync SET records = (SELECT count(*) FROM cz_registry),
        lookup_rows = (SELECT count(*) FROM cz_registry WHERE removed_on IS NULL AND terminated_on IS NULL),
        removed = (SELECT count(*) FROM cz_registry WHERE removed_on IS NOT NULL) WHERE feed = 'file'")
        .execute(connection).await?;
    Ok(())
}

pub(super) async fn sync(
    pool: &PgPool,
    connection: &mut PgConnection,
    client: &Client,
) -> Result<()> {
    progress(pool, Feed::File, SyncStep::CzFile, 0, 0).await;
    let version: Option<String> =
        sqlx::query_scalar("SELECT source_version FROM cz_sync WHERE feed = 'file'")
            .fetch_optional(&mut *connection)
            .await?;
    let mut request = client.get(URL);
    if let Some(version) = version.filter(|v| !v.is_empty()) {
        request = request.header(IF_NONE_MATCH, version);
    }
    let response = request.send().await?;
    if response.status() == StatusCode::NOT_MODIFIED {
        return Ok(());
    }
    if response.status() != StatusCode::OK {
        bail!("Unexpected ČSÚ file status: {}", response.status());
    }
    let version = response
        .headers()
        .get(ETAG)
        .map(|v| v.to_str().map(str::to_owned))
        .transpose()?
        .unwrap_or_default();
    let file = response_file(response).await?;
    let (sender, mut receiver) = mpsc::channel::<Vec<Company>>(4);
    let parser = tokio::task::spawn_blocking(move || parse(file, sender));
    let mut tx = connection.begin().await?;
    let written: Result<i32> = async {
        let mut done = 0i32;
        while let Some(batch) = receiver.recv().await {
            upsert(&batch, &mut tx).await?;
            done = done
                .checked_add(i32::try_from(batch.len())?)
                .context("ČSÚ progress overflow")?;
            progress(pool, Feed::File, SyncStep::CzFile, done, 0).await;
        }
        Ok(done)
    }
    .await;
    drop(receiver);
    let parsed = parser.await?;
    let done = written?;
    let (date, skipped) = parsed?;
    if done == 0 {
        bail!("ČSÚ file contains zero companies");
    }
    sqlx::query(
        "UPDATE cz_registry SET removed_on = $1 WHERE updated_on < $1 AND removed_on IS NULL",
    )
    .bind(date.to_sqlx())
    .execute(&mut *tx)
    .await?;
    sqlx::query("INSERT INTO cz_sync (feed, applied_through, source_version, succeeded_at, error) VALUES ('file', $1, $2, now(), '')
        ON CONFLICT (feed) DO UPDATE SET applied_through = EXCLUDED.applied_through, source_version = EXCLUDED.source_version, succeeded_at = now(), error = ''")
        .bind(date.to_sqlx()).bind(version).execute(&mut *tx).await?;
    counts(&mut tx).await?;
    sqlx::query("INSERT INTO cz_sync (feed) VALUES ('changes') ON CONFLICT (feed) DO UPDATE SET last_batch = NULL, applied_through = NULL")
        .execute(&mut *tx).await?;
    tx.commit().await?;
    tracing::info!(rows = done, skipped, %date, "Applied ČSÚ company file");
    Ok(())
}

fn parse(mut file: File, sender: mpsc::Sender<Vec<Company>>) -> Result<(Date, usize)> {
    // Determine the file data date before streaming rows, so all upserts use its maximum.
    let mut reader = csv::Reader::from_reader(&mut file);
    let headers = reader.headers()?.clone();
    for column in COLUMNS {
        if !headers.iter().any(|header| header == *column) {
            bail!("Missing ČSÚ column {column}");
        }
    }
    let index = headers
        .iter()
        .position(|header| header == "DATPLAT")
        .context("Missing DATPLAT")?;
    let mut maximum: Option<Date> = None;
    for row in reader.records() {
        let row = row?;
        let date: Date = row.get(index).context("Missing DATPLAT")?.parse()?;
        maximum = Some(maximum.map_or(date, |old| old.max(date)));
    }
    drop(reader);
    file.rewind()?;
    let maximum = maximum.context("ČSÚ file contains zero rows")?;
    let (_, skipped) = parse_reader(file, |mut batch| {
        for company in &mut batch {
            company.updated = maximum;
        }
        sender
            .blocking_send(batch)
            .map_err(|_| anyhow!("ČSÚ writer stopped"))
    })?;
    Ok((maximum, skipped))
}
fn parse_reader(
    reader: impl Read,
    mut emit: impl FnMut(Vec<Company>) -> Result<()>,
) -> Result<(Date, usize)> {
    let mut reader = csv::Reader::from_reader(reader);
    let headers = reader.headers()?.clone();
    for column in COLUMNS {
        if !headers.iter().any(|header| header == *column) {
            bail!("Missing ČSÚ column {column}");
        }
    }
    let mut date: Option<Date> = None;
    let mut skipped = 0;
    let mut batch = Vec::with_capacity(BATCH);
    for record in reader.records() {
        let record = record?;
        let line = record.position().map(|p| p.line()).unwrap_or(0);
        let payload = Value::Object(
            headers
                .iter()
                .zip(record.iter())
                .map(|(k, v)| (k.to_owned(), Value::String(v.to_owned())))
                .collect::<Map<_, _>>(),
        );
        let data_date: Date = payload["DATPLAT"]
            .as_str()
            .context("Missing DATPLAT")?
            .parse()
            .with_context(|| format!("Invalid DATPLAT on line {line}"))?;
        date = Some(date.map_or(data_date, |old| old.max(data_date)));
        if let Some(company) = company(payload, line)? {
            batch.push(company);
            if batch.len() == BATCH {
                emit(std::mem::take(&mut batch))?;
            }
        } else {
            skipped += 1;
        }
    }
    if !batch.is_empty() {
        emit(batch)?;
    }
    Ok((date.context("ČSÚ file contains zero rows")?, skipped))
}
fn company(payload: Value, line: u64) -> Result<Option<Company>> {
    let text = |key: &str| payload[key].as_str().unwrap_or("").to_owned();
    let ico = text("ICO");
    if ico.len() != 8 || !ico.bytes().all(|b| b.is_ascii_digit()) {
        bail!("Invalid ICO on line {line}: {ico}");
    }
    if text("FIRMA").trim().is_empty() {
        return Ok(None);
    }
    let date = |key: &str| -> Result<Option<Date>> {
        let value = text(key);
        if value.is_empty() {
            Ok(None)
        } else {
            Ok(Some(value.parse().with_context(|| {
                format!("Invalid {key} on line {line}")
            })?))
        }
    };
    let place = if text("ULICE_TEXT").is_empty() {
        text("COBCE_TEXT")
    } else {
        text("ULICE_TEXT")
    };
    let numbers = [text("CDOM"), text("COR")]
        .into_iter()
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>()
        .join("/");
    let street = [place, numbers]
        .into_iter()
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let postal_code = text("PSC");
    let city = text("OBEC_TEXT");
    let locality = [postal_code.clone(), city.clone()]
        .into_iter()
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let address = if text("TEXTADR").is_empty() {
        [street.clone(), locality]
            .into_iter()
            .filter(|v| !v.is_empty())
            .collect::<Vec<_>>()
            .join(", ")
    } else {
        text("TEXTADR")
    };
    Ok(Some(Company {
        ico,
        name: text("FIRMA"),
        legal_form: text("FORMA"),
        address,
        street,
        postal_code,
        city,
        established: date("DDATVZN")?,
        terminated: date("DDATZAN")?,
        updated: date("DATPLAT")?.context("Missing DATPLAT")?,
        payload,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn csv_stream_preserves_fields_and_rejects_missing_columns() {
        let csv = concat!(
            "ICO,OKRESLAU,DDATVZN,DDATZAN,ZPZAN,DDATPAKT,FORMA,ROSFORMA,KATPO,NACE,NACE2025,ICZUJ,FIRMA,CISS2010,KODADM,TEXTADR,PSC,OBEC_TEXT,COBCE_TEXT,ULICE_TEXT,TYPCDOM,CDOM,COR,DATPLAT,PRIZNAK\n",
            "00000205,CZ0100,1972-01-01,,,2026-09-30,301,301,450,02,02,500178,\"Vojenské lesy a statky ČR, s.p.\",11001,22204199,\"\",16000,Praha,Dejvice,Pod Juliskou,1,1621,5,2026-10-31,\n"
        );
        let mut rows = Vec::new();
        let (date, skipped) = parse_reader(csv.as_bytes(), |batch| {
            rows.extend(batch);
            Ok(())
        })
        .unwrap();
        assert_eq!(date, jiff::civil::date(2026, 10, 31));
        assert_eq!(skipped, 0);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ico, "00000205");
        assert_eq!(rows[0].name, "Vojenské lesy a statky ČR, s.p.");
        assert_eq!(rows[0].address, "Pod Juliskou 1621/5, 16000 Praha");
        assert!(rows[0].terminated.is_none());
        assert_eq!(rows[0].payload["NACE"], "02");
        assert!(
            parse_reader("ICO,FIRMA\n".as_bytes(), |_| Ok(()))
                .unwrap_err()
                .to_string()
                .contains("Missing ČSÚ column")
        );
        let invalid = csv.replace("00000205", "205");
        assert!(
            parse_reader(invalid.as_bytes(), |_| Ok(()))
                .unwrap_err()
                .to_string()
                .contains("line 2")
        );
    }
    #[test]
    fn csv_company_address_and_identity() {
        let payload = serde_json::json!({"ICO":"00000205", "FIRMA":"Company", "FORMA":"301", "ULICE_TEXT":"Pod Juliskou", "CDOM":"1621", "COR":"5", "PSC":"16000", "OBEC_TEXT":"Praha", "DDATVZN":"1972-01-01", "DDATZAN":"", "DATPLAT":"2026-10-31"});
        let row = company(payload.clone(), 2).unwrap().unwrap();
        assert_eq!(row.ico, "00000205");
        assert_eq!(row.street, "Pod Juliskou 1621/5");
        assert_eq!(row.address, "Pod Juliskou 1621/5, 16000 Praha");
        assert_eq!(row.terminated, None);
        let mut village = payload.clone();
        village["ULICE_TEXT"] = "".into();
        village["COBCE_TEXT"] = "Dejvice".into();
        village["COR"] = "".into();
        assert_eq!(company(village, 3).unwrap().unwrap().street, "Dejvice 1621");
        let mut explicit = payload.clone();
        explicit["TEXTADR"] = "Official address".into();
        assert_eq!(
            company(explicit, 4).unwrap().unwrap().address,
            "Official address"
        );
        let mut unnamed = payload.clone();
        unnamed["FIRMA"] = "".into();
        assert!(company(unnamed, 5).unwrap().is_none());
        let mut invalid = payload;
        invalid["ICO"] = "205".into();
        assert!(
            company(invalid, 42)
                .err()
                .unwrap()
                .to_string()
                .contains("line 42")
        );
    }
}
