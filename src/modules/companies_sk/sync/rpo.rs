use super::{download, progress, Feed, SyncStep};
use anyhow::{Context, Result, bail};
use common::company_registry::RecordError;
use common::proto::kompress::companies::CompanyDetails;
use flate2::read::GzDecoder;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use reqwest::Client;
use serde::Deserialize;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use sqlx::{Connection, PgConnection, PgPool, Postgres, QueryBuilder};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::{BufRead, BufReader, Read},
};
use tokio::sync::mpsc;

const BUCKET: &str =
    "https://frkqbrydxwdp.compat.objectstorage.eu-frankfurt-1.oraclecloud.com/susr-rpo";
#[derive(Debug, PartialEq)]
struct Plan {
    full: Option<Date>,
    dailies: Vec<Date>,
}
fn plan(
    full_export_on: Option<Date>,
    applied_through: Option<Date>,
    complete_full: &[Date],
    dailies: &[Date],
) -> Plan {
    let full = complete_full
        .iter()
        .copied()
        .max()
        .filter(|latest| full_export_on.is_none_or(|old| *latest > old));
    let mut next = if let Some(full) = full {
        Some(full)
    } else if full_export_on.is_some() {
        applied_through.and_then(|day| day.tomorrow().ok())
    } else {
        None
    };
    let available: BTreeSet<_> = dailies.iter().copied().collect();
    let mut days = Vec::new();
    while let Some(day) = next {
        if !available.contains(&day) {
            break;
        }
        days.push(day);
        next = day.tomorrow().ok();
    }
    Plan {
        full,
        dailies: days,
    }
}
#[derive(Debug, PartialEq)]
enum Key {
    Part(Date),
    List(Date),
    Daily(Date),
}
fn key(text: &str) -> Option<Key> {
    if let Some(name) = text.strip_prefix("batch-init/init_") {
        let date = name.get(..10)?.parse().ok()?;
        let suffix = name.get(10..)?;
        if suffix == "_list.txt" {
            return Some(Key::List(date));
        }
        let part = suffix.strip_prefix('_')?.strip_suffix(".json.gz")?;
        if part.len() == 3 && part.bytes().all(|b| b.is_ascii_digit()) {
            return Some(Key::Part(date));
        }
    }
    if let Some(name) = text
        .strip_prefix("batch-daily/actual_")
        .and_then(|s| s.strip_suffix(".json.gz"))
    {
        return name.parse().ok().map(Key::Daily);
    }
    None
}
struct Listing {
    keys: Vec<String>,
    next: Option<String>,
}
#[derive(Deserialize)]
struct ListBucketResult {
    #[serde(rename = "Contents", default)]
    contents: Vec<Contents>,
    #[serde(rename = "IsTruncated", default)]
    is_truncated: String,
    #[serde(rename = "NextContinuationToken")]
    next: Option<String>,
}
#[derive(Deserialize)]
struct Contents {
    #[serde(rename = "Key", default)]
    key: String,
}
fn parse_listing(input: impl BufRead) -> Result<Listing> {
    let ListBucketResult { contents, is_truncated, next } = quick_xml::de::from_reader(input)?;
    let truncated = is_truncated.trim() == "true";
    let keys = contents
        .into_iter()
        .filter(|entry| key(&entry.key).is_some())
        .map(|entry| entry.key)
        .collect();
    if truncated && next.as_ref().is_none_or(|s| s.is_empty()) {
        bail!("Truncated S3 listing has no continuation token");
    }
    Ok(Listing {
        keys,
        next: if truncated { next } else { None },
    })
}
fn complete_parts(date: Date, manifest: &str, keys: &BTreeSet<String>) -> Option<Vec<String>> {
    let parts: Vec<_> = manifest
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("batch-init/{s}"))
        .collect();
    if !keys.contains(&format!("batch-init/init_{date}_list.txt")) || parts.is_empty() {
        return None;
    }
    let mut seen = BTreeSet::new();
    parts
        .iter()
        .all(|part| key(part) == Some(Key::Part(date)) && keys.contains(part) && seen.insert(part))
        .then_some(parts)
}
async fn listing(client: &Client, prefix: &str) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut next = None;
    let mut tokens = BTreeSet::new();
    loop {
        let mut request = client
            .get(format!("{BUCKET}/"))
            .query(&[("list-type", "2"), ("prefix", prefix)]);
        if let Some(token) = &next {
            request = request.query(&[("continuation-token", token)]);
        }
        let file = super::response_file(request.send().await?).await?;
        let page =
            tokio::task::spawn_blocking(move || parse_listing(BufReader::new(file))).await??;
        keys.extend(page.keys);
        next = page.next;
        match &next {
            None => break,
            Some(token) if !tokens.insert(token.clone()) => bail!("Repeated S3 continuation token"),
            _ => {}
        }
    }
    Ok(keys)
}
pub(super) async fn sync(pool: &PgPool, connection: &mut PgConnection, client: &Client) -> Result<()> {
    let state: Option<(Option<jiff_sqlx::Date>, Option<jiff_sqlx::Date>)> =
        sqlx::query_as("SELECT full_export_on, applied_through FROM sk_sync WHERE feed = 'rpo'")
            .fetch_optional(&mut *connection)
            .await?;
    let (full, through) = state.unwrap_or_default();
    let full = full.map(Date::from);
    let through = through.map(Date::from);
    let mut keys: BTreeSet<_> = listing(client, "batch-init/").await?.into_iter().collect();
    keys.extend(listing(client, "batch-daily/").await?);
    let mut complete = BTreeMap::new();
    let mut daily = BTreeMap::new();
    for name in &keys {
        match key(name) {
            Some(Key::List(date)) if full.is_none_or(|old| date > old) => {
                let file = download(client, &format!("{BUCKET}/{name}")).await?;
                let manifest = tokio::task::spawn_blocking(move || {
                    let mut text = String::new();
                    BufReader::new(file).read_to_string(&mut text)?;
                    Ok::<_, anyhow::Error>(text)
                })
                .await??;
                if let Some(parts) = complete_parts(date, &manifest, &keys) {
                    complete.insert(date, parts);
                }
            }
            Some(Key::Daily(date)) => {
                daily.insert(date, name.clone());
            }
            _ => {}
        }
    }
    let plan = plan(
        full,
        through,
        &complete.keys().copied().collect::<Vec<_>>(),
        &daily.keys().copied().collect::<Vec<_>>(),
    );
    let reread_any = reread(connection).await?;
    let applied = reread_any || plan.full.is_some() || !plan.dailies.is_empty();
    if let Some(date) = plan.full {
        let total = i32::try_from(complete[&date].len())?;
        progress(pool, Feed::Rpo, SyncStep::FullExport, 0, total).await;
        // One transaction for the whole export: until it commits, lookup keeps the previous
        // snapshot instead of a mix of parts rolled back to the export date.
        let mut tx = connection.begin().await?;
        for (index, part) in complete[&date].iter().enumerate() {
            if apply_file(&mut tx, client, part, date).await? == 0 {
                bail!("RPO file {part} contains zero records");
            }
            progress(pool, Feed::Rpo, SyncStep::FullExport, i32::try_from(index + 1)?, total).await;
        }
        // Records this export no longer contains are kept, marked with the date they disappeared.
        sqlx::query("UPDATE sk_registry SET removed_on = $1 WHERE exported_on < $1 AND removed_on IS NULL")
            .bind(date.to_sqlx())
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO sk_sync (feed, full_export_on, applied_through) VALUES ('rpo', $1, $2) ON CONFLICT (feed) DO UPDATE SET full_export_on = EXCLUDED.full_export_on, applied_through = EXCLUDED.applied_through")
            .bind(date.to_sqlx()).bind(date.yesterday()?.to_sqlx()).execute(&mut *tx).await?;
        tx.commit().await?;
    }
    let total = i32::try_from(plan.dailies.len())?;
    if total > 0 {
        progress(pool, Feed::Rpo, SyncStep::DailyFiles, 0, total).await;
    }
    for (index, date) in plan.dailies.into_iter().enumerate() {
        // A daily file may legitimately list no changes.
        let mut tx = connection.begin().await?;
        apply_file(&mut tx, client, &daily[&date], date).await?;
        sqlx::query("INSERT INTO sk_sync (feed, applied_through) VALUES ('rpo', $1) ON CONFLICT (feed) DO UPDATE SET applied_through = EXCLUDED.applied_through")
            .bind(date.to_sqlx()).execute(&mut *tx).await?;
        tx.commit().await?;
        progress(pool, Feed::Rpo, SyncStep::DailyFiles, i32::try_from(index + 1)?, total).await;
    }
    sqlx::query("UPDATE sk_sync
        SET records = c.records, lookup_rows = c.lookup_rows, removed = c.removed, unnamed = c.unnamed, unreadable = c.unreadable
        FROM (
            SELECT count(*) AS records,
                count(*) FILTER (WHERE name IS NOT NULL AND ico IS NOT NULL AND removed_on IS NULL AND terminated_on IS NULL) AS lookup_rows,
                count(*) FILTER (WHERE removed_on IS NOT NULL) AS removed,
                count(*) FILTER (WHERE name IS NULL AND parse_error IS NULL) AS unnamed,
                count(*) FILTER (WHERE parse_error IS NOT NULL) AS unreadable
            FROM sk_registry
        ) c
        WHERE feed = 'rpo' AND ($1 OR sk_sync.records = 0)")
        .bind(applied).execute(&mut *connection).await?;
    Ok(())
}

struct Export<'a> {
    date: Date,
    sender: &'a mpsc::Sender<Value>,
}
impl<'de> DeserializeSeed<'de> for Export<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_map(self)
    }
}
impl<'de> Visitor<'de> for Export<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("RPO export map")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> std::result::Result<(), M::Error> {
        let mut date = None;
        let mut results = false;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "exportDate" => {
                    if date.is_some() {
                        return Err(de::Error::custom("Duplicate exportDate"));
                    }
                    date = Some(
                        map.next_value::<String>()?
                            .parse::<Date>()
                            .map_err(de::Error::custom)?,
                    );
                    if date != Some(self.date) {
                        return Err(de::Error::custom("RPO exportDate differs from file name"));
                    }
                }
                "results" => {
                    if results {
                        return Err(de::Error::custom("Duplicate results"));
                    }
                    map.next_value_seed(Records(self.sender))?;
                    results = true;
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        if date != Some(self.date) || !results {
            return Err(de::Error::custom("Missing exportDate or results"));
        }
        Ok(())
    }
}
struct Records<'a>(&'a mpsc::Sender<Value>);
impl<'de> DeserializeSeed<'de> for Records<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_seq(self)
    }
}
impl<'de> Visitor<'de> for Records<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("RPO records")
    }
    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> std::result::Result<(), S::Error> {
        while let Some(value) = seq.next_element::<Value>()? {
            self.0.blocking_send(value).map_err(de::Error::custom)?;
        }
        Ok(())
    }
}
fn stream(file: impl Read, date: Date, sender: mpsc::Sender<Value>) -> Result<()> {
    let mut deserializer =
        serde_json::Deserializer::from_reader(BufReader::new(GzDecoder::new(file)));
    Export {
        date,
        sender: &sender,
    }
    .deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(())
}
/// Reads set-aside records again from their stored payload, so a fixed parser resolves them
/// without waiting for RPO to send them again. Returns whether there were any.
async fn reread(connection: &mut PgConnection) -> Result<bool> {
    let stored: Vec<(sqlx::types::Json<Value>, jiff_sqlx::Date)> = sqlx::query_as(
        "SELECT payload, exported_on FROM sk_registry WHERE parse_error IS NOT NULL AND removed_on IS NULL",
    )
    .fetch_all(&mut *connection)
    .await?;
    if stored.is_empty() {
        return Ok(false);
    }
    let mut by_date: BTreeMap<Date, Vec<Value>> = BTreeMap::new();
    for (payload, date) in stored {
        by_date.entry(date.to_jiff()).or_default().push(payload.0);
    }
    let mut tx = connection.begin().await?;
    for (date, records) in by_date {
        for chunk in records.chunks(1000) {
            write_batch(&mut tx, &mut chunk.to_vec(), date).await?;
        }
    }
    tx.commit().await?;
    Ok(true)
}

/// Writes one file inside the caller's transaction and returns how many records it held.
async fn apply_file(
    connection: &mut PgConnection,
    client: &Client,
    name: &str,
    date: Date,
) -> Result<usize> {
    let file = download(client, &format!("{BUCKET}/{name}")).await?;
    let (sender, mut receiver) = mpsc::channel(128);
    let parser = tokio::task::spawn_blocking(move || stream(file, date, sender));
    let mut count = 0;
    let mut unnamed = 0;
    let result: Result<()> = async {
        let mut batch = Vec::with_capacity(1000);
        while let Some(value) = receiver.recv().await {
            batch.push(value);
            if batch.len() == 1000 {
                unnamed += write_batch(connection, &mut batch, date).await?;
                count += 1000;
            }
        }
        count += batch.len();
        unnamed += write_batch(connection, &mut batch, date).await?;
        Ok(())
    }
    .await;
    drop(receiver);
    let parsed = parser.await?;
    result?;
    parsed?;
    tracing::info!(file = name, records = count, unnamed, "Applied RPO file");
    Ok(count)
}
/// One RPO record as stored: always the whole record, plus lookup columns when it has a
/// current name and IČO.
struct Row {
    payload: Value,
    company: Option<(CompanyDetails, Option<Date>, Option<Date>)>,
    /// Why the record could not be read; it is set aside instead of stopping the sync.
    parse_error: Option<String>,
}

/// Returns how many records had no current name or IČO.
async fn write_batch(
    connection: &mut PgConnection,
    batch: &mut Vec<Value>,
    date: Date,
) -> Result<usize> {
    // Retain the last record for repeated IDs within a batch.
    let mut rows = BTreeMap::new();
    let mut unnamed = 0;
    for payload in batch.drain(..) {
        match common::company_registry::parse_record(payload.clone()) {
            Ok(record) => {
                let id: i64 = record.key.id.parse()?;
                let details = record.details;
                let established = optional_date(&details.established_on)?;
                let terminated = optional_date(&details.terminated_on)?;
                rows.insert(id, Row { payload, company: Some((details, established, terminated)), parse_error: None });
            }
            Err(RecordError::NoCurrentIdentity { id }) => {
                unnamed += 1;
                rows.insert(id, Row { payload, company: None, parse_error: None });
            }
            Err(RecordError::Invalid { id, error }) => {
                tracing::warn!(rpo_id = id, %error, "Set aside unreadable RPO record");
                rows.insert(id, Row { payload, company: None, parse_error: Some(error) });
            }
            // Without an ID the record cannot be stored or identified, which means the format changed.
            Err(RecordError::NoId) => bail!("RPO record without a valid ID"),
        }
    }
    if rows.is_empty() {
        return Ok(unnamed);
    }
    let mut query = QueryBuilder::<Postgres>::new(
        "INSERT INTO sk_registry (rpo_id, ico, name, address, street, postal_code, city, legal_form, established_on, terminated_on, registration_authority, exported_on, removed_on, parse_error, payload) ",
    );
    // Records without a current name or IČO store empty lookup text; their data stays in the payload.
    let empty = CompanyDetails::default();
    query.push_values(&rows, |mut values, (id, row)| {
        let company = row.company.as_ref();
        let details = company.map_or(&empty, |(details, _, _)| details);
        values
            .push_bind(*id)
            .push_bind(company.map(|_| details.registration_number.as_str()))
            .push_bind(company.map(|_| details.name.as_str()))
            .push_bind(&details.address)
            .push_bind(&details.street)
            .push_bind(&details.postal_code)
            .push_bind(&details.city)
            .push_bind(&details.legal_form)
            .push_bind(company.and_then(|(_, established, _)| established.map(|d| d.to_sqlx())))
            .push_bind(company.and_then(|(_, _, terminated)| terminated.map(|d| d.to_sqlx())))
            .push_bind(&details.registration_authority)
            .push_bind(date.to_sqlx())
            .push_bind(None::<jiff_sqlx::Date>)
            .push_bind(row.parse_error.as_deref())
            .push_bind(sqlx::types::Json(&row.payload));
    });
    query.push(" ON CONFLICT (rpo_id) DO UPDATE SET ico = EXCLUDED.ico, name = EXCLUDED.name, address = EXCLUDED.address, street = EXCLUDED.street, postal_code = EXCLUDED.postal_code, city = EXCLUDED.city, legal_form = EXCLUDED.legal_form, established_on = EXCLUDED.established_on, terminated_on = EXCLUDED.terminated_on, registration_authority = EXCLUDED.registration_authority, exported_on = EXCLUDED.exported_on, removed_on = NULL, parse_error = EXCLUDED.parse_error, payload = EXCLUDED.payload");
    query.build().execute(connection).await?;
    Ok(unnamed)
}
fn optional_date(text: &str) -> Result<Option<Date>> {
    if text.is_empty() {
        Ok(None)
    } else {
        Ok(Some(text.parse().context("Invalid RPO date")?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;
    use std::io::Write;
    #[test]
    fn planner_cases() {
        let d = date(2026, 11, 7);
        let next = d.tomorrow().unwrap();
        let later = next.tomorrow().unwrap();
        assert_eq!(
            plan(None, None, &[d], &[d, next]),
            Plan {
                full: Some(d),
                dailies: vec![d, next]
            }
        );
        assert_eq!(
            plan(Some(d), Some(d), &[d], &[next, later]),
            Plan {
                full: None,
                dailies: vec![next, later]
            }
        );
        assert_eq!(plan(Some(d), Some(d), &[d], &[later]).dailies, vec![]);
        assert_eq!(
            plan(Some(d), Some(later), &[next], &[next, later]),
            Plan {
                full: Some(next),
                dailies: vec![next, later]
            }
        );
        assert_eq!(
            plan(None, None, &[], &[d]),
            Plan {
                full: None,
                dailies: vec![]
            }
        );
    }
    #[test]
    fn listing_and_manifest_completeness() {
        let xml = b"<ListBucketResult><Contents><Key>batch-init/init_2026-11-07_001.json.gz</Key></Contents><Contents><Key>unrelated</Key></Contents><IsTruncated>true</IsTruncated><NextContinuationToken>a&amp;b</NextContinuationToken></ListBucketResult>";
        let page = parse_listing(&xml[..]).unwrap();
        assert_eq!(page.keys.len(), 1);
        assert_eq!(page.next.as_deref(), Some("a&b"));
        let d = date(2026, 11, 7);
        let mut keys: BTreeSet<_> = page.keys.into_iter().collect();
        assert!(complete_parts(d, "init_2026-11-07_001.json.gz", &keys).is_none());
        keys.insert("batch-init/init_2026-11-07_list.txt".into());
        assert!(
            complete_parts(
                d,
                "init_2026-11-07_001.json.gz\ninit_2026-11-07_002.json.gz",
                &keys
            )
            .is_none()
        );
        assert_eq!(
            complete_parts(d, "init_2026-11-07_001.json.gz", &keys)
                .unwrap()
                .len(),
            1
        );
        assert!(key("batch-daily/actual_2026-11-07.json.gz").is_some());
        assert!(key("batch-init/init_2026-11-07_1.json.gz").is_none());
    }
    #[test]
    fn listing_reads_only_object_keys_and_ignores_a_final_token() {
        let xml = br#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <Key>batch-init/init_2026-11-07_list.txt</Key>
            <Contents><Key>batch-daily&#47;actual_2026-11-07.json.gz</Key></Contents>
            <Contents><Key>batch-daily/actual_2026-11-08.json.gz</Key></Contents>
            <IsTruncated>false</IsTruncated>
            <NextContinuationToken>unused</NextContinuationToken>
        </ListBucketResult>"#;
        let page = parse_listing(&xml[..]).unwrap();
        assert_eq!(
            page.keys,
            ["batch-daily/actual_2026-11-07.json.gz", "batch-daily/actual_2026-11-08.json.gz"]
        );
        assert_eq!(page.next, None);

        for xml in [
            "<ListBucketResult/>",
            "<ListBucketResult><IsTruncated>1</IsTruncated></ListBucketResult>",
        ] {
            let empty = parse_listing(xml.as_bytes()).unwrap();
            assert!(empty.keys.is_empty());
            assert_eq!(empty.next, None);
        }
    }
    #[test]
    fn truncated_listing_requires_a_nonempty_token() {
        for token in ["", "<NextContinuationToken/>"] {
            let xml = format!(
                "<ListBucketResult><IsTruncated> true </IsTruncated>{token}</ListBucketResult>"
            );
            let error = parse_listing(xml.as_bytes()).err().unwrap();
            assert_eq!(error.to_string(), "Truncated S3 listing has no continuation token");
        }
    }
    fn gzip(text: &str) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(text.as_bytes()).unwrap();
        encoder.finish().unwrap()
    }
    #[tokio::test]
    async fn stream_order_and_date_validation() {
        for (export, valid) in [("2026-11-07", true), ("2026-11-08", false)] {
            let bytes = gzip(&format!(
                r#"{{"results":[{{"id":2}},{{"id":1}}],"exportDate":"{export}"}}"#
            ));
            let (sender, mut receiver) = mpsc::channel(1);
            let task =
                tokio::task::spawn_blocking(move || stream(&bytes[..], date(2026, 11, 7), sender));
            let mut ids = Vec::new();
            while let Some(value) = receiver.recv().await {
                ids.push(value["id"].as_i64().unwrap());
            }
            assert_eq!(ids, vec![2, 1]);
            assert_eq!(task.await.unwrap().is_ok(), valid);
        }
    }
}
