use super::{Feed, SyncStep, progress, response_file};
use anyhow::{Context, Result, anyhow, bail};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use quick_xml::{Reader, events::Event};
use serde_json::{Map, Value};
use reqwest::{
    Client, StatusCode,
    header::{ETAG, IF_NONE_MATCH},
};
use sqlx::{Connection, PgConnection, PgPool, Postgres, QueryBuilder};
use tokio::sync::mpsc;
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{BufRead, BufReader},
};

struct Publication {
    date: Date,
    rows: BTreeMap<String, String>,
    items: usize,
    invalid: usize,
    ambiguous: usize,
}
struct TaxList {
    url: &'static str,
    /// The item field holding the number.
    element: &'static str,
    items: &'static str,
    table: &'static str,
    column: &'static str,
}
impl Feed {
    fn tax_list(self) -> Result<TaxList> {
        Ok(match self {
            Self::Vat => TaxList {
                url: "https://report.financnasprava.sk/ds_dphs.zip",
                element: "IC_DPH",
                items: "sk_vat_items",
                table: "sk_vat",
                column: "vat_id",
            },
            Self::Tax => TaxList {
                url: "https://report.financnasprava.sk/ds_dsrdp.zip",
                element: "DIC",
                items: "sk_tax_items",
                table: "sk_tax",
                column: "tax_id",
            },
            Self::Rpo => bail!("RPO is not a tax feed"),
        })
    }
}
const BATCH: usize = 5000;
pub(super) async fn sync(pool: &PgPool, connection: &mut PgConnection, client: &Client, feed: Feed) -> Result<()> {
    progress(pool, feed, SyncStep::TaxList, 0, 0).await;
    let list = feed.tax_list()?;
    let version: Option<String> =
        sqlx::query_scalar("SELECT source_version FROM sk_sync WHERE feed = $1")
            .bind(feed.as_str())
            .fetch_optional(&mut *connection)
            .await?;
    let mut request = client.get(list.url);
    if let Some(version) = version.filter(|v| !v.is_empty()) {
        request = request.header(IF_NONE_MATCH, version);
    }
    let response = request.send().await?;
    if response.status() == StatusCode::NOT_MODIFIED {
        return Ok(());
    }
    if response.status() != StatusCode::OK {
        bail!("Unexpected tax publication status: {}", response.status());
    }
    let version = response
        .headers()
        .get(ETAG)
        .map(|v| v.to_str().map(str::to_owned))
        .transpose()?
        .unwrap_or_default();
    let file = response_file(response).await?;
    // The whole publication is replaced in one transaction; items stream in while parsing.
    let mut tx = connection.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {}", list.items)))
        .execute(&mut *tx)
        .await?;
    let (sender, mut receiver) = mpsc::channel::<Vec<Value>>(4);
    let parser = tokio::task::spawn_blocking(move || parse_zip(file, feed, sender));
    let written: Result<()> = async {
        let mut done = 0i32;
        while let Some(batch) = receiver.recv().await {
            let mut query = QueryBuilder::<Postgres>::new(format!("INSERT INTO {} (item) ", list.items));
            query.push_values(&batch, |mut row, item| {
                row.push_bind(sqlx::types::Json(item));
            });
            query.build().execute(&mut *tx).await?;
            done = done.checked_add(i32::try_from(batch.len())?).context("Tax progress overflow")?;
            progress(pool, feed, SyncStep::TaxList, done, 0).await;
        }
        Ok(())
    }
    .await;
    drop(receiver);
    let parsed = parser.await?;
    written?;
    let publication = parsed?;
    if publication.rows.is_empty() {
        bail!("Tax publication contains zero valid rows");
    }
    sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {}", list.table)))
        .execute(&mut *tx)
        .await?;
    let rows: Vec<_> = publication.rows.iter().collect();
    for batch in rows.chunks(BATCH) {
        let mut query = QueryBuilder::<Postgres>::new(format!(
            "INSERT INTO {} (ico, {}) ",
            list.table, list.column
        ));
        query.push_values(batch, |mut row, (ico, id)| {
            row.push_bind(*ico).push_bind(*id);
        });
        query.build().execute(&mut *tx).await?;
    }
    sqlx::query("INSERT INTO sk_sync (feed, applied_through, source_version, records, lookup_rows, invalid, ambiguous, succeeded_at, error)
        VALUES ($1, $2, $3, $4, $5, $6, $7, now(), '')
        ON CONFLICT (feed) DO UPDATE SET applied_through = EXCLUDED.applied_through, source_version = EXCLUDED.source_version,
            records = EXCLUDED.records, lookup_rows = EXCLUDED.lookup_rows, invalid = EXCLUDED.invalid,
            ambiguous = EXCLUDED.ambiguous, succeeded_at = now(), error = ''")
        .bind(feed.as_str()).bind(publication.date.to_sqlx()).bind(version)
        .bind(i64::try_from(publication.items)?).bind(i64::try_from(rows.len())?)
        .bind(i64::try_from(publication.invalid)?).bind(i64::try_from(publication.ambiguous)?)
        .execute(&mut *tx).await?;
    tx.commit().await?;
    tracing::info!(feed = feed.as_str(), items = publication.items, rows = publication.rows.len(), invalid = publication.invalid, ambiguous = publication.ambiguous, url = list.url, "Applied tax publication");
    Ok(())
}
fn parse_zip(file: File, feed: Feed, sender: mpsc::Sender<Vec<Value>>) -> Result<Publication> {
    let mut archive = zip::ZipArchive::new(file)?;
    let mut names = archive
        .file_names()
        .map(|name| name.map(Cow::into_owned))
        .collect::<Result<Vec<_>, _>>()?;
    names.retain(|name| name.to_ascii_lowercase().ends_with(".xml"));
    if names.len() != 1 {
        bail!("Expected exactly one XML file in tax archive");
    }
    let mut batch = Vec::with_capacity(BATCH);
    let publication = parse_xml(BufReader::new(archive.by_name(&names[0])?), feed, |item| {
        batch.push(item);
        if batch.len() == BATCH {
            sender
                .blocking_send(std::mem::take(&mut batch))
                .map_err(|_| anyhow!("Tax item writer stopped"))?;
        }
        Ok(())
    })?;
    if !batch.is_empty() {
        sender
            .blocking_send(batch)
            .map_err(|_| anyhow!("Tax item writer stopped"))?;
    }
    Ok(publication)
}
fn digits(text: &str, length: usize) -> bool {
    text.len() == length && text.bytes().all(|b| b.is_ascii_digit())
}
/// Reads the list, handing every item to `emit` with all its fields, and chooses the lookup:
/// valid IČO and number, and only IČOs listed with a single number.
fn parse_xml(
    reader: impl BufRead,
    feed: Feed,
    mut emit: impl FnMut(Value) -> Result<()>,
) -> Result<Publication> {
    let element = feed.tax_list()?.element;
    let mut reader = Reader::from_reader(reader);
    reader.config_mut().trim_text(true);
    let mut buffer = Vec::new();
    let mut text = String::new();
    // Depth of the open ITEM element and the fields read so far.
    let mut item: Option<(usize, Map<String, Value>)> = None;
    let mut rows = BTreeMap::new();
    let mut ambiguous = HashSet::new();
    let mut items = 0;
    let mut invalid = 0;
    let mut date = None;
    let mut depth = 0usize;
    let mut root_seen = false;
    let field = |fields: &mut Map<String, Value>, name: &str, value: String| -> Result<()> {
        if fields.insert(name.to_owned(), Value::String(value)).is_some() {
            bail!("Tax item repeats field {name}");
        }
        Ok(())
    };
    loop {
        match reader.read_event_into(&mut buffer)? {
            Event::Start(e) => {
                if depth == 0 {
                    if root_seen {
                        bail!("Multiple tax XML roots");
                    }
                    root_seen = true;
                }
                depth += 1;
                text.clear();
                match &item {
                    Some((item_depth, _)) if depth > item_depth + 1 => {
                        bail!("Unexpected nested element in tax item")
                    }
                    Some(_) => {}
                    None if e.local_name().as_ref() == "ITEM" => item = Some((depth, Map::new())),
                    None => {}
                }
            }
            Event::Empty(e) => {
                if let Some((_, fields)) = &mut item {
                    field(fields, e.local_name().as_ref(), String::new())?;
                }
            }
            Event::Text(e) => text.push_str(&e.xml11_content()),
            Event::GeneralRef(e) => {
                let escaped = format!("&{};", &*e);
                text.push_str(&quick_xml::escape::unescape(&escaped)?);
            }
            Event::CData(e) => text.push_str(&e),
            Event::End(e) => {
                let name = e.local_name();
                match item.take() {
                    Some((item_depth, fields)) if depth == item_depth => {
                        items += 1;
                        let value = |key: &str| fields.get(key).and_then(Value::as_str).unwrap_or("").to_owned();
                        let (ico, id) = (value("ICO"), value(element));
                        let valid_id = if matches!(feed, Feed::Vat) {
                            id.strip_prefix("SK").is_some_and(|s| digits(s, 10))
                        } else {
                            digits(&id, 10)
                        };
                        if !digits(&ico, 8) || !valid_id {
                            invalid += 1;
                        } else if !ambiguous.contains(&ico) {
                            if rows.get(&ico).is_some_and(|previous| previous != &id) {
                                rows.remove(&ico);
                                ambiguous.insert(ico);
                            } else {
                                rows.insert(ico, id);
                            }
                        }
                        emit(Value::Object(fields))?;
                    }
                    Some((item_depth, mut fields)) => {
                        field(&mut fields, name.as_ref(), text.trim().to_owned())?;
                        item = Some((item_depth, fields));
                    }
                    None if name.as_ref() == "DatumAktualizacieZoznamu" => {
                        date = Some(Date::strptime("%d%m%Y", text.trim())?);
                    }
                    None => {}
                }
                depth = depth.checked_sub(1).context("Unexpected XML closing tag")?;
                text.clear();
            }
            Event::Eof => {
                if depth != 0 || !root_seen {
                    bail!("Incomplete tax XML publication");
                }
                break;
            }
            _ => {}
        }
        buffer.clear();
    }
    Ok(Publication {
        date: date.context("Missing tax list date")?,
        rows,
        items,
        invalid,
        ambiguous: ambiguous.len(),
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn tax_xml_validation_and_duplicates() {
        let xml = "<Root><DatumAktualizacieZoznamu>10112026</DatumAktualizacieZoznamu><DS><ITEM><ICO>00123456</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>00123456</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>12345678</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>12345678</ICO><DIC>1020000136</DIC></ITEM><ITEM><ICO>12345678</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>123</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>99999999</ICO><DIC>bad</DIC></ITEM></DS></Root>";
        let mut items = Vec::new();
        let result = parse_xml(xml.as_bytes(), Feed::Tax, |item| Ok(items.push(item))).unwrap();
        // Every item is kept, including invalid and conflicting ones.
        assert_eq!(items.len(), 7);
        assert_eq!(result.items, 7);
        assert_eq!(items[5], serde_json::json!({"ICO": "123", "DIC": "1020000135"}));
        assert_eq!(result.date, jiff::civil::date(2026, 11, 10));
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows["00123456"], "1020000135");
        assert_eq!(result.invalid, 2);
        assert_eq!(result.ambiguous, 1);
    }
    #[test]
    fn tax_items_keep_references_cdata_and_empty_fields() {
        let xml = |name: &[u8]| {
            let before: &[u8] = b"<Root><DatumAktualizacieZoznamu>10112026</DatumAktualizacieZoznamu><ITEM><ICO>00123456</ICO><DIC>1020000135</DIC><NAZOV>";
            [before, name, b"</NAZOV><OBEC/></ITEM></Root>"].concat()
        };
        let mut items = Vec::new();
        parse_xml(&xml(b"&#381;ilina<![CDATA[<s.r.o.>]]>")[..], Feed::Tax, |item| Ok(items.push(item))).unwrap();
        assert_eq!(
            items,
            [serde_json::json!({"ICO": "00123456", "DIC": "1020000135", "NAZOV": "Žilina<s.r.o.>", "OBEC": ""})]
        );
        assert!(parse_xml(&xml(b"\xffilina")[..], Feed::Tax, |_| Ok(())).is_err());
    }
    #[test]
    fn vat_requires_sk_and_ten_digits() {
        let xml = "<Root><DatumAktualizacieZoznamu>10112026</DatumAktualizacieZoznamu><ITEM><ICO>36151475</ICO><IC_DPH>SK1020000135</IC_DPH></ITEM><ITEM><ICO>12345678</ICO><IC_DPH>1020000135</IC_DPH></ITEM></Root>";
        let result = parse_xml(xml.as_bytes(), Feed::Vat, |_| Ok(())).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.invalid, 1);
    }
    #[test]
    fn tax_archive_holds_exactly_one_xml_file() {
        const XML: &str = "<Root><DatumAktualizacieZoznamu>10112026</DatumAktualizacieZoznamu><ITEM><ICO>00123456</ICO><DIC>1020000135</DIC></ITEM></Root>";
        let read = |names: &[&str]| {
            let mut archive = zip::ZipWriter::new(tempfile::tempfile().unwrap());
            for name in names {
                archive.start_file(*name, zip::write::SimpleFileOptions::default()).unwrap();
                archive.write_all(XML.as_bytes()).unwrap();
            }
            let (sender, mut items) = mpsc::channel(1);
            parse_zip(archive.finish().unwrap(), Feed::Tax, sender).map(|publication| (publication, items.try_recv()))
        };
        let (publication, items) = read(&["citaj.txt", "DS_DSRDP.XML"]).unwrap();
        assert_eq!(publication.rows["00123456"], "1020000135");
        assert_eq!(items.unwrap().len(), 1);
        assert!(read(&["citaj.txt"]).is_err());
        assert!(read(&["a.xml", "b.xml"]).is_err());
    }
}
