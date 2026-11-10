use super::{Feed, response_file};
use anyhow::{Context, Result, bail};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use quick_xml::{Reader, events::Event};
use reqwest::{
    Client, StatusCode,
    header::{ETAG, IF_NONE_MATCH},
};
use sqlx::{Connection, PgConnection, Postgres, QueryBuilder};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{BufRead, BufReader},
};

struct Publication {
    date: Date,
    rows: BTreeMap<String, String>,
    invalid: usize,
    ambiguous: usize,
}
impl Feed {
    fn tax_source(self) -> Result<(&'static str, &'static str, &'static str, &'static str)> {
        Ok(match self {
            Self::Vat => (
                "https://report.financnasprava.sk/ds_dphs.zip",
                "IC_DPH",
                "sk_vat",
                "vat_id",
            ),
            Self::Tax => (
                "https://report.financnasprava.sk/ds_dsrdp.zip",
                "DIC",
                "sk_tax",
                "tax_id",
            ),
            Self::Rpo => bail!("RPO is not a tax feed"),
        })
    }
}
pub(super) async fn sync(connection: &mut PgConnection, client: &Client, feed: Feed) -> Result<()> {
    let (url, _element, table, column) = feed.tax_source()?;
    let version: Option<String> =
        sqlx::query_scalar("SELECT source_version FROM sk_sync WHERE feed = $1")
            .bind(feed.as_str())
            .fetch_optional(&mut *connection)
            .await?;
    let mut request = client.get(url);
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
    let publication = tokio::task::spawn_blocking(move || parse_zip(file, feed)).await??;
    if publication.rows.is_empty() {
        bail!("Tax publication contains zero valid rows");
    }
    let mut tx = connection.begin().await?;
    let delete = match feed {
        Feed::Vat => "DELETE FROM sk_vat",
        Feed::Tax => "DELETE FROM sk_tax",
        Feed::Rpo => bail!("RPO is not a tax feed"),
    };
    sqlx::query(delete).execute(&mut *tx).await?;
    let rows: Vec<_> = publication.rows.iter().collect();
    for batch in rows.chunks(5000) {
        let mut query =
            QueryBuilder::<Postgres>::new(format!("INSERT INTO {table} (ico, {column}) "));
        query.push_values(batch, |mut row, (ico, id)| {
            row.push_bind(*ico).push_bind(*id);
        });
        query.build().execute(&mut *tx).await?;
    }
    sqlx::query("INSERT INTO sk_sync (feed, applied_through, source_version, succeeded_at, error) VALUES ($1, $2, $3, now(), '') ON CONFLICT (feed) DO UPDATE SET applied_through = EXCLUDED.applied_through, source_version = EXCLUDED.source_version, succeeded_at = now(), error = ''")
        .bind(feed.as_str()).bind(publication.date.to_sqlx()).bind(version).execute(&mut *tx).await?;
    tx.commit().await?;
    tracing::info!(feed = feed.as_str(), rows = publication.rows.len(), invalid = publication.invalid, ambiguous = publication.ambiguous, %url, "Applied tax publication");
    Ok(())
}
fn parse_zip(file: File, feed: Feed) -> Result<Publication> {
    let mut archive = zip::ZipArchive::new(file)?;
    let names: Vec<_> = archive
        .file_names()
        .filter(|name| name.to_ascii_lowercase().ends_with(".xml"))
        .map(str::to_owned)
        .collect();
    if names.len() != 1 {
        bail!("Expected exactly one XML file in tax archive");
    }
    parse_xml(BufReader::new(archive.by_name(&names[0])?), feed)
}
fn digits(text: &str, length: usize) -> bool {
    text.len() == length && text.bytes().all(|b| b.is_ascii_digit())
}
fn parse_xml(reader: impl BufRead, feed: Feed) -> Result<Publication> {
    let (_, element, _, _) = feed.tax_source()?;
    let mut reader = Reader::from_reader(reader);
    reader.config_mut().trim_text(true);
    let mut buffer = Vec::new();
    let mut text = String::new();
    let mut in_item = false;
    let (mut ico, mut id) = (String::new(), String::new());
    let mut rows = BTreeMap::new();
    let mut ambiguous = HashSet::new();
    let mut invalid = 0;
    let mut date = None;
    let mut depth = 0usize;
    let mut root_seen = false;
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
                let field = e.local_name().as_ref().to_vec();
                text.clear();
                if field == b"ITEM" {
                    in_item = true;
                    ico.clear();
                    id.clear();
                }
            }
            Event::Text(e) => text.push_str(&e.xml_content()?),
            Event::CData(e) => text.push_str(&e.decode()?),
            Event::End(e) => {
                depth = depth.checked_sub(1).context("Unexpected XML closing tag")?;
                let name = e.local_name();
                if name.as_ref() == b"DatumAktualizacieZoznamu" {
                    date = Some(Date::strptime("%d%m%Y", text.trim())?);
                }
                if in_item && name.as_ref() == b"ICO" {
                    ico = text.trim().to_owned();
                }
                if in_item && name.as_ref() == element.as_bytes() {
                    id = text.trim().to_owned();
                }
                if name.as_ref() == b"ITEM" {
                    in_item = false;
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
                            ambiguous.insert(ico.clone());
                        } else {
                            rows.insert(ico.clone(), id.clone());
                        }
                    }
                }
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
        invalid,
        ambiguous: ambiguous.len(),
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tax_xml_validation_and_duplicates() {
        let xml = "<Root><DatumAktualizacieZoznamu>10112026</DatumAktualizacieZoznamu><DS><ITEM><ICO>00123456</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>00123456</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>12345678</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>12345678</ICO><DIC>1020000136</DIC></ITEM><ITEM><ICO>12345678</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>123</ICO><DIC>1020000135</DIC></ITEM><ITEM><ICO>99999999</ICO><DIC>bad</DIC></ITEM></DS></Root>";
        let result = parse_xml(xml.as_bytes(), Feed::Tax).unwrap();
        assert_eq!(result.date, jiff::civil::date(2026, 11, 10));
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows["00123456"], "1020000135");
        assert_eq!(result.invalid, 2);
        assert_eq!(result.ambiguous, 1);
    }
    #[test]
    fn vat_requires_sk_and_ten_digits() {
        let xml = "<Root><DatumAktualizacieZoznamu>10112026</DatumAktualizacieZoznamu><ITEM><ICO>36151475</ICO><IC_DPH>SK1020000135</IC_DPH></ITEM><ITEM><ICO>12345678</ICO><IC_DPH>1020000135</IC_DPH></ITEM></Root>";
        let result = parse_xml(xml.as_bytes(), Feed::Vat).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.invalid, 1);
    }
}
