use super::{
    ARES, Feed, SyncStep,
    file::{Company, counts, upsert},
    json, progress,
};
use anyhow::{Result, anyhow, bail};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use sqlx::{Connection, PgConnection, PgPool};
use std::time::Duration;

#[derive(Clone, Debug, Deserialize)]
struct Batch {
    #[serde(rename = "cisloDavky")]
    number: i32,
    #[serde(rename = "datumUvolneniDavky", deserialize_with = "batch_date")]
    date: Date,
}
fn batch_date<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Date, D::Error> {
    String::deserialize(deserializer)?
        .parse()
        .map_err(serde::de::Error::custom)
}
#[derive(Deserialize)]
struct BatchList {
    #[serde(rename = "notifikacniDavky")]
    batches: Vec<Batch>,
}
#[derive(Deserialize)]
struct BatchDetails {
    #[serde(rename = "seznamNotifikaci")]
    changes: Vec<Change>,
}
#[derive(Deserialize)]
struct Change {
    #[serde(rename = "typZmeny")]
    kind: ChangeType,
    #[serde(rename = "icoId")]
    ico: String,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
enum ChangeType {
    #[serde(rename = "INS")]
    Insert,
    #[serde(rename = "UPD")]
    Update,
    #[serde(rename = "DEL")]
    Delete,
}
fn plan(mut batches: Vec<Batch>, file_date: Date, last: Option<i32>) -> Result<Vec<Batch>> {
    batches.sort_by_key(|batch| batch.number);
    if let Some(last) = last {
        if batches
            .first()
            .is_some_and(|batch| i64::from(batch.number) > i64::from(last) + 1)
        {
            bail!("Missed ARES change batches; waiting for the next ČSÚ file");
        }
        batches.retain(|batch| batch.number > last);
    } else {
        // ARES keeps about a month of batches; one released on or before the file date proves
        // nothing between the file and the oldest listed batch was lost.
        if batches.first().is_some_and(|batch| batch.date > file_date) {
            bail!("Missed ARES change batches; waiting for the next ČSÚ file");
        }
        batches.retain(|batch| batch.date >= file_date);
    }
    Ok(batches)
}

pub(super) async fn sync(
    pool: &PgPool,
    connection: &mut PgConnection,
    client: &Client,
) -> Result<()> {
    let file_date: Option<jiff_sqlx::Date> =
        sqlx::query_scalar("SELECT applied_through FROM cz_sync WHERE feed = 'file'")
            .fetch_optional(&mut *connection)
            .await?
            .flatten();
    let Some(file_date) = file_date else {
        return Ok(());
    };
    let last: Option<i32> =
        sqlx::query_scalar("SELECT last_batch FROM cz_sync WHERE feed = 'changes'")
            .fetch_optional(&mut *connection)
            .await?
            .flatten();
    let list: BatchList = json(
        client
            .post(format!("{ARES}/ekonomicke-subjekty-notifikace/vyhledat"))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::json!({"datovyZdroj":"res"}).to_string()),
    )
    .await?;
    let batches = plan(list.batches, file_date.to_jiff(), last)?;
    let total = i32::try_from(batches.len())?;
    progress(pool, Feed::Changes, SyncStep::CzChanges, 0, total).await;
    for (index, batch) in batches.into_iter().enumerate() {
        let details: BatchDetails = json(client.get(format!(
            "{ARES}/ekonomicke-subjekty-notifikace/datovy-zdroj/res/cislo-davky/{}",
            batch.number
        )))
        .await?;
        // Fetch before opening a transaction; a failed request leaves the whole batch unapplied.
        let mut changes = Vec::new();
        for (item, change) in details.changes.into_iter().enumerate() {
            if item % 100 == 0 {
                progress(
                    pool,
                    Feed::Changes,
                    SyncStep::CzChanges,
                    i32::try_from(index)?,
                    total,
                )
                .await;
            }
            if change.ico.len() != 8 || !change.ico.bytes().all(|b| b.is_ascii_digit()) {
                bail!("Invalid ARES ICO: {}", change.ico);
            }
            let company = if change.kind == ChangeType::Delete {
                None
            } else {
                let response = client
                    .get(format!("{ARES}/ekonomicke-subjekty/{}", change.ico))
                    .send()
                    .await?;
                // Space all company requests, including 404 responses, by at least 250 ms.
                tokio::time::sleep(Duration::from_millis(250)).await;
                if response.status() == StatusCode::NOT_FOUND {
                    None
                } else {
                    let payload: serde_json::Value =
                        serde_json::from_slice(&response.error_for_status()?.bytes().await?)?;
                    let record =
                        common::company_registry::parse_ares(payload).map_err(|e| anyhow!(e))?;
                    if record.key.id != change.ico {
                        bail!("ARES returned a different ICO for {}", change.ico);
                    }
                    let d = record.details;
                    let date = |text: &str| -> Result<Option<Date>> {
                        if text.is_empty() {
                            Ok(None)
                        } else {
                            Ok(Some(text.parse()?))
                        }
                    };
                    let legal_form = record
                        .payload
                        .get("pravniForma")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    Some(Company {
                        ico: change.ico.clone(),
                        name: d.name,
                        legal_form,
                        address: d.address,
                        street: d.street,
                        postal_code: d.postal_code,
                        city: d.city,
                        established: date(&d.established_on)?,
                        terminated: date(&d.terminated_on)?,
                        payload: record.payload,
                        updated: batch.date,
                    })
                }
            };
            changes.push((change.ico, company));
        }
        let mut tx = connection.begin().await?;
        for (ico, company) in changes {
            if let Some(company) = company {
                upsert(&[company], &mut tx).await?;
            } else {
                sqlx::query("UPDATE cz_registry SET removed_on = $2 WHERE ico = $1")
                    .bind(ico)
                    .bind(batch.date.to_sqlx())
                    .execute(&mut *tx)
                    .await?;
            }
        }
        sqlx::query("INSERT INTO cz_sync (feed, last_batch, applied_through) VALUES ('changes', $1, $2)
            ON CONFLICT (feed) DO UPDATE SET last_batch = EXCLUDED.last_batch, applied_through = EXCLUDED.applied_through")
            .bind(batch.number).bind(batch.date.to_sqlx()).execute(&mut *tx).await?;
        counts(&mut tx).await?;
        tx.commit().await?;
        progress(
            pool,
            Feed::Changes,
            SyncStep::CzChanges,
            i32::try_from(index + 1)?,
            total,
        )
        .await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn batch_planning() {
        let date = jiff::civil::date(2026, 10, 16);
        let batches = || {
            vec![
                Batch { number: 1201, date },
                Batch {
                    number: 1200,
                    date: date.checked_sub(jiff::Span::new().days(1)).unwrap(),
                },
            ]
        };
        assert_eq!(
            plan(batches(), date, None)
                .unwrap()
                .iter()
                .map(|b| b.number)
                .collect::<Vec<_>>(),
            [1201]
        );
        assert_eq!(
            plan(batches(), date, Some(1200))
                .unwrap()
                .iter()
                .map(|b| b.number)
                .collect::<Vec<_>>(),
            [1201]
        );
        assert!(
            plan(batches(), date, Some(1198))
                .unwrap_err()
                .to_string()
                .contains("Missed ARES")
        );
        assert!(plan(batches(), date, Some(1201)).unwrap().is_empty());
        // The oldest listed batch is newer than the file: changes in between are gone.
        let older_file = date.checked_sub(jiff::Span::new().days(5)).unwrap();
        assert!(plan(batches(), older_file, None).unwrap_err().to_string().contains("Missed ARES"));
    }
    #[test]
    fn change_types() {
        for (text, kind) in [
            ("INS", ChangeType::Insert),
            ("UPD", ChangeType::Update),
            ("DEL", ChangeType::Delete),
        ] {
            assert_eq!(
                serde_json::from_value::<ChangeType>(text.into()).unwrap(),
                kind
            );
        }
        assert!(serde_json::from_value::<ChangeType>("OTHER".into()).is_err());
    }
}
