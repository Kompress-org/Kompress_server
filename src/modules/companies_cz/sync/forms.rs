use super::{ARES, json};
use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde::Deserialize;
use sqlx::{Connection, PgConnection};

#[derive(Deserialize)]
struct Response {
    ciselniky: Vec<CodeList>,
}
#[derive(Deserialize)]
struct CodeList {
    #[serde(rename = "polozkyCiselniku")]
    items: Vec<Item>,
}
#[derive(Deserialize)]
struct Item {
    kod: String,
    nazev: Vec<Name>,
    /// A code can be listed once per validity period; the latest period holds the current name.
    #[serde(rename = "platnostOd")]
    valid_from: String,
}
#[derive(Deserialize)]
struct Name {
    #[serde(rename = "kodJazyka")]
    language: String,
    nazev: String,
}

pub(super) async fn sync(connection: &mut PgConnection, client: &Client) -> Result<()> {
    let response: Response = json(
        client
            .post(format!("{ARES}/ciselniky-nazevniky/vyhledat"))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({"zdrojCiselniku":"res", "kodCiselniku":"PravniForma"})
                    .to_string(),
            ),
    )
    .await?;
    let mut rows = std::collections::BTreeMap::<String, (jiff::civil::Date, String)>::new();
    for item in response.ciselniky.into_iter().flat_map(|list| list.items) {
        let valid_from: jiff::civil::Date = item
            .valid_from
            .parse()
            .with_context(|| format!("Invalid validity of legal form {}", item.kod))?;
        let name = item
            .nazev
            .into_iter()
            .find(|name| name.language == "cs")
            .context("Legal form has no Czech name")?
            .nazev;
        if rows.get(&item.kod).is_none_or(|(from, _)| *from < valid_from) {
            rows.insert(item.kod, (valid_from, name));
        }
    }
    if rows.is_empty() {
        bail!("ARES legal forms list is empty");
    }
    let mut tx = connection.begin().await?;
    sqlx::query("DELETE FROM cz_legal_forms")
        .execute(&mut *tx)
        .await?;
    for (code, (_, name)) in &rows {
        sqlx::query("INSERT INTO cz_legal_forms (code, name) VALUES ($1, $2)")
            .bind(code)
            .bind(name)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("INSERT INTO cz_sync (feed, records, succeeded_at, error) VALUES ('legal_forms', $1, now(), '') ON CONFLICT (feed) DO UPDATE SET records = EXCLUDED.records, succeeded_at = now(), error = ''")
        .bind(i64::try_from(rows.len())?).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}
