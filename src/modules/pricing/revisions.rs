use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::model::{PriceListRevision, Publication, Validity};
use super::snapshot::RevisionSnapshot;
use super::source::{PriceSource, read_date};

#[derive(Clone, Debug)]
pub(super) struct PublishedRevision {
    pub id: i64,
    pub list_name: String,
    pub fingerprint: String,
    pub prices: PriceListRevision,
}

pub(super) async fn publish(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    list_id: i64,
    actor: Uuid,
) -> Result<PublishedRevision, Status> {
    let row = sqlx::query(
        "SELECT name, source_id, publication, valid_from, valid_until
         FROM price_lists WHERE schema_id = $1 AND id = $2 AND deleted = FALSE FOR UPDATE",
    )
    .bind(schema_id)
    .bind(list_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-40d2937e2fca"))?;
    let publication: String = row.try_get("publication").map_err(crate::error::internal)?;
    let list_name: String = row.try_get("name").map_err(crate::error::internal)?;
    if Publication::parse(&publication)? != Publication::Published {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-604dcfc5ca93",
        ));
    }
    let source = PriceSource::load(
        &mut **tx,
        schema_id,
        row.try_get("source_id").map_err(crate::error::internal)?,
    )
    .await?;
    let previous = sqlx::query_scalar::<_, i64>(
        "SELECT COALESCE(MAX(revision), 0) FROM pricing_list_revisions WHERE schema_id = $1 AND list_id = $2",
    )
    .bind(schema_id)
    .bind(list_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let revision = previous
        .checked_add(1)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-38f07c3d93de"))?;
    let prices = PriceListRevision {
        list_id,
        revision,
        publication: Publication::Published,
        currency: source.currency()?.to_owned(),
        validity: Validity {
            from: read_date(&row, "valid_from")?,
            until: read_date(&row, "valid_until")?,
        },
        entries: source.entries(&mut **tx, list_id).await?,
    };
    if prices.entries.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-34c369b7e720",
        ));
    }
    let (snapshot, fingerprint) = RevisionSnapshot::capture(&prices)?.encode()?;
    let id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO pricing_list_revisions
             (schema_id, list_id, revision, valid_from, valid_until, currency, snapshot, fingerprint, published_by, list_name)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING id",
    )
    .bind(schema_id)
    .bind(list_id)
    .bind(revision)
    .bind(prices.validity.from.map(|date| date.to_sqlx()))
    .bind(prices.validity.until.map(|date| date.to_sqlx()))
    .bind(&prices.currency)
    .bind(snapshot)
    .bind(&fingerprint)
    .bind(actor)
    .bind(&list_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(PublishedRevision {
        id,
        list_name,
        fingerprint,
        prices,
    })
}

pub(super) async fn effective(
    connection: &mut PgConnection,
    schema_id: i64,
    list_id: i64,
    date: Date,
) -> Result<Option<PublishedRevision>, Status> {
    let row = sqlx::query(
        "SELECT revision.id, revision.revision, revision.list_name, revision.currency, revision.snapshot, revision.fingerprint
         FROM pricing_list_revisions revision
         JOIN price_lists list ON list.id = revision.list_id AND list.schema_id = revision.schema_id
         WHERE revision.schema_id = $1 AND revision.list_id = $2 AND list.deleted = FALSE
           AND revision.withdrawn_at IS NULL
           AND (revision.valid_from IS NULL OR revision.valid_from <= $3)
           AND (revision.valid_until IS NULL OR revision.valid_until >= $3)
         ORDER BY revision.revision DESC LIMIT 1",
    )
    .bind(schema_id)
    .bind(list_id)
    .bind(date.to_sqlx())
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?;
    row.map(|row| {
        let fingerprint: String = row.try_get("fingerprint").map_err(crate::error::internal)?;
        let snapshot = RevisionSnapshot::decode(
            row.try_get("snapshot").map_err(crate::error::internal)?,
            &fingerprint,
        )?;
        let prices = snapshot.restore()?;
        let revision: i64 = row.try_get("revision").map_err(crate::error::internal)?;
        let currency: String = row.try_get("currency").map_err(crate::error::internal)?;
        if prices.list_id != list_id
            || prices.revision != revision
            || prices.currency != currency
            || !prices.validity.contains(date)
        {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-45edc40ca99a",
            ));
        }
        Ok(PublishedRevision {
            id: row.try_get("id").map_err(crate::error::internal)?,
            list_name: row.try_get("list_name").map_err(crate::error::internal)?,
            fingerprint,
            prices,
        })
    })
    .transpose()
}

pub(super) async fn withdraw(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    list_id: i64,
) -> Result<(), Status> {
    sqlx::query(
        "UPDATE pricing_list_revisions SET withdrawn_at = now()
         WHERE schema_id = $1 AND list_id = $2 AND withdrawn_at IS NULL",
    )
    .bind(schema_id)
    .bind(list_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}
