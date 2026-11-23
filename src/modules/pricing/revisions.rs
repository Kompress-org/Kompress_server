use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::model::{PriceListRevision, Publication, Validity};
use super::snapshot::RevisionSnapshot;
use super::source::PriceSource;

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
    let row = sqlx::query!(
        r#"SELECT name, source_id, publication, valid_from AS "valid_from: jiff_sqlx::Date",
                valid_until AS "valid_until: jiff_sqlx::Date"
         FROM price_lists WHERE schema_id = $1 AND id = $2 AND deleted = FALSE FOR UPDATE"#,
        schema_id,
        list_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-40d2937e2fca"))?;
    let publication: String = row.publication;
    let list_name: String = row.name;
    if Publication::parse(&publication)? != Publication::Published {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-604dcfc5ca93",
        ));
    }
    let source = PriceSource::load(
        &mut **tx,
        schema_id,
        row.source_id,
    )
    .await?;
    let previous = sqlx::query_scalar!(
        r#"SELECT COALESCE(MAX(revision), 0) AS "revision!" FROM list_versions WHERE schema_id = $1 AND list_id = $2"#,
        schema_id,
        list_id,
    )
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
            from: row.valid_from.map(|date| date.to_jiff()),
            until: row.valid_until.map(|date| date.to_jiff()),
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
    let id = sqlx::query_scalar!(
        "INSERT INTO list_versions
             (schema_id, list_id, revision, valid_from, valid_until, currency, snapshot, fingerprint, published_by, list_name)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING id",
        schema_id,
        list_id,
        revision,
        prices.validity.from.map(|date| date.to_sqlx()) as _,
        prices.validity.until.map(|date| date.to_sqlx()) as _,
        &prices.currency,
        snapshot,
        &fingerprint,
        actor,
        &list_name,
    )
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
    let row = sqlx::query!(
        "SELECT revision.id, revision.revision, revision.list_name, revision.currency, revision.snapshot, revision.fingerprint
         FROM list_versions revision
         JOIN price_lists list ON list.id = revision.list_id AND list.schema_id = revision.schema_id
         WHERE revision.schema_id = $1 AND revision.list_id = $2 AND list.deleted = FALSE
           AND revision.withdrawn_at IS NULL
           AND (revision.valid_from IS NULL OR revision.valid_from <= $3)
           AND (revision.valid_until IS NULL OR revision.valid_until >= $3)
         ORDER BY revision.revision DESC LIMIT 1",
        schema_id,
        list_id,
        date.to_sqlx() as _,
    )
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?;
    row.map(|row| {
        let fingerprint: String = row.fingerprint;
        let snapshot = RevisionSnapshot::decode(
            row.snapshot,
            &fingerprint,
        )?;
        let prices = snapshot.restore()?;
        let revision: i64 = row.revision;
        let currency: String = row.currency;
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
            id: row.id,
            list_name: row.list_name,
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
    sqlx::query!(
        "UPDATE list_versions SET withdrawn_at = now()
         WHERE schema_id = $1 AND list_id = $2 AND withdrawn_at IS NULL",
        schema_id,
        list_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}
