//! Exchange with the shop. Receiving pulls the shop's change feed into the ERP
//! tables; sending pushes marked ERP rows to the shop, each guarded by the
//! version kompress last saw. Stock movements are ordinary records: a table
//! script turns them into quantity-ledger entries on the ERP side.

use super::{
    Received, Reception,
    mapping::Mapping,
    model::{self, Change, Fields, Page, Record},
    storage::{self, Connection},
    transport::Reply,
};
use crate::{
    auth::rbac::{self, action},
    db::DatabaseContext,
    search::IndexCommand,
    tables_data::{retry::is_retryable_transaction_failure, write_transaction},
};
use reqwest::Method;
use serde_json::json;
use sqlx::Row;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

/// The shop does not answer, or somebody else is saving the same data for long.
/// Nothing is wrong with the row, so it stays marked and is sent later.
pub(super) fn passes(error: &Status) -> bool {
    matches!(error.code(), tonic::Code::Unavailable | tonic::Code::DeadlineExceeded)
}

/// Exchanges that run or wait for a running one. Any more wait without a connection.
static EXCHANGES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

pub(super) struct Exchange {
    _lock: sqlx::PgConnection,
    _permit: tokio::sync::SemaphorePermit<'static>,
}

/// Serialize exchanges per profile. Waits for a running exchange to finish.
/// The lock lasts as long as its connection. That one is not from the pool,
/// because an exchange waits for the shop and saves through the pool meanwhile.
pub(super) async fn lock(
    db: &DatabaseContext,
    schema: i64,
) -> Result<Exchange, Status> {
    let permit = EXCHANGES.acquire().await.map_err(crate::error::internal)?;
    let options = (*db.connect_options()).clone().options([("lock_timeout", "0")]);
    let mut lock = sqlx::ConnectOptions::connect(&options)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("SELECT pg_advisory_lock(hashtextextended('eshop_exchange', $1))")
        .bind(schema)
        .execute(&mut lock)
        .await
        .map_err(crate::error::internal)?;
    Ok(Exchange { _lock: lock, _permit: permit })
}

/// `None` is the background sender: it acts for whoever saved the row, whose
/// write was authorized when it was saved.
async fn authorize(
    db: &DatabaseContext,
    role: Option<&str>,
    table: i64,
    operation: &str,
) -> Result<(), Status> {
    let Some(role) = role else { return Ok(()) };
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    rbac::authorize_catalogue_on(&mut connection, role, table, operation).await
}

async fn mapping(
    db: &DatabaseContext,
    connection: &Connection,
    resource: &str,
) -> Result<Mapping, Status> {
    let resource = connection
        .manifest
        .resources
        .iter()
        .find(|r| r.name == resource)
        .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-2f5596e4ebc9"))?;
    Mapping::load(
        db,
        connection.schema,
        connection.currency,
        resource,
        storage::binding(db, connection.schema, &resource.name).await?,
    )
    .await
}

/// Manifest position: parents come before the records that reference them.
fn order(connection: &Connection, resource: &str) -> usize {
    connection
        .manifest
        .resources
        .iter()
        .position(|r| r.name == resource)
        .unwrap_or(usize::MAX)
}

fn json_fields(value: Option<serde_json::Value>) -> Result<Option<Fields>, Status> {
    value
        .filter(|v| !v.is_null())
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)
}

/// Mark an ERP row for sending; the background sender is told on commit.
pub(super) async fn mark(
    executor: &mut sqlx::PgConnection,
    schema: i64,
    table: i64,
    row: i64,
    resource: &str,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    sqlx::query("INSERT INTO eshop_outbox (schema_id, table_id, row_id, resource, actor_id) VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (schema_id, table_id, row_id) DO UPDATE
        SET state = 'pending', explanation = NULL, actor_id = COALESCE(EXCLUDED.actor_id, eshop_outbox.actor_id)")
        .bind(schema).bind(table).bind(row).bind(resource).bind(actor)
        .execute(&mut *executor).await.map_err(crate::error::internal)?;
    sqlx::query("SELECT pg_notify('eshop_outbox', $1)")
        .bind(schema.to_string())
        .execute(&mut *executor)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

// --- Receiving ---------------------------------------------------------------

/// Pull one page of the shop's feed and apply what can be applied.
pub(super) async fn receive(
    db: &DatabaseContext,
    profile: &str,
    role: Option<&str>,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
) -> Result<(i32, bool), Status> {
    let cursor: String =
        sqlx::query_scalar("SELECT cursor FROM shops WHERE schema_id = $1")
            .bind(connection.schema)
            .fetch_one(db)
            .await
            .map_err(crate::error::internal)?;
    let page: Page = connection
        .shop
        .get("changes", &[("after", cursor.as_str()), ("limit", "200")])
        .await?;
    write_transaction::retry(|| keep_page(db, connection, &page, actor)).await?;
    Ok((
        apply_pending(db, profile, role, actor, indexer, connection).await?,
        page.has_more,
    ))
}

/// Queue the page's changes and move the cursor behind them together.
async fn keep_page(
    db: &DatabaseContext,
    connection: &Connection,
    page: &Page,
    actor: Uuid,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db).await?;
    for change in &page.changes {
        let version = change
            .version
            .as_deref()
            .map(model::number)
            .transpose()?
            .unwrap_or(0);
        // One entry per shop record: a newer state replaces an unapplied one.
        // An unapplied insert keeps its request id so a retried insert stays idempotent.
        sqlx::query("INSERT INTO eshop_inbox (schema_id, shop_revision, resource, shop_key, payload, request_id)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (schema_id, resource, shop_key) DO UPDATE
            SET shop_revision = EXCLUDED.shop_revision, payload = EXCLUDED.payload, state = 'pending', explanation = NULL,
                planned_data = NULL, expected_revision = NULL,
                request_id = CASE WHEN eshop_inbox.state = 'applied' THEN EXCLUDED.request_id ELSE eshop_inbox.request_id END")
            .bind(connection.schema).bind(version).bind(&change.resource).bind(&change.key)
            .bind(serde_json::to_value(change).map_err(crate::error::internal)?).bind(Uuid::new_v4())
            .execute(&mut *tx).await.map_err(crate::error::internal)?;
    }
    sqlx::query("UPDATE shops SET cursor = $2 WHERE schema_id = $1")
        .bind(connection.schema)
        .bind(&page.cursor)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    write_transaction::commit(tx, Some(actor)).await
}

/// Apply received changes whose resource is bound, parents first. A change
/// whose parent is not received yet stays pending for the next pass.
async fn apply_pending(
    db: &DatabaseContext,
    profile: &str,
    role: Option<&str>,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
) -> Result<i32, Status> {
    let mut received = 0;
    for _ in 0..3 {
        let rows = sqlx::query("SELECT i.id, i.resource, i.payload FROM eshop_inbox i WHERE i.schema_id = $1 AND i.state = 'pending'
            AND EXISTS (SELECT 1 FROM shop_links b WHERE b.schema_id = i.schema_id AND b.resource = i.resource AND b.enabled AND NOT b.deleted)
            ORDER BY i.id LIMIT 500")
            .bind(connection.schema).fetch_all(db).await.map_err(crate::error::internal)?;
        let mut events = rows
            .into_iter()
            .map(|row| {
                Ok((
                    row.try_get::<i64, _>("id")
                        .map_err(crate::error::internal)?,
                    row.try_get::<String, _>("resource")
                        .map_err(crate::error::internal)?,
                    serde_json::from_value::<Change>(
                        row.try_get("payload").map_err(crate::error::internal)?,
                    )
                    .map_err(crate::error::internal)?,
                ))
            })
            .collect::<Result<Vec<_>, Status>>()?;
        events.sort_by_key(|(id, resource, _)| (order(connection, resource), *id));
        let mut progressed = false;
        for (id, _, change) in events {
            // Boxed: the event future is large and runs deep inside the exchange.
            match Box::pin(apply_event(
                db, profile, role, actor, indexer, connection, id, &change, false,
            ))
            .await
            {
                Ok(true) => {
                    received += 1;
                    progressed = true;
                }
                Ok(false) => {}
                Err(error) => {
                    // A missing parent is retried; competing edits wait for review.
                    let state = if error.code() == tonic::Code::Aborted {
                        "conflict"
                    } else {
                        "pending"
                    };
                    sqlx::query(
                        "UPDATE eshop_inbox SET state = $2, explanation = $3 WHERE id = $1",
                    )
                    .bind(id)
                    .bind(state)
                    .bind(error.message())
                    .execute(db)
                    .await
                    .map_err(crate::error::internal)?;
                }
            }
        }
        if !progressed {
            break;
        }
    }
    Ok(received)
}

/// Settle a conflict field by field: each choice keeps the ERP value or takes
/// the shop's. The shop's current state becomes the common ground, so the ERP
/// values chosen are sent to the shop afterwards, guarded by its version.
pub(super) async fn resolve_fields(
    db: &DatabaseContext,
    profile: &str,
    role: Option<&str>,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
    event_id: i64,
    change: &Change,
    take_shop: &[String],
) -> Result<(), Status> {
    let map = mapping(db, connection, &change.resource).await?;
    let incoming = map.normalize(change.data.as_ref().ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-e3e53ef8c112")
    })?)?;
    let row_id: i64 = sqlx::query_scalar(
        "SELECT row_id FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND shop_key = $3",
    )
    .bind(connection.schema)
    .bind(&change.resource)
    .bind(&change.key)
    .fetch_optional(db)
    .await
    .map_err(crate::error::internal)?
    .flatten()
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-f8f1380173fa"))?;
    let (mut desired, revision) = map.read(db, profile, row_id).await?;
    for field in take_shop {
        if !map.binding.fields.iter().any(|f| &f.field == field) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-edae38194fc8",
                &[("v0", format!("{}", field))],
            ));
        }
        desired.insert(field.clone(), incoming.get(field).cloned().flatten());
    }
    sqlx::query("UPDATE eshop_inbox SET planned_data = $2, expected_revision = $3, conflict_fields = NULL WHERE id = $1")
        .bind(event_id).bind(serde_json::to_value(&desired).map_err(crate::error::internal)?).bind(revision)
        .execute(db).await.map_err(crate::error::internal)?;
    Box::pin(apply_event(
        db, profile, role, actor, indexer, connection, event_id, change, false,
    ))
    .await?;
    Ok(())
}

/// Forget which ERP row a shop record is.
async fn forget(
    db: &DatabaseContext,
    schema: i64,
    resource: &str,
    key: &str,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        sqlx::query("DELETE FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND shop_key = $3")
            .bind(schema).bind(resource).bind(key).execute(&mut *tx).await.map_err(crate::error::internal)?;
        write_transaction::commit(tx, actor).await
    })
    .await
}

/// The shop deleted a relationship record (a tag on a product, a profile on an
/// account). Delete the ERP copy too, unless the ERP changed it since the last
/// exchange; then a person decides. Returns false when review is needed.
#[allow(clippy::too_many_arguments)]
async fn remove_link(
    db: &DatabaseContext,
    profile: &str,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
    map: &Mapping,
    change: &Change,
    record: Option<&sqlx::postgres::PgRow>,
) -> Result<bool, Status> {
    let Some(record) = record else {
        return Ok(true);
    };
    let row_id: Option<i64> = record.try_get("row_id").map_err(crate::error::internal)?;
    let unlink = || forget(db, connection.schema, &change.resource, &change.key, Some(actor));
    let Some(row_id) = row_id else {
        unlink().await?;
        return Ok(true);
    };
    let current = match map.read(db, profile, row_id).await {
        Ok((_, revision)) => revision,
        // Already gone in the ERP.
        Err(error) if error.code() == tonic::Code::NotFound => {
            unlink().await?;
            return Ok(true);
        }
        Err(error) => return Err(error),
    };
    let synced: Option<i64> = sqlx::query_scalar("SELECT erp_revision FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND shop_key = $3")
        .bind(connection.schema).bind(&change.resource).bind(&change.key).fetch_one(db).await.map_err(crate::error::internal)?;
    if synced != Some(current) {
        return Ok(false);
    }
    crate::tables_data::operations::delete_table_data(
        db,
        common::proto::kompress::tables_data::DeleteTableDataRequest {
            profile_name: profile.into(),
            table_name: map.table_name.clone(),
            record_id: row_id,
            expected_revision: current,
        },
        indexer,
        Some(actor),
    )
    .await?;
    unlink().await?;
    Ok(true)
}

impl Received {
    fn options(self) -> crate::capabilities::RowOptions {
        let fingerprint = self.event.to_be_bytes().to_vec();
        crate::capabilities::RowOptions::new(
            crate::capabilities::ModuleRowOptions {
                eshop: Some(std::sync::Arc::new(self)),
                ..Default::default()
            },
            fingerprint,
        )
    }

    pub(super) async fn apply(
        &self,
        tx: &mut sqlx::PgConnection,
        row: i64,
        revision: i64,
        shared_revision: Option<i64>,
    ) -> Result<(), Status> {
        if shared_revision == Some(revision) {
            self.remember_position(tx, self.table, row, true).await?;
        }
        if self.state == Reception::PartialConflict {
            // Some shop fields were applied. Keep the existing baseline and
            // the unresolved inbox item until the remaining fields are chosen.
            sqlx::query(
                "UPDATE shop_syncs SET shared_revision = $4
                 WHERE schema_id = $1 AND table_id = $2 AND row_id = $3",
            )
            .bind(self.schema)
            .bind(self.table)
            .bind(row)
            .bind(revision)
            .execute(tx)
            .await
            .map_err(crate::error::internal)?;
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO shop_syncs
                 (schema_id, resource, shop_key, table_id, row_id, shop_revision, baseline, erp_revision, shared_revision)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (schema_id, resource, shop_key) DO UPDATE
             SET row_id = EXCLUDED.row_id, shop_revision = EXCLUDED.shop_revision, baseline = EXCLUDED.baseline,
                 erp_revision = EXCLUDED.erp_revision, shared_revision = EXCLUDED.shared_revision",
        )
        .bind(self.schema)
        .bind(&self.resource)
        .bind(&self.key)
        .bind(self.table)
        .bind(row)
        .bind(self.shop_revision)
        .bind(&self.baseline)
        .bind((self.state == Reception::Matched).then_some(revision))
        .bind(shared_revision)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        sqlx::query(
            "UPDATE eshop_inbox SET state = 'applied', explanation = NULL, row_id = $2 WHERE id = $1",
        )
        .bind(self.event)
        .bind(row)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        Ok(())
    }
}

/// Apply one shop record to its ERP row. Returns false when nothing was new.
pub(super) async fn apply_event(
    db: &DatabaseContext,
    profile: &str,
    role: Option<&str>,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
    event_id: i64,
    change: &Change,
    use_shop: bool,
) -> Result<bool, Status> {
    let map = mapping(db, connection, &change.resource).await?;
    let table_id = map.binding.table_id;
    authorize(db, role, table_id, action::READ).await?;
    let record = sqlx::query("SELECT row_id, shop_revision, baseline, shared_revision FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND shop_key = $3")
        .bind(connection.schema).bind(&change.resource).bind(&change.key).fetch_optional(db).await.map_err(crate::error::internal)?;
    let version = change.version.as_deref().map(model::number).transpose()?;
    // A version kompress already has (including the echo of its own write) is not news.
    if let (Some(record), Some(version)) = (&record, version) {
        if !use_shop
            && record
                .try_get::<i64, _>("shop_revision")
                .map_err(crate::error::internal)?
                >= version
        {
            sqlx::query(
                "UPDATE eshop_inbox SET state = 'applied', explanation = NULL WHERE id = $1",
            )
            .bind(event_id)
            .execute(db)
            .await
            .map_err(crate::error::internal)?;
            return Ok(false);
        }
    }
    let Some(incoming) = change.data.as_ref() else {
        if map.resource.link
            && remove_link(
                db,
                profile,
                actor,
                indexer,
                connection,
                &map,
                change,
                record.as_ref(),
            )
            .await?
        {
            sqlx::query(
                "UPDATE eshop_inbox SET state = 'applied', explanation = NULL WHERE id = $1",
            )
            .bind(event_id)
            .execute(db)
            .await
            .map_err(crate::error::internal)?;
            return Ok(true);
        }
        // ERP business records are retained when the shop removes a listing.
        // A person resolves the retirement in the ERP; it is never a remote delete.
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-caec232ba28c",
        ));
    };
    let incoming = map.normalize(incoming)?;
    let incoming = &incoming;
    let row_id = record
        .as_ref()
        .map(|r| r.try_get::<Option<i64>, _>("row_id"))
        .transpose()
        .map_err(crate::error::internal)?
        .flatten();
    let row_id = match row_id {
        Some(id) => Some(id),
        None => map.existing_row(db, &change.key).await?,
    };
    let baseline: Fields = json_fields(
        record
            .as_ref()
            .map(|r| r.try_get::<Option<serde_json::Value>, _>("baseline"))
            .transpose()
            .map_err(crate::error::internal)?
            .flatten(),
    )?
    .unwrap_or_else(|| {
        if row_id.is_some() {
            incoming.clone()
        } else {
            Fields::new()
        }
    });
    let event = sqlx::query("SELECT request_id, actor_id, planned_data, expected_revision FROM eshop_inbox WHERE id = $1")
        .bind(event_id).fetch_one(db).await.map_err(crate::error::internal)?;
    let request_id: Uuid = event
        .try_get("request_id")
        .map_err(crate::error::internal)?;
    let event_actor = event
        .try_get::<Option<Uuid>, _>("actor_id")
        .map_err(crate::error::internal)?
        .unwrap_or(actor);
    let planned = json_fields(
        event
            .try_get::<Option<serde_json::Value>, _>("planned_data")
            .map_err(crate::error::internal)?,
    )?;
    let expected: Option<i64> = event
        .try_get("expected_revision")
        .map_err(crate::error::internal)?;
    let received = Received {
        schema: connection.schema,
        table: table_id,
        resource: change.resource.clone(),
        key: change.key.clone(),
        shop_revision: version.unwrap_or(0),
        baseline: serde_json::to_value(incoming).map_err(crate::error::internal)?,
        event: event_id,
        state: Reception::Matched,
    };
    if let Some(id) = row_id {
        authorize(db, role, table_id, action::UPDATE).await?;
        let (current, current_revision) = map.read(db, profile, id).await?;
        let projected = |values: &Fields| -> Fields {
            values
                .iter()
                .filter(|(key, _)| map.binding.fields.iter().any(|f| f.field == **key))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        let incoming = projected(incoming);
        let desired = if use_shop {
            incoming.clone()
        } else if let Some(planned) = planned {
            planned
        } else {
            let mut base = projected(&baseline);
            // The shop owns generated identifiers and operational fields.
            for field in &map.resource.fields {
                if !field.writable && incoming.contains_key(&field.name) {
                    base.insert(
                        field.name.clone(),
                        current.get(&field.name).cloned().unwrap_or(None),
                    );
                }
            }
            let merged = model::merge(&base, &current, &incoming);
            if !merged.conflicts.is_empty() {
                // The shop's other changes apply now; only the fields both
                // sides changed wait, with both values, for a person.
                if merged.fields != current {
                    let patch = merged
                        .fields
                        .iter()
                        .filter(|(k, v)| current.get(*k) != Some(*v))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    map.update(
                        db,
                        profile,
                        event_actor,
                        id,
                        current_revision,
                        &patch,
                        indexer,
                        Some(Received { state: Reception::PartialConflict, ..received }.options()),
                    )
                    .await?;
                }
                let fields: Vec<_> = merged.conflicts.iter().map(|name| json!({ "name": name,
                        "erp": merged.fields.get(name).cloned().flatten(), "shop": incoming.get(name).cloned().flatten() })).collect();
                sqlx::query("UPDATE eshop_inbox SET conflict_fields = $2 WHERE id = $1")
                    .bind(event_id)
                    .bind(serde_json::Value::Array(fields))
                    .execute(db)
                    .await
                    .map_err(crate::error::internal)?;
                return Err(crate::i18n::status_args(
                    tonic::Code::Aborted,
                    "server-template-ed7fc7bc9e93",
                    &[("v0", format!("{}", merged.conflicts.join(", ")))],
                ));
            }
            merged.fields
        };
        let dirty = map.resource.fields.iter().any(|field| {
            field.writable
                && desired
                    .get(&field.name)
                    .is_some_and(|value| incoming.get(&field.name) != Some(value))
        });
        let received = Received {
            state: if dirty { Reception::PendingLocalChanges } else { Reception::Matched },
            ..received
        };
        if current == desired {
            // A newer shop event can be identical on all mapped fields.
            // Keep the original reference in that case, even if an unmapped
            // ERP field was edited in the meantime.
            let shared = if let Some(record) = &record
                && (dirty || projected(&baseline) == incoming)
            {
                record.try_get("shared_revision").map_err(crate::error::internal)?
            } else {
                (!dirty).then_some(current_revision)
            };
            // No write hook runs here. Recheck the revision under the same
            // lock as the sender before accepting a match.
            write_transaction::retry(|| async {
                let mut tx = lock_revision(db, table_id, id, current_revision).await?
                    .ok_or_else(|| crate::modules::stale_change(crate::i18n::status(
                        tonic::Code::Aborted, "server-0e113b8cb3df",
                    )))?;
                received.apply(&mut tx, id, current_revision, shared).await?;
                if dirty {
                    mark(&mut tx, connection.schema, table_id, id, &change.resource, None).await?;
                }
                write_transaction::commit(tx, Some(event_actor)).await
            })
            .await?;
        } else {
            let expected = if use_shop {
                current_revision
            } else {
                expected.unwrap_or(current_revision)
            };
            if expected != current_revision {
                return Err(crate::i18n::status(
                    tonic::Code::Aborted,
                    "server-0e113b8cb3df",
                ));
            }
            sqlx::query("UPDATE eshop_inbox SET planned_data = $2, expected_revision = $3, actor_id = $4, row_id = $5 WHERE id = $1")
                .bind(event_id).bind(serde_json::to_value(&desired).map_err(crate::error::internal)?).bind(expected).bind(event_actor).bind(id)
                .execute(db).await.map_err(crate::error::internal)?;
            let patch = desired
                .into_iter()
                .filter(|(k, v)| current.get(k) != Some(v))
                .collect();
            map.update(db, profile, event_actor, id, expected, &patch, indexer, Some(received.options()))
                .await?;
        }
    } else {
        authorize(db, role, table_id, action::INSERT).await?;
        let data = planned.unwrap_or_else(|| incoming.clone());
        sqlx::query("UPDATE eshop_inbox SET actor_id = $2, planned_data = $3 WHERE id = $1")
            .bind(event_id)
            .bind(event_actor)
            .bind(serde_json::to_value(&data).map_err(crate::error::internal)?)
            .execute(db)
            .await
            .map_err(crate::error::internal)?;
        map.insert(db, profile, event_actor, request_id, &data, indexer, Some(received.options()))
            .await?;
    }
    Ok(true)
}

// --- Sending -----------------------------------------------------------------

#[derive(Default)]
pub(super) struct Sent {
    pub sent: i32,
    pub attention: i32,
}

/// Send every marked row. Stops at the first
/// sign the shop is unreachable; what is left stays marked.
pub(super) async fn flush(
    db: &DatabaseContext,
    profile: &str,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
) -> Result<Sent, Status> {
    let mut report = Sent::default();
    loop {
        let rows = sqlx::query("SELECT id, table_id, row_id, resource, actor_id FROM eshop_outbox WHERE schema_id = $1 AND state = 'pending' ORDER BY id LIMIT 200")
            .bind(connection.schema).fetch_all(db).await.map_err(crate::error::internal)?;
        if rows.is_empty() {
            break;
        }
        let mut items = rows
            .into_iter()
            .map(|row| {
                Ok((
                    row.try_get::<i64, _>("id")
                        .map_err(crate::error::internal)?,
                    row.try_get::<i64, _>("table_id")
                        .map_err(crate::error::internal)?,
                    row.try_get::<i64, _>("row_id")
                        .map_err(crate::error::internal)?,
                    row.try_get::<String, _>("resource")
                        .map_err(crate::error::internal)?,
                    row.try_get::<Option<Uuid>, _>("actor_id")
                        .map_err(crate::error::internal)?,
                ))
            })
            .collect::<Result<Vec<_>, Status>>()?;
        items.sort_by_key(|(id, _, _, resource, _)| (order(connection, resource), *id));
        for (id, table_id, row_id, resource, actor) in items {
            match Box::pin(send_row(
                db, profile, indexer, connection, id, table_id, row_id, &resource, actor,
            ))
            .await
            {
                Ok(true) => report.sent += 1,
                Ok(false) => {}
                Err(error) if passes(&error) => return Err(error),
                Err(error) => {
                    report.attention += 1;
                    let state = if error.code() == tonic::Code::Aborted {
                        "conflict"
                    } else {
                        "rejected"
                    };
                    sqlx::query("UPDATE eshop_outbox SET state = $2, explanation = $3, request_id = NULL, payload = NULL WHERE id = $1")
                        .bind(id).bind(state).bind(error.message()).execute(db).await.map_err(crate::error::internal)?;
                }
            }
        }
    }
    Ok(report)
}

async fn linked(
    db: &DatabaseContext,
    schema: i64,
    resource: &str,
    row_id: i64,
) -> Result<Option<(String, i64, Fields)>, Status> {
    let Some(row) = sqlx::query("SELECT shop_key, shop_revision, baseline FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND row_id = $3")
        .bind(schema).bind(resource).bind(row_id).fetch_optional(db).await.map_err(crate::error::internal)? else { return Ok(None) };
    Ok(Some((
        row.try_get("shop_key").map_err(crate::error::internal)?,
        row.try_get("shop_revision")
            .map_err(crate::error::internal)?,
        json_fields(row.try_get("baseline").map_err(crate::error::internal)?)?.unwrap_or_default(),
    )))
}

pub(super) async fn store_record(
    db: &DatabaseContext,
    connection: &Connection,
    map: &Mapping,
    row_id: i64,
    record: &Record,
    request: Uuid,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    write_transaction::retry(|| {
        store_record_attempt(db, connection, map, row_id, record, request, actor)
    })
    .await
}

async fn store_record_attempt(
    db: &DatabaseContext,
    connection: &Connection,
    map: &Mapping,
    row_id: i64,
    record: &Record,
    request: Uuid,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db).await?;
    // Transfer the saved request's reference atomically. A concurrent no-op
    // can advance its revision, but an edit never replaces the saved request.
    sqlx::query(
        "WITH sent AS (
             UPDATE eshop_outbox SET request_id = NULL, payload = NULL
             WHERE schema_id = $1 AND resource = $2 AND table_id = $4 AND row_id = $5 AND request_id = $8
             RETURNING erp_revision, record_version, ledger_entry_ids
         ), positions AS (
             INSERT INTO eshop_ledger_positions
                 (schema_id, table_id, row_id, resource, shop_key, shop_revision, record_version, ledger_entry_ids)
             SELECT $1, $4, $5, $2, $3, $6, record_version, ledger_entry_ids FROM sent
             WHERE ledger_entry_ids IS NOT NULL
             ON CONFLICT DO NOTHING
         ), confirmed AS (
             INSERT INTO shop_syncs
                 (schema_id, resource, shop_key, table_id, row_id, shop_revision, baseline, erp_revision, shared_revision)
             SELECT $1, $2, $3, $4, $5, $6, $7, erp_revision, erp_revision FROM sent
             ON CONFLICT (schema_id, table_id, row_id) DO UPDATE
             SET shop_key = EXCLUDED.shop_key, shop_revision = EXCLUDED.shop_revision,
                 baseline = EXCLUDED.baseline, erp_revision = EXCLUDED.erp_revision,
                 shared_revision = EXCLUDED.shared_revision
             WHERE shop_syncs.shop_revision < EXCLUDED.shop_revision
         )
         SELECT erp_revision FROM sent",
    )
    .bind(connection.schema)
    .bind(&map.resource.name)
    .bind(&record.key)
    .bind(map.binding.table_id)
    .bind(row_id)
    .bind(model::number(&record.version)?)
    .bind(serde_json::to_value(map.normalize(&record.data)?).map_err(crate::error::internal)?)
    .bind(request)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    write_transaction::commit(tx, actor).await
}

/// The request for an outbox item, saved before sending so a lost response is
/// resent unchanged under the same idempotency key.
async fn saved_request(
    db: &DatabaseContext,
    id: i64,
) -> Result<Option<(Uuid, serde_json::Value)>, Status> {
    let row = sqlx::query("SELECT request_id, payload FROM eshop_outbox WHERE id = $1 AND request_id IS NOT NULL")
        .bind(id).fetch_optional(db).await.map_err(crate::error::internal)?;
    row.map(|row| {
        Ok((
            row.try_get("request_id").map_err(crate::error::internal)?,
            row.try_get("payload").map_err(crate::error::internal)?,
        ))
    })
    .transpose()
}

/// Send one ERP row. Returns true when the shop changed.
#[allow(clippy::too_many_arguments)]
async fn send_row(
    db: &DatabaseContext,
    profile: &str,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
    id: i64,
    table_id: i64,
    row_id: i64,
    resource: &str,
    actor: Option<Uuid>,
) -> Result<bool, Status> {
    let map = mapping(db, connection, resource).await?;
    if map.binding.table_id != table_id {
        sqlx::query("DELETE FROM eshop_outbox WHERE id = $1")
            .bind(id)
            .execute(db)
            .await
            .map_err(crate::error::internal)?;
        return Ok(false);
    }
    let mut changed = false;
    // Two rounds: a stale version is merged with the shop's state and sent again.
    for _ in 0..3 {
        let (key, body) = match saved_request(db, id).await? {
            Some(saved) => saved,
            None => match prepare(db, profile, connection, &map, id, row_id, actor).await {
                Ok(Some(prepared)) => prepared,
                Ok(None) => return Ok(changed),
                // A concurrent edit won the serialization race. The item is
                // still pending and the next pass will read the newer state.
                Err(error) if is_retryable_transaction_failure(&error) => return Ok(changed),
                Err(error) => return Err(error),
            },
        };
        let method = Method::from_bytes(body["method"].as_str().unwrap_or_default().as_bytes())
            .map_err(crate::error::internal)?;
        let path = body["path"]
            .as_str()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-46f20d497dce"))?
            .to_string();
        let version = body["version"].as_i64();
        let reply = connection
            .shop
            .write::<Record>(
                method.clone(),
                &path,
                key,
                version,
                body.get("body").filter(|b| !b.is_null()),
            )
            .await?;
        // The saved request is dropped only once its outcome is recorded, so a
        // crash in between resends it under the same key instead of repeating it.
        let clear = || async {
            sqlx::query("UPDATE eshop_outbox SET request_id = NULL, payload = NULL WHERE id = $1")
                .bind(id)
                .execute(db)
                .await
                .map_err(crate::error::internal)
                .map(|_| ())
        };
        match reply {
            Reply::Done(record) => {
                changed = true;
                // The shop accepted the request. A failure to persist the
                // reply must keep the original request available for retry.
                if method == Method::DELETE {
                    forget(db, connection.schema, resource, &record.key, actor)
                        .await
                        .map_err(crate::error::unavailable)?;
                    clear().await?;
                } else {
                    store_record(db, connection, &map, row_id, &record, key, actor)
                        .await
                        .map_err(crate::error::unavailable)?;
                }
            }
            Reply::Stale(stale) => {
                clear().await?;
                let Some(current) = stale.current else {
                    return Err(crate::i18n::status(
                        tonic::Code::Aborted,
                        "server-fa7c1e0ce18d",
                    ));
                };
                absorb(db, profile, indexer, connection, actor, &current).await?;
            }
        }
    }
    Ok(changed)
}

/// A mapped read happens before this transaction. Recheck that exact row
/// under lock, in row-then-outbox order like an editor. A concurrent edit
/// either wins (leave it queued), sees our saved request, or retries under
/// SERIALIZABLE. Never hold the lock over a request to the shop.
async fn lock_revision(
    db: &DatabaseContext,
    table: i64,
    row: i64,
    revision: i64,
) -> Result<Option<sqlx::Transaction<'static, sqlx::Postgres>>, Status> {
    let mut tx = write_transaction::begin(db).await?;
    let source = crate::catalog::shared::table_source::load(&mut *tx, table).await?;
    if source.history() == crate::catalog::module_tables::table_spec::HistoryPolicy::CurrentOnly {
        return Ok(Some(tx));
    }
    let live: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} WHERE id = $1 AND NOT deleted AND {} FOR NO KEY UPDATE",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(row)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    Ok((live == Some(revision)).then_some(tx))
}

/// Work out what the shop needs for an ERP row and save it as the outbox
/// item's request. `None` when the shop already matches (the item is done).
pub(super) async fn prepare(
    db: &DatabaseContext,
    profile: &str,
    connection: &Connection,
    map: &Mapping,
    id: i64,
    row_id: i64,
    actor: Option<Uuid>,
) -> Result<Option<(Uuid, serde_json::Value)>, Status> {
    let source = crate::catalog::shared::table_source::load(db, map.binding.table_id).await?;
    let state = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT deleted, row_revision FROM {} WHERE id = $1",
        source.read_sql()
    )))
    .bind(row_id)
    .fetch_optional(db)
    .await
    .map_err(crate::error::internal)?;
    let link = linked(db, connection.schema, &map.resource.name, row_id).await?;
    let done = || async {
        sqlx::query("DELETE FROM eshop_outbox WHERE id = $1")
            .bind(id)
            .execute(db)
            .await
            .map_err(crate::error::internal)
            .map(|_| None)
    };
    let deleted = match &state {
        None => true,
        Some(row) => row
            .try_get::<bool, _>("deleted")
            .map_err(crate::error::internal)?,
    };
    let body = if deleted {
        // Removing an ERP row removes the shop record where the shop allows it.
        let Some((key, version, _)) = link else {
            return done().await;
        };
        if !map.resource.delete {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-967bc7e99f93",
                &[("v0", format!("{}", map.resource.name.replace('_', " ")))],
            ));
        }
        json!({ "method": "DELETE", "path": format!("records/{}/{key}", map.resource.name), "version": version, "body": null, "revision": 0 })
    } else {
        let (current, revision) = map.read(db, profile, row_id).await?;
        let writable = |name: &str| {
            map.resource
                .fields
                .iter()
                .any(|f| f.name == name && f.writable)
        };
        match link {
            Some((key, version, baseline)) => {
                let data: Fields = current
                    .into_iter()
                    .filter(|(name, value)| writable(name) && baseline.get(name) != Some(value))
                    .collect();
                if data.is_empty() {
                    // Nothing was shared. A purely local edit must not acquire
                    // a reference, nor may we drop a newer edit's notification.
                    return write_transaction::retry(|| async {
                        let Some(mut tx) = lock_revision(db, map.binding.table_id, row_id, revision).await? else {
                            return Ok(None);
                        };
                        sqlx::query(
                            "UPDATE shop_syncs SET erp_revision = $4
                             WHERE schema_id = $1 AND table_id = $2 AND row_id = $3",
                        )
                        .bind(connection.schema)
                        .bind(map.binding.table_id)
                        .bind(row_id)
                        .bind(revision)
                        .execute(&mut *tx)
                        .await
                        .map_err(crate::error::internal)?;
                        sqlx::query("DELETE FROM eshop_outbox WHERE id = $1")
                            .bind(id).execute(&mut *tx).await.map_err(crate::error::internal)?;
                        write_transaction::commit(tx, actor).await?;
                        Ok(None)
                    })
                    .await;
                }
                json!({ "method": "PUT", "path": format!("records/{}/{key}", map.resource.name), "version": version, "body": { "data": data }, "revision": revision })
            }
            None => {
                if !map.resource.create {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-cf9bf59b34fe",
                    ));
                }
                let data: Fields = current
                    .into_iter()
                    .filter(|(name, _)| writable(name))
                    .collect();
                json!({ "method": "POST", "path": format!("records/{}", map.resource.name), "version": null, "body": { "data": data }, "revision": revision })
            }
        }
    };
    let key = Uuid::new_v4();
    let revision = body["revision"].as_i64().unwrap_or(0);
    // Only the outbox changes here, which no formula reads.
    let mut tx = if deleted {
        db.begin().await.map_err(crate::error::internal)?
    } else {
        let Some(tx) = lock_revision(db, map.binding.table_id, row_id, revision).await? else {
            return Ok(None);
        };
        tx
    };
    let position = if deleted {
        None
    } else {
        super::LedgerPosition::capture(&mut tx, connection.schema, map.binding.table_id, row_id).await?
    };
    sqlx::query(
        "UPDATE eshop_outbox SET request_id = $2, payload = $3, erp_revision = $4,
                record_version = $5, ledger_entry_ids = $6 WHERE id = $1",
    )
    .bind(id)
    .bind(key)
    .bind(&body)
    .bind(revision)
    .bind(position.as_ref().map(|pos| pos.version))
    .bind(position.map(|pos| pos.ids))
    .execute(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(Some((key, body)))
}

/// The shop changed the record since kompress's version. Merge its state into
/// the ERP row; independent edits combine and the next round sends the ERP's
/// part. The same field changed on both sides waits for review.
async fn absorb(
    db: &DatabaseContext,
    profile: &str,
    indexer: &mpsc::Sender<IndexCommand>,
    connection: &Connection,
    actor: Option<Uuid>,
    current: &Record,
) -> Result<(), Status> {
    let change = Change {
        resource: current.resource.clone(),
        key: current.key.clone(),
        version: Some(current.version.clone()),
        data: Some(current.data.clone()),
    };
    // The inbox entry carries the state through review if the merge fails.
    let event: i64 = sqlx::query_scalar("INSERT INTO eshop_inbox (schema_id, shop_revision, resource, shop_key, payload, request_id)
        VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (schema_id, resource, shop_key) DO UPDATE
        SET shop_revision = EXCLUDED.shop_revision, payload = EXCLUDED.payload, state = 'pending', explanation = NULL,
            planned_data = NULL, expected_revision = NULL RETURNING id")
        .bind(connection.schema).bind(model::number(&current.version)?).bind(&current.resource).bind(&current.key)
        .bind(serde_json::to_value(&change).map_err(crate::error::internal)?).bind(Uuid::new_v4())
        .fetch_one(db).await.map_err(crate::error::internal)?;
    let actor = actor.unwrap_or_else(Uuid::nil);
    match Box::pin(apply_event(
        db, profile, None, actor, indexer, connection, event, &change, false,
    ))
    .await
    {
        Ok(_) => Ok(()),
        Err(error) => {
            sqlx::query("UPDATE eshop_inbox SET state = $2, explanation = $3 WHERE id = $1")
                .bind(event)
                .bind(if error.code() == tonic::Code::Aborted {
                    "conflict"
                } else {
                    "pending"
                })
                .bind(error.message())
                .execute(db)
                .await
                .map_err(crate::error::internal)?;
            if passes(&error) {
                return Err(error);
            }
            Err(Status::aborted(error.message().to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::time::Duration;

    /// An exchange saves through the pool while it holds the lock, so the lock
    /// must not take a connection from there.
    #[sqlx::test(migrations = false)]
    async fn an_exchange_leaves_the_pool_to_its_saves(options: PgPoolOptions, connection: PgConnectOptions) {
        let pool = options.max_connections(1).connect_with(connection).await.unwrap();
        let db = DatabaseContext::uncached(pool);
        let exchange = lock(&db, 1).await.unwrap();
        assert!(db.pool().try_acquire().is_some());
        assert!(tokio::time::timeout(Duration::from_millis(300), lock(&db, 1)).await.is_err());
        drop(exchange);
        lock(&db, 1).await.unwrap();
    }

    /// Everybody who opens a table of the shop asks for the lock.
    #[sqlx::test(migrations = false)]
    async fn waiting_for_an_exchange_does_not_fill_the_database(pool: sqlx::PgPool) {
        let db = DatabaseContext::uncached(pool);
        let _exchange = lock(&db, 1).await.unwrap();
        let waiting = futures::future::join_all((0..12).map(|_| lock(&db, 1)));
        let counted = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
                AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
                .fetch_one(db.pool()).await.unwrap()
        };
        tokio::select! {
            _ = waiting => panic!("the running exchange was not waited for"),
            count = counted => assert!(count <= 3, "{count}"),
        }
    }
}
