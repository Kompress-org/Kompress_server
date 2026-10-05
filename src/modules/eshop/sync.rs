use crate::{auth::rbac::{self, action}, db::DatabaseContext, search::IndexCommand};
use sqlx::Row;
use tonic::Status;
use tokio::sync::mpsc;
use uuid::Uuid;
use super::{mapping::Mapping, model::{self, Change, Changes, Command, CommandResult, Fields, Outcome, Request}, storage::{self, Connection}};

pub(super) async fn lock(db: &DatabaseContext, schema: i64) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, Status> {
    let mut lock = db.begin().await.map_err(crate::error::internal)?;
    let obtained: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended('eshop_exchange', $1))")
        .bind(schema).fetch_one(&mut *lock).await.map_err(crate::error::internal)?;
    if !obtained { return Err(Status::aborted("Another eshop operation is running; retry shortly")); }
    Ok(lock)
}

async fn authorize(db: &DatabaseContext, role: &str, table: i64, operation: &str) -> Result<(), Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    rbac::authorize_catalogue_on(&mut connection, role, table, operation).await
}

async fn mapping(db: &DatabaseContext, connection: &Connection, resource: &str) -> Result<Mapping, Status> {
    let resource = connection.manifest.resources.iter().find(|r| r.name == resource)
        .ok_or_else(|| Status::data_loss("Shop returned an undeclared resource"))?;
    Mapping::load(db, connection.schema, resource, storage::binding(db, connection.schema, &resource.name).await?).await
}

pub(super) async fn receive(db: &DatabaseContext, profile: &str, role: &str, actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>, connection: &Connection) -> Result<(i32, bool), Status> {
    let current_cursor: i64 = sqlx::query_scalar("SELECT cursor FROM eshop_connections WHERE schema_id = $1")
        .bind(connection.schema).fetch_one(db).await.map_err(crate::error::internal)?;
    let cursor = current_cursor.to_string();
    let feed: Changes = connection.shop.get("changes", &[("instance_id", &connection.manifest.instance_id), ("after", &cursor), ("limit", "200")]).await?;
    if feed.instance_id != connection.manifest.instance_id || model::number(&feed.cursor)? < current_cursor
        || model::number(&feed.cursor)? > model::number(&feed.head)? {
        return Err(Status::data_loss("Shop identity or cursor changed unexpectedly"));
    }
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let mut previous = current_cursor;
    for change in &feed.changes {
        let revision = model::number(&change.revision)?;
        if revision != previous + 1 { return Err(Status::data_loss("Shop change feed has a gap")); }
        previous = revision;
        sqlx::query("INSERT INTO eshop_inbox (schema_id, shop_revision, resource, shop_key, payload, request_id) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING")
            .bind(connection.schema).bind(revision).bind(&change.resource).bind(&change.key)
            .bind(serde_json::to_value(change).map_err(crate::error::internal)?).bind(Uuid::new_v4())
            .execute(&mut *tx).await.map_err(crate::error::internal)?;
    }
    if previous != model::number(&feed.cursor)? { return Err(Status::data_loss("Shop cursor does not match its changes")); }
    sqlx::query("UPDATE eshop_connections SET cursor = $2 WHERE schema_id = $1")
        .bind(connection.schema).bind(previous).execute(&mut *tx).await.map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    let mut received = 0;
    for _ in 0..2 {
        let events = sqlx::query("SELECT i.id, i.payload FROM eshop_inbox i WHERE i.schema_id = $1 AND i.state = 'pending'
            AND EXISTS (SELECT 1 FROM eshop_bindings b WHERE b.schema_id = i.schema_id AND b.resource = i.resource)
            AND NOT EXISTS (SELECT 1 FROM eshop_inbox earlier WHERE earlier.schema_id = i.schema_id AND earlier.resource = i.resource
                AND earlier.shop_key = i.shop_key AND earlier.shop_revision < i.shop_revision AND earlier.state <> 'applied') ORDER BY i.shop_revision LIMIT 200")
            .bind(connection.schema).fetch_all(db).await.map_err(crate::error::internal)?;
        if events.is_empty() { break; }
        for event in events {
            let id: i64 = event.try_get("id").map_err(crate::error::internal)?;
            let change: Change = serde_json::from_value(event.try_get("payload").map_err(crate::error::internal)?).map_err(crate::error::internal)?;
            match apply_event(db, profile, role, actor, indexer, connection, id, &change, false).await {
                Ok(()) => received += 1,
                Err(error) => {
                    let state = if error.code() == tonic::Code::Aborted { "conflict" } else { "pending" };
                    sqlx::query("UPDATE eshop_inbox SET state = $2, explanation = $3 WHERE id = $1")
                        .bind(id).bind(state).bind(error.message()).execute(db).await.map_err(crate::error::internal)?;
                },
            }
        }
    }
    Ok((received, feed.has_more))
}

pub(super) async fn apply_event(db: &DatabaseContext, profile: &str, role: &str, actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>, connection: &Connection, event_id: i64, change: &Change, use_shop: bool) -> Result<(), Status> {
    let map = mapping(db, connection, &change.resource).await?;
    let table_id = model::number(&map.binding.table_id)?;
    authorize(db, role, table_id, action::READ).await?;
    let record = sqlx::query("SELECT row_id, shop_revision, baseline FROM eshop_records WHERE schema_id = $1 AND resource = $2 AND shop_key = $3")
        .bind(connection.schema).bind(&change.resource).bind(&change.key).fetch_optional(db).await.map_err(crate::error::internal)?;
    if let Some(record) = &record {
        if record.try_get::<i64, _>("shop_revision").map_err(crate::error::internal)? > model::number(&change.revision)? {
            sqlx::query("UPDATE eshop_inbox SET state = 'applied', explanation = NULL WHERE id = $1").bind(event_id).execute(db).await.map_err(crate::error::internal)?;
            return Ok(());
        }
    }
    // ERP business records are retained when the shop removes a listing.
    // A person resolves the retirement in the ERP; it is never a remote delete.
    let incoming = change.data.as_ref().ok_or_else(|| Status::aborted("Shop removed this record. The ERP record is retained; review its publication or archive it in the ERP."))?;
    let incoming = map.normalize(incoming)?;
    let incoming = &incoming;
    let row_id = record.as_ref().map(|r| r.try_get::<Option<i64>, _>("row_id")).transpose().map_err(crate::error::internal)?.flatten();
    let row_id = match row_id { Some(id) => Some(id), None => map.existing_row(db, &change.key).await? };
    let baseline: Fields = record.as_ref().map(|r| r.try_get::<Option<serde_json::Value>, _>("baseline")).transpose().map_err(crate::error::internal)?.flatten()
        .filter(|v| !v.is_null()).map(serde_json::from_value).transpose().map_err(crate::error::internal)?
        .unwrap_or_else(|| if row_id.is_some() { incoming.clone() } else { Fields::new() });
    let event = sqlx::query("SELECT request_id, actor_id, planned_data, expected_revision FROM eshop_inbox WHERE id = $1")
        .bind(event_id).fetch_one(db).await.map_err(crate::error::internal)?;
    let request_id: Uuid = event.try_get("request_id").map_err(crate::error::internal)?;
    let event_actor = event.try_get::<Option<Uuid>, _>("actor_id").map_err(crate::error::internal)?.unwrap_or(actor);
    let planned: Option<Fields> = event.try_get::<Option<serde_json::Value>, _>("planned_data").map_err(crate::error::internal)?
        .map(serde_json::from_value).transpose().map_err(crate::error::internal)?;
    let expected: Option<i64> = event.try_get("expected_revision").map_err(crate::error::internal)?;
    let (row_id, revision, dirty) = if let Some(id) = row_id {
        authorize(db, role, table_id, action::UPDATE).await?;
        let (current, current_revision) = map.read(db, profile, id).await?;
        let projected = |values: &Fields| -> Fields { values.iter().filter(|(key, _)| map.binding.fields.iter().any(|f| f.field == **key)).map(|(k,v)| (k.clone(), v.clone())).collect() };
        let incoming = projected(incoming);
        let desired = if use_shop { incoming.clone() } else if let Some(planned) = planned { planned }
            else {
                let mut base = projected(&baseline);
                let mut local = current.clone();
                // The shop owns generated identifiers and operational fields.
                // ERP publications do not turn those into competing ERP edits.
                for field in &map.resource.fields {
                    if !field.writable && incoming.contains_key(&field.name) {
                        base.insert(field.name.clone(), local.get(&field.name).cloned().unwrap_or(None));
                    }
                }
                if change.origin == model::Origin::Erp {
                    for field in &map.resource.fields {
                        if field.writable && incoming.contains_key(&field.name) { local.insert(field.name.clone(), incoming.get(&field.name).cloned().unwrap_or(None)); }
                    }
                    // A newer ERP edit is retained when acknowledging an older publication.
                    for field in &map.resource.fields {
                        if field.writable && incoming.contains_key(&field.name) && current.get(&field.name) != baseline.get(&field.name) {
                            base.insert(field.name.clone(), incoming.get(&field.name).cloned().unwrap_or(None));
                            local.insert(field.name.clone(), current.get(&field.name).cloned().unwrap_or(None));
                        }
                    }
                }
                model::merge(&base, &local, &incoming).map_err(|fields| Status::aborted(format!("ERP and shop both changed: {}", fields.join(", "))))?
            };
        let dirty = map.resource.fields.iter().any(|field| field.writable && desired.get(&field.name).is_some_and(|value| incoming.get(&field.name) != Some(value)));
        if current == desired { (id, current_revision, dirty) } else {
            let expected = if use_shop { current_revision } else { expected.unwrap_or(current_revision) };
            if expected != current_revision { return Err(Status::aborted("ERP record changed during an interrupted import")); }
            sqlx::query("UPDATE eshop_inbox SET planned_data = $2, expected_revision = $3, actor_id = $4, row_id = $5 WHERE id = $1")
                .bind(event_id).bind(serde_json::to_value(&desired).map_err(crate::error::internal)?).bind(expected).bind(event_actor).bind(id)
                .execute(db).await.map_err(crate::error::internal)?;
            let patch = desired.into_iter().filter(|(k,v)| current.get(k) != Some(v)).collect();
            (id, map.update(db, profile, event_actor, id, expected, &patch, indexer).await?, dirty)
        }
    } else {
        authorize(db, role, table_id, action::INSERT).await?;
        let data = planned.unwrap_or_else(|| incoming.clone());
        sqlx::query("UPDATE eshop_inbox SET actor_id = $2, planned_data = $3 WHERE id = $1")
            .bind(event_id).bind(event_actor).bind(serde_json::to_value(&data).map_err(crate::error::internal)?)
            .execute(db).await.map_err(crate::error::internal)?;
        let (id, revision) = map.insert(db, profile, event_actor, request_id, &data, indexer).await?;
        (id, revision, false)
    };
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    sqlx::query("INSERT INTO eshop_records (schema_id, resource, shop_key, table_id, row_id, shop_revision, baseline, erp_revision)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (schema_id, resource, shop_key) DO UPDATE
        SET row_id = EXCLUDED.row_id, shop_revision = EXCLUDED.shop_revision, baseline = EXCLUDED.baseline, erp_revision = EXCLUDED.erp_revision")
        .bind(connection.schema).bind(&change.resource).bind(&change.key).bind(table_id).bind(row_id)
        .bind(model::number(&change.revision)?).bind(serde_json::to_value(incoming).map_err(crate::error::internal)?).bind(if dirty { None } else { Some(revision) })
        .execute(&mut *tx).await.map_err(crate::error::internal)?;
    sqlx::query("UPDATE eshop_inbox SET state = 'applied', explanation = NULL, row_id = $2 WHERE id = $1")
        .bind(event_id).bind(row_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn publish(db: &DatabaseContext, profile: &str, role: &str, connection: &Connection,
    resource: &str, row_ids: &[String], recover_only: bool) -> Result<i32, Status> {
    let pending: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM eshop_inbox i JOIN eshop_bindings b ON b.schema_id = i.schema_id AND b.resource = i.resource WHERE i.schema_id = $1 AND i.state <> 'applied')")
        .bind(connection.schema).fetch_one(db).await.map_err(crate::error::internal)?;
    if pending && !recover_only { return Err(Status::failed_precondition("Receive pending shop changes and resolve conflicts before publishing")); }
    let map = mapping(db, connection, resource).await?;
    let table_id = model::number(&map.binding.table_id)?;
    authorize(db, role, table_id, action::READ).await?;
    authorize(db, role, table_id, action::UPDATE).await?;
    if row_ids.len() > 200 { return Err(Status::invalid_argument("Publish at most 200 records at a time")); }
    let candidates: Vec<String> = if row_ids.is_empty() {
        let source = crate::catalog::shared::table_source::load(db, table_id).await?;
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!("SELECT t.id FROM {} t
            LEFT JOIN eshop_records r ON r.schema_id = $1 AND r.resource = $2 AND r.row_id = t.id
            WHERE NOT t.deleted AND (r.row_id IS NULL OR r.erp_revision IS DISTINCT FROM t.row_revision)
            ORDER BY t.id LIMIT 200", source.read_sql())))
            .bind(connection.schema).bind(resource).fetch_all(db).await.map_err(crate::error::internal)?
            .into_iter().map(|id| id.to_string()).collect()
    } else { row_ids.to_vec() };
    let mut published = 0;
    for row in &candidates {
        let id = model::number(row)?;
        let pending = sqlx::query("SELECT id, payload, erp_revision FROM eshop_publications WHERE schema_id = $1 AND resource = $2 AND row_id = $3 AND state = 'pending'")
            .bind(connection.schema).bind(resource).bind(id).fetch_optional(db).await.map_err(crate::error::internal)?;
        let (publication, payload, erp_revision) = if let Some(pending) = pending {
            (pending.try_get::<i64, _>("id").map_err(crate::error::internal)?,
                serde_json::from_value::<Request>(pending.try_get("payload").map_err(crate::error::internal)?).map_err(crate::error::internal)?,
                pending.try_get::<i64, _>("erp_revision").map_err(crate::error::internal)?)
        } else {
            if recover_only { continue; }
            let (current, revision) = map.read(db, profile, id).await?;
            let previous = sqlx::query("SELECT shop_key, shop_revision, baseline FROM eshop_records WHERE schema_id = $1 AND resource = $2 AND row_id = $3")
                .bind(connection.schema).bind(resource).bind(id).fetch_optional(db).await.map_err(crate::error::internal)?;
            let baseline: Fields = previous.as_ref().map(|r| r.try_get::<Option<serde_json::Value>, _>("baseline")).transpose().map_err(crate::error::internal)?.flatten()
                .filter(|v| !v.is_null()).map(serde_json::from_value).transpose().map_err(crate::error::internal)?.unwrap_or_default();
            let data: Fields = current.into_iter().filter(|(name,value)| map.resource.fields.iter().any(|f| f.name == *name && f.writable)
                && (previous.is_none() || baseline.get(name) != Some(value))).collect();
            if data.is_empty() {
                sqlx::query("UPDATE eshop_records SET erp_revision = $4 WHERE schema_id = $1 AND resource = $2 AND row_id = $3")
                    .bind(connection.schema).bind(resource).bind(id).bind(revision).execute(db).await.map_err(crate::error::internal)?;
                published += 1;
                continue;
            }
            let removed = previous.as_ref().is_some_and(|r| r.try_get::<Option<serde_json::Value>, _>("baseline").ok().flatten().is_none_or(|v| v.is_null()));
            let command = if let Some(previous) = previous.filter(|_| !removed) {
                Command::Update { resource: resource.into(), key: previous.try_get("shop_key").map_err(crate::error::internal)?,
                    expected_revision: previous.try_get::<i64, _>("shop_revision").map_err(crate::error::internal)?.to_string(), data }
            } else {
                if !map.resource.create { return Err(Status::failed_precondition("This shop resource can only be received")); }
                Command::Create { resource: resource.into(), data }
            };
            let payload = Request { request_id: Uuid::new_v4(), instance_id: connection.manifest.instance_id.clone(), command };
            let publication: i64 = sqlx::query_scalar("INSERT INTO eshop_publications (schema_id, resource, row_id, request_id, payload, erp_revision) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id")
                .bind(connection.schema).bind(resource).bind(id).bind(payload.request_id)
                .bind(serde_json::to_value(&payload).map_err(crate::error::internal)?).bind(revision).fetch_one(db).await.map_err(crate::error::internal)?;
            (publication, payload, revision)
        };
        let result: CommandResult = match connection.shop.post("commands", &payload).await {
            Ok(result) => result,
            Err(error) => {
                if error.code() == tonic::Code::InvalidArgument {
                    sqlx::query("UPDATE eshop_publications SET state = 'rejected' WHERE id = $1")
                        .bind(publication).execute(db).await.map_err(crate::error::internal)?;
                }
                return Err(error);
            },
        };
        if result.outcome == Outcome::Conflict {
            sqlx::query("UPDATE eshop_publications SET state = 'conflict', result = $2 WHERE id = $1")
                .bind(publication).bind(serde_json::to_value(&result).map_err(crate::error::internal)?).execute(db).await.map_err(crate::error::internal)?;
            return Err(Status::aborted("Shop changed since the last reception; synchronize before publishing again"));
        }
        if matches!(&payload.command, Command::Update { key, .. } if *key != result.key) { return Err(Status::data_loss("Shop returned the wrong publication record")); }
        if result.resource != resource { return Err(Status::data_loss("Shop returned the wrong publication resource")); }
        let shop_revision = model::number(result.revision.as_deref().ok_or_else(|| Status::data_loss("Shop omitted publication revision"))?)?;
        let mut tx = db.begin().await.map_err(crate::error::internal)?;
        sqlx::query("INSERT INTO eshop_records (schema_id, resource, shop_key, table_id, row_id, shop_revision, baseline, erp_revision)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (schema_id, table_id, row_id) DO UPDATE
            SET shop_key = EXCLUDED.shop_key, shop_revision = EXCLUDED.shop_revision, baseline = EXCLUDED.baseline, erp_revision = EXCLUDED.erp_revision")
            .bind(connection.schema).bind(resource).bind(&result.key).bind(table_id).bind(id).bind(shop_revision)
            .bind(serde_json::to_value(result.data.as_ref().map(|data| map.normalize(data)).transpose()?).map_err(crate::error::internal)?).bind(erp_revision)
            .execute(&mut *tx).await.map_err(crate::error::internal)?;
        sqlx::query("UPDATE eshop_publications SET state = 'applied', result = $2 WHERE id = $1")
            .bind(publication).bind(serde_json::to_value(result).map_err(crate::error::internal)?).execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        published += 1;
    }
    Ok(published)
}

pub(super) async fn recover(db: &DatabaseContext, profile: &str, role: &str, connection: &Connection) -> Result<i32, Status> {
    let pending: Vec<(String, i64)> = sqlx::query_as("SELECT resource, row_id FROM eshop_publications WHERE schema_id = $1 AND state = 'pending' ORDER BY id LIMIT 200")
        .bind(connection.schema).fetch_all(db).await.map_err(crate::error::internal)?;
    let mut recovered = 0;
    for (resource, row) in pending {
        recovered += publish(db, profile, role, connection, &resource, &[row.to_string()], true).await?;
    }
    Ok(recovered)
}
