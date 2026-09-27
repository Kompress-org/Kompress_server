use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use super::assignments::AssignmentSource;
use super::binding::Binding;
use super::model::{PriceListRevision, Publication, Validity};
use super::source::PriceSource;
use super::{binding, engine, records, revisions, tables};

pub(super) async fn lock(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('pricing-profile:' || $1::TEXT, 0))",
    )
    .bind(schema_id.to_string())
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    let table_id = context.table.table_definition_id;
    let name = context.table.table_name;
    let sources = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM pricing_sources WHERE schema_id = $1 AND deleted = FALSE
           AND (entry_table_id = $2 OR assignment_table_id = $2) ORDER BY id",
    )
    .bind(schema)
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !tables::EDITABLE.contains(&name) && sources.is_empty() {
        return Ok(());
    }
    if phase == RowPhase::BeforeWrite {
        lock(tx, schema).await?;
        before(tx, context).await?;
        for source_id in &sources {
            let source = PriceSource::load(&mut **tx, schema, *source_id).await?;
            if source.table_id != table_id {
                continue;
            }
            let mut lists = Vec::new();
            if context.mutation != RowMutation::Insert {
                let previous =
                    records::read(&mut **tx, table_id, record_id(context)?, None).await?;
                lists.push(records::id(&previous, &source.list.physical)?);
            }
            if let Some(value) = context
                .changes
                .and_then(|row| row.get(&source.list.physical))
            {
                if let Some(id) = crate::tables_data::operations::link_projections::proto_i64(
                    value,
                    &source.list.alias,
                )? {
                    lists.push(id);
                }
            }
            lists.sort_unstable();
            lists.dedup();
            for list in lists {
                let row = sqlx::query("SELECT source_id, publication FROM price_lists WHERE schema_id = $1 AND id = $2 AND deleted = FALSE")
                    .bind(schema).bind(list).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
                    .ok_or_else(|| Status::invalid_argument("Choose a price list from this profile"))?;
                if row
                    .try_get::<i64, _>("source_id")
                    .map_err(crate::error::internal)?
                    != *source_id
                {
                    return Err(Status::invalid_argument(
                        "Price list and entry table must use the same pricing source",
                    ));
                }
                if Publication::parse(
                    &row.try_get::<String, _>("publication")
                        .map_err(crate::error::internal)?,
                )? != Publication::Draft
                {
                    return Err(Status::failed_precondition(
                        "Switch the price list to draft before changing its entries; published prices remain saved",
                    ));
                }
            }
        }
        return Ok(());
    }
    if context.mutation == RowMutation::Delete {
        return Ok(());
    }
    let id = record_id(context)?;
    if tables::EDITABLE.contains(&name) {
        let row = records::read(&mut **tx, table_id, id, None).await?;
        let label = records::text(&row, "name")?;
        if label.trim().is_empty() || label.len() > 2048 || label.chars().any(char::is_control) {
            return Err(Status::invalid_argument(
                "Enter a pricing name containing at most 2048 printable bytes",
            ));
        }
    }
    match name {
        tables::POLICIES => {
            binding::load_policy(&mut **tx, schema, id, None).await?;
        }
        tables::SOURCES => {
            let source = PriceSource::load(&mut **tx, schema, id).await?;
            if let Some(assignments) = AssignmentSource::load(&mut **tx, schema, &source).await? {
                assignments.read(&mut **tx, schema, id).await?;
            }
            let duplicate: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pricing_sources other JOIN pricing_sources current ON current.id = $2
                     WHERE other.schema_id = $1 AND other.id <> $2 AND other.deleted = FALSE
                       AND (other.entry_table_id = current.entry_table_id
                            OR other.assignment_table_id = current.entry_table_id
                            OR other.entry_table_id = current.assignment_table_id
                            OR other.assignment_table_id = current.assignment_table_id)
                 )",
            ).bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if duplicate {
                return Err(Status::already_exists(
                    "A table can belong to only one pricing source",
                ));
            }
        }
        tables::LISTS => {
            let row = sqlx::query("SELECT source_id, publication, valid_from::TEXT, valid_until::TEXT FROM price_lists WHERE schema_id = $1 AND id = $2")
                .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            PriceSource::load(
                &mut **tx,
                schema,
                row.try_get("source_id").map_err(crate::error::internal)?,
            )
            .await?;
            Validity {
                from: super::source::read_date(&row, "valid_from")?,
                until: super::source::read_date(&row, "valid_until")?,
            }
            .validate()?;
            let publication = Publication::parse(
                &row.try_get::<String, _>("publication")
                    .map_err(crate::error::internal)?,
            )?;
            let previous = context
                .previous
                .and_then(|row| row.get("publication"))
                .map(|value| Publication::parse(value))
                .transpose()?;
            if should_publish(context.mutation, previous, publication) {
                let actor = context.actor_id.ok_or_else(|| {
                    Status::unauthenticated("Publishing prices requires an authenticated actor")
                })?;
                revisions::publish(tx, schema, id, actor).await?;
            } else if publication == Publication::Retired {
                revisions::withdraw(tx, schema, id).await?;
            }
        }
        tables::BINDINGS => {
            let binding = Binding::load(&mut **tx, schema, id).await?;
            let duplicate: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pricing_bindings WHERE schema_id = $1 AND sale_table_id = $2 AND price_column_id = $3 AND id <> $4 AND deleted = FALSE AND enabled = TRUE)",
            ).bind(schema).bind(binding.table_id).bind(binding.price.id).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            let enabled: bool = sqlx::query_scalar(
                "SELECT enabled FROM pricing_bindings WHERE schema_id = $1 AND id = $2",
            )
            .bind(schema)
            .bind(id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if enabled && duplicate {
                return Err(Status::already_exists(
                    "Only one enabled pricing binding can write this price column",
                ));
            }
        }
        _ => {}
    }
    for source_id in sources {
        let source = PriceSource::load(&mut **tx, schema, source_id).await?;
        if source.table_id == table_id {
            let row = records::read(&mut **tx, table_id, id, None).await?;
            let list_id = records::id(&row, &source.list.physical)?;
            let entry = source
                .entries(&mut **tx, list_id)
                .await?
                .into_iter()
                .find(|entry| entry.id == id)
                .ok_or_else(|| Status::data_loss("Saved price entry is unavailable"))?;
            engine::validate_revision(&PriceListRevision {
                list_id,
                revision: 1,
                publication: Publication::Draft,
                currency: source.currency()?.to_owned(),
                validity: Validity::default(),
                entries: vec![entry],
            })?;
        } else if let Some(assignments) = AssignmentSource::load(&mut **tx, schema, &source).await?
        {
            assignments.read(&mut **tx, schema, source_id).await?;
        }
    }
    Ok(())
}

async fn before<O>(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    if context.mutation == RowMutation::Insert {
        return Ok(());
    }
    let schema = context.table.schema_id;
    let id = record_id(context)?;
    let name = context.table.table_name;
    if name == tables::LISTS {
        let previous =
            records::read(&mut **tx, context.table.table_definition_id, id, None).await?;
        let state = Publication::parse(records::text(&previous, "publication")?)?;
        let substantive = context.changes.is_some_and(|changes| {
            changes.iter().any(|(field, value)| {
                !matches!(field.as_str(), "publication" | "name")
                    && differs(previous.get(field), value)
            })
        });
        if state != Publication::Draft && substantive {
            return Err(Status::failed_precondition(
                "Switch the price list to draft in a separate save before editing its configuration",
            ));
        }
        let published: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pricing_list_revisions WHERE schema_id = $1 AND list_id = $2)")
            .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if published
            && (context.mutation == RowMutation::Delete
                || context
                    .changes
                    .and_then(|row| row.get("source_id"))
                    .is_some_and(|value| differs(previous.get("source_id"), value)))
        {
            return Err(Status::failed_precondition(
                "Published lists retain their source and history; retire the list instead",
            ));
        }
    }
    if name == tables::SOURCES {
        let previous =
            records::read(&mut **tx, context.table.table_definition_id, id, None).await?;
        let structural = context.mutation == RowMutation::Delete
            || context.changes.is_some_and(|row| {
                row.iter()
                    .any(|(field, value)| field != "name" && differs(previous.get(field), value))
            });
        if structural {
            let used: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM price_lists WHERE schema_id = $1 AND source_id = $2)
                     OR EXISTS (SELECT 1 FROM pricing_bindings WHERE schema_id = $1 AND source_id = $2)",
            ).bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used {
                return Err(Status::failed_precondition(
                    "Pricing source mappings are in use; create a new source for different mappings",
                ));
            }
        }
    }
    if name == tables::BINDINGS {
        let previous =
            records::read(&mut **tx, context.table.table_definition_id, id, None).await?;
        let changes_identity = context.changes.is_some_and(|changes| {
            ["sale_table_id", "price_column_id"].iter().any(|field| {
                changes
                    .get(*field)
                    .is_some_and(|value| differs(previous.get(*field), value))
            })
        });
        if changes_identity {
            let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pricing_decisions WHERE schema_id = $1 AND binding_id = $2)")
                .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used {
                return Err(Status::failed_precondition(
                    "This binding has saved price history; create a new binding to target a different sale table or price column",
                ));
            }
        }
    }
    if name == tables::POLICIES && context.mutation == RowMutation::Delete {
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pricing_bindings WHERE schema_id = $1 AND policy_id = $2 AND deleted = FALSE)")
            .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(Status::failed_precondition(
                "This policy is used by pricing bindings; change those bindings before deleting it",
            ));
        }
    }
    Ok(())
}

fn differs(previous: Option<&String>, value: &prost_types::Value) -> bool {
    use prost_types::value::Kind;
    match &value.kind {
        None | Some(Kind::NullValue(_)) => previous.is_some_and(|value| !value.is_empty()),
        Some(Kind::StringValue(value)) => previous != Some(value),
        Some(Kind::BoolValue(value)) => {
            previous.map(String::as_str) != Some(if *value { "true" } else { "false" })
        }
        Some(Kind::NumberValue(value)) => previous != Some(&value.to_string()),
        _ => true,
    }
}

fn record_id<O>(context: &RowContext<'_, O>) -> Result<i64, Status> {
    context
        .record_id
        .ok_or_else(|| Status::internal("Pricing row identity is missing"))
}

pub(super) fn should_publish(
    mutation: RowMutation,
    previous: Option<Publication>,
    current: Publication,
) -> bool {
    current == Publication::Published
        && match mutation {
            RowMutation::Insert => true,
            RowMutation::Update => {
                previous.is_some_and(|previous| previous != Publication::Published)
            }
            RowMutation::Delete => false,
        }
}
