use common::field_type::FieldType;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::cell::Cell;
use crate::db::DatabaseContext;
use crate::table_definition::models::{ColumnDeclaration, ExpandedColumn, companion_role};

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
        "SELECT id FROM sources WHERE schema_id = $1 AND deleted = FALSE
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
                if let Some(id) = crate::tables_data::operations::link_projections::link_row_id(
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
                    .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-47f27bf1b2c8"))?;
                if row
                    .try_get::<i64, _>("source_id")
                    .map_err(crate::error::internal)?
                    != *source_id
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-41b1a05c4f15",
                    ));
                }
                if Publication::parse(
                    &row.try_get::<String, _>("publication")
                        .map_err(crate::error::internal)?,
                )? == Publication::Retired
                {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-7c4488b48609",
                    ));
                }
            }
        }
        return Ok(());
    }
    if context.mutation == RowMutation::Delete {
        go_live(tx, context, &sources).await?;
        return Ok(());
    }
    let id = record_id(context)?;
    if tables::EDITABLE.contains(&name) {
        let row = records::read(&mut **tx, table_id, id, None).await?;
        let label = records::text(&row, "name")?;
        if label.trim().is_empty() || label.len() > 2048 || label.chars().any(char::is_control) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-de017c788231",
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
                     SELECT 1 FROM sources other JOIN sources current ON current.id = $2
                     WHERE other.schema_id = $1 AND other.id <> $2 AND other.deleted = FALSE
                       AND (other.entry_table_id = current.entry_table_id
                            OR other.assignment_table_id = current.entry_table_id
                            OR other.entry_table_id = current.assignment_table_id
                            OR other.assignment_table_id = current.assignment_table_id)
                 )",
            ).bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if duplicate {
                return Err(crate::i18n::status(
                    tonic::Code::AlreadyExists,
                    "server-e7d977f67771",
                ));
            }
        }
        tables::LISTS => {
            let row = sqlx::query("SELECT source_id, publication, valid_from, valid_until FROM price_lists WHERE schema_id = $1 AND id = $2")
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
                .map(|value| Publication::parse(&value.to_string()))
                .transpose()?;
            if should_publish(context.mutation, previous, publication) {
                let actor = context.actor_id.ok_or_else(|| {
                    crate::i18n::status(tonic::Code::Unauthenticated, "server-1db1f3296df5")
                })?;
                revisions::publish(tx, schema, id, actor).await?;
            } else if publication == Publication::Retired {
                revisions::withdraw(tx, schema, id).await?;
            }
        }
        tables::BINDINGS => {
            let binding = Binding::load(&mut **tx, schema, id).await?;
            let duplicate: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM price_links WHERE schema_id = $1 AND sale_table_id = $2 AND price_column_id = $3 AND id <> $4 AND deleted = FALSE AND enabled = TRUE)",
            ).bind(schema).bind(binding.table_id).bind(binding.price.id).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            let enabled: bool = sqlx::query_scalar(
                "SELECT enabled FROM price_links WHERE schema_id = $1 AND id = $2",
            )
            .bind(schema)
            .bind(id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            check_conversion_link(&mut **tx, context.table.profile_name, binding.price.id).await?;
            if enabled && duplicate {
                return Err(crate::i18n::status(
                    tonic::Code::AlreadyExists,
                    "server-4f8c6736ff8b",
                ));
            }
        }
        _ => {}
    }
    let sources_snapshot = sources.clone();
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
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-6a492c611252"))?;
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
    go_live(tx, context, &sources_snapshot).await?;
    Ok(())
}

/// Saved entries are live at once: the list is published if it was still a
/// draft, and a new revision captures its entries. A list left without entries
/// has nothing live until one is added again.
async fn go_live<O>(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, O>,
    sources: &[i64],
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    let table_id = context.table.table_definition_id;
    for source_id in sources {
        let source = PriceSource::load(&mut **tx, schema, *source_id).await?;
        if source.table_id != table_id {
            continue;
        }
        let mut lists = Vec::new();
        for row in [context.previous, context.changes].into_iter().flatten() {
            if let Some(value) = row.get(&source.list.physical) {
                if let Some(id) = crate::tables_data::operations::link_projections::link_row_id(
                    value,
                    &source.list.alias,
                )? {
                    lists.push(id);
                }
            }
        }
        lists.sort_unstable();
        lists.dedup();
        for list in lists {
            let publication: String = sqlx::query_scalar("SELECT publication FROM price_lists WHERE schema_id = $1 AND id = $2 AND deleted = FALSE FOR UPDATE")
                .bind(schema).bind(list).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            match Publication::parse(&publication)? {
                Publication::Retired => continue,
                Publication::Draft => {
                    sqlx::query("UPDATE price_lists SET publication = $3 WHERE schema_id = $1 AND id = $2")
                        .bind(schema).bind(list).bind(Publication::Published.as_str())
                        .execute(&mut **tx).await.map_err(crate::error::internal)?;
                }
                Publication::Published => {}
            }
            if source.entries(&mut **tx, list).await?.is_empty() {
                revisions::withdraw(tx, schema, list).await?;
            } else {
                let actor = context.actor_id.ok_or_else(|| {
                    crate::i18n::status(tonic::Code::Unauthenticated, "server-1db1f3296df5")
                })?;
                revisions::publish(tx, schema, list, actor).await?;
            }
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-386da9bd43d6",
            ));
        }
        let published: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM list_versions WHERE schema_id = $1 AND list_id = $2)")
            .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if published
            && (context.mutation == RowMutation::Delete
                || context
                    .changes
                    .and_then(|row| row.get("source_id"))
                    .is_some_and(|value| differs(previous.get("source_id"), value)))
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-9319bbaf237d",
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
                     OR EXISTS (SELECT 1 FROM price_links WHERE schema_id = $1 AND source_id = $2)",
            ).bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-2e9019accc65",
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
            let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM price_choices WHERE schema_id = $1 AND binding_id = $2)")
                .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-3e7d58febd3f",
                ));
            }
        }
    }
    if name == tables::POLICIES && context.mutation == RowMutation::Delete {
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM price_links WHERE schema_id = $1 AND policy_id = $2 AND deleted = FALSE)")
            .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-f19d0c14777b",
            ));
        }
    }
    Ok(())
}

/// Pricing reads its stored rows as canonical text, which is how a value
/// prints.
fn differs(previous: Option<&String>, value: &Cell) -> bool {
    previous.map(String::as_str).unwrap_or_default() != value.to_string()
}

fn record_id<O>(context: &RowContext<'_, O>) -> Result<i64, Status> {
    context
        .record_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-bf45234a5705"))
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

async fn check_conversion_link(
    connection: &mut sqlx::PgConnection,
    profile_name: &str,
    price_column_id: i64,
) -> Result<Option<(String, String, String)>, Status> {
    if !crate::capabilities::for_profile_on(&mut *connection, profile_name)
        .await?
        .contains("exchange_rates")
    {
        return Ok(None);
    }
    let (table_id, table_name, physical, display): (i64, String, String, String) = sqlx::query_as(
        "SELECT price.table_definition_id, definition.table_name, price.physical_name, price.display_name
         FROM table_definition_columns price
         JOIN table_definitions definition ON definition.id = price.table_definition_id
         WHERE price.id = $1",
    ).bind(price_column_id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection,
        table_id,
        &[],
    )
    .await
    .map_err(crate::error::internal)?;
    if columns.iter().any(|column| {
        column.generated_from_physical_column.as_deref() == Some(physical.as_str())
            && column.generated_role.as_deref() == Some(companion_role::CONVERSION)
    }) {
        return Ok(None);
    }
    let name = format!("{display} conversion");
    if columns.iter().any(|column| {
        common::alias::canonical_alias(&column.display_name) == common::alias::canonical_alias(&name)
    }) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-34c320955266",
            &[("v0", name)],
        ));
    }
    Ok(Some((table_name, display, name)))
}

pub(crate) async fn ensure_conversion_links(
    db: &DatabaseContext,
    profile_name: &str,
) -> Result<(), Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db).await;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let modules = crate::capabilities::for_profile_on(&mut *tx, profile_name).await?;
    if !modules.contains("pricing") || !modules.contains("exchange_rates") {
        return Ok(());
    }
    let prices: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT binding.price_column_id FROM price_links binding
         JOIN schemas profile ON profile.id = binding.schema_id
         WHERE profile.name = $1 AND binding.deleted = FALSE ORDER BY binding.price_column_id",
    ).bind(profile_name).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
    for price in prices {
        if let Some((table, display, name)) =
            check_conversion_link(&mut tx, profile_name, price).await?
        {
            crate::table_definition::operations::add_table_columns::add_generated_column(
                &mut tx,
                profile_name,
                &table,
                ExpandedColumn {
                    definition: ColumnDeclaration {
                        link_mode: common::proto::komp_ac::table_definition::LinkMode::Copied,
                        ..ColumnDeclaration::new(
                            name,
                            FieldType::Link(
                                crate::column_types::conversion::CONVERSIONS_TABLE.to_owned(),
                            ),
                        )
                    },
                    generated_from: Some(display),
                    generated_role: Some(companion_role::CONVERSION),
                },
            )
            .await?;
        }
    }
    schema_change.commit(tx).await.map_err(crate::error::internal)?;
    Ok(())
}
