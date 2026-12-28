//! The company's own PDF of an invoice, from a text template that a profile
//! attached to the invoice table. It is issued with an accepted eFaktúra, or
//! alone, and then it closes the invoice and its source by itself.

mod issue;
mod law;
mod list;
mod suggestion;

pub(super) use issue::{after_acceptance, check, issue, remember};
pub(super) use list::{complete, page, source};
pub(super) use suggestion::of as suggestion;

use std::collections::BTreeMap;

use common::proto::kompress::einvoicing as api;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};

use super::storage;
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::documents::attached::{self, Attached, Issued};

fn refused(key: &'static str) -> Status {
    crate::i18n::status(Code::FailedPrecondition, key)
}

/// The tables the invoices of this server live in: the main tables of the
/// channels' XML mappings and the tables repeated below them.
pub(super) async fn tables(
    db: &mut PgConnection,
) -> Result<crate::capabilities::contracts::IssuedTables, Status> {
    let installed: bool =
        sqlx::query_scalar("SELECT to_regclass('einvoicing_channels') IS NOT NULL")
            .fetch_one(&mut *db)
            .await
            .map_err(crate::error::database)?;
    if !installed {
        return Ok(Default::default());
    }
    let rows = sqlx::query_as::<_, (i64, bool)>(
        "WITH used AS (SELECT mapping_id AS id FROM einvoicing_channels UNION SELECT mapping_id FROM einvoicing_channel_layouts)
         SELECT table_id, TRUE FROM xml_mappings WHERE id IN (SELECT id FROM used)
         UNION SELECT repeat_table_id, FALSE FROM xml_mapping_nodes
         WHERE mapping_id IN (SELECT id FROM used) AND repeat_table_id IS NOT NULL",
    )
    .fetch_all(db)
    .await
    .map_err(crate::error::database)?;
    let mut tables = crate::capabilities::contracts::IssuedTables::default();
    for (id, root) in rows {
        if root {
            &mut tables.roots
        } else {
            &mut tables.lists
        }
        .insert(id);
    }
    Ok(tables)
}

fn printed(issued: Issued) -> api::PrintedInvoice {
    api::PrintedInvoice {
        profile_name: issued.profile,
        document_id: issued.run,
        version_number: issued.revision,
        template_name: issued.template,
        issued_at: issued.at.to_jiff().to_string(),
    }
}

/// Where an invoice comes from and what it can be printed with.
#[derive(Clone, Default)]
pub(super) struct Offer {
    pub source_profile: String,
    pub templates: Vec<api::InvoiceTemplate>,
}

/// An invoice that follows a record belongs to the profile of that record, so
/// a second year with the same invoice table offers only its own templates.
pub(super) async fn offers(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    table: i64,
    records: &[i64],
) -> Result<BTreeMap<i64, Offer>, Status> {
    let mut templates = Vec::new();
    for attached in attached::attached_to(tx, table).await? {
        let may_use = attached::may_use(tx, role, &attached, table).await?;
        let Attached {
            profile,
            template,
            version,
            ..
        } = attached;
        templates.push(api::InvoiceTemplate {
            profile_name: profile,
            template_name: template,
            template_version_id: version,
            may_use,
        });
    }
    let made = crate::capabilities::registry()
        .made_rows(tx, table, records)
        .await?
        .rows;
    let sources = made.values().map(|row| row.source.0).collect::<Vec<_>>();
    let profiles: BTreeMap<i64, String> = sqlx::query_as(
        "SELECT t.id, s.name FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE t.id = ANY($1) AND NOT t.is_global",
    )
    .bind(sources)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::database)?
    .into_iter()
    .collect();
    let offer = |record: &i64| {
        let source_profile = made
            .get(record)
            .and_then(|row| profiles.get(&row.source.0))
            .cloned()
            .unwrap_or_default();
        let own = |template: &&api::InvoiceTemplate| {
            source_profile.is_empty() || template.profile_name == source_profile
        };
        let templates = templates.iter().filter(own).cloned().collect();
        (
            *record,
            Offer {
                source_profile,
                templates,
            },
        )
    };
    Ok(records.iter().map(offer).collect())
}

/// The template the person named, or the only one they can use.
async fn choose(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    table: i64,
    record: i64,
    named: Option<&api::InvoiceTemplate>,
) -> Result<Option<api::InvoiceTemplate>, Status> {
    let offer = offers(tx, role, table, &[record])
        .await?
        .remove(&record)
        .unwrap_or_default();
    let mut usable = offer
        .templates
        .into_iter()
        .filter(|template| template.may_use);
    if let Some(named) = named {
        let same = |template: &api::InvoiceTemplate| {
            (
                &template.profile_name,
                &template.template_name,
                template.template_version_id,
            ) == (
                &named.profile_name,
                &named.template_name,
                named.template_version_id,
            )
        };
        return usable
            .find(same)
            .map(Some)
            .ok_or_else(|| refused("server-printed-template"));
    }
    let first = usable.next();
    if usable.next().is_some() {
        return Err(refused("server-printed-choose-template"));
    }
    Ok(first)
}

/// Settles before a send which template the PDF will be issued with.
pub(super) async fn for_sending(
    db: &DatabaseContext,
    role: &str,
    request: &api::SendDocumentRequest,
) -> Result<Option<api::InvoiceTemplate>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = super::service::require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::load_channel(&mut tx, schema, &request.channel).await?;
    let chosen = choose(
        &mut tx,
        role,
        channel.table_id,
        request.record_id,
        request.template.as_ref(),
    )
    .await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(chosen)
}

/// The rights that sending and issuing ask for: changing the invoice and
/// reading everything any of its layouts takes.
pub(super) async fn may_act(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    schema: i64,
    channel: &storage::Channel,
) -> Result<bool, Status> {
    let mut wanted = vec![(channel.table_id, action::UPDATE)];
    for mapping in std::iter::once(&channel.mapping)
        .chain(channel.layouts.iter().map(|layout| &layout.mapping))
    {
        let (_, template) = crate::modules::xml::service::mapping_on(tx, schema, mapping).await?;
        for scope in &template.scopes {
            wanted.push((scope.table_id, action::READ));
            wanted.extend(
                scope
                    .linked
                    .iter()
                    .map(|(_, table)| (table.id, action::READ)),
            );
        }
    }
    wanted.sort_unstable();
    wanted.dedup();
    for (table, action) in wanted {
        match rbac::authorize_catalogue_on(tx, role, table, action).await {
            Ok(()) => {}
            Err(error) if error.code() == Code::PermissionDenied => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}
