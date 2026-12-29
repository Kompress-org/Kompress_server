//! The mapping for a received invoice is kept in the connections of each year.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use common::proto::kompress::einvoicing::{self as api, InvoiceMappingRequest};
use sqlx::{Acquire, AssertSqlSafe, PgConnection, Postgres, Transaction};
use tonic::{Code, Status};

use super::checklist::{self, links, tables};
use super::{received, service};
use crate::auth::rbac;
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::db::DatabaseContext;
use crate::error::database;
use crate::modules::accounting::periods::lifecycle;
use crate::modules::connect_tables::{self, Person, mapping};
use crate::tables_data::write_transaction;

struct Invoice {
    schema: i64,
    received: Vec<tables::Received>,
    links: Vec<mapping::Link>,
}

impl Invoice {
    async fn load(db: &mut PgConnection, request: &InvoiceMappingRequest) -> Result<Self, Status> {
        let schema = service::require_enabled(db, &request.profile_name).await?;
        let document = sqlx::query_scalar::<_, i64>(
            "SELECT kept.table_id FROM e_inbox inbox
             JOIN einvoicing_channels channel ON channel.id = inbox.channel_id
             JOIN xml_imports kept ON kept.id = inbox.import_id
             WHERE inbox.schema_id = $1 AND lower(channel.name) = lower($2)
               AND ($3 = 0 AND inbox.settled_at IS NOT NULL OR inbox.id = $3)
             ORDER BY inbox.received_at DESC, inbox.id DESC LIMIT 1",
        )
        .bind(schema)
        .bind(request.channel.trim())
        .bind(request.document)
        .fetch_optional(&mut *db)
        .await
        .map_err(database)?;
        let documents = match document {
            Some(id) => vec![id],
            None => sqlx::query_scalar(
                "SELECT table_id FROM xml_mappings WHERE schema_id = $1 AND lower(name) = lower($2)",
            )
            .bind(schema)
            .bind(received::INVOICE_MAPPING)
            .fetch_all(&mut *db)
            .await
            .map_err(database)?,
        };
        let received = tables::load(db, &documents).await?;
        let columns = links::columns(db, &received).await?;
        let mut links = Vec::new();
        for column in columns {
            for invoice in &received {
                if let Some(part) = invoice
                    .parts
                    .iter()
                    .find(|part| part.table == column.target)
                {
                    links.push(mapping::Link {
                        year: column.profile,
                        table: column.table,
                        back: column.id,
                        document: invoice.document,
                        row: column.target,
                        kind: part.kind,
                        path: part.links.clone(),
                    });
                    break;
                }
            }
        }
        Ok(Self {
            schema,
            received,
            links,
        })
    }

    async fn example(
        &self,
        db: &mut PgConnection,
        request: &InvoiceMappingRequest,
    ) -> Result<Option<(String, connect_tables::OpenRows)>, Status> {
        let Some(document) = self
            .received
            .first()
            .and_then(|invoice| invoice.parts.first())
        else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT inbox.id, COALESCE(inbox.invoice_number, '') FROM e_inbox inbox
             JOIN einvoicing_channels channel ON channel.id = inbox.channel_id
             JOIN xml_imports kept ON kept.id = inbox.import_id
             JOIN ({}) live ON live.row_id = kept.record_id
             WHERE inbox.schema_id = $1 AND lower(channel.name) = lower($2) AND kept.table_id = $3
               AND inbox.settled_at IS NOT NULL AND ($4 = 0 OR inbox.id = $4)
             ORDER BY inbox.received_at DESC, inbox.id DESC LIMIT 1",
            document.rows_sql()
        );
        let found = sqlx::query_as::<_, (i64, String)>(AssertSqlSafe(sql))
            .bind(self.schema)
            .bind(request.channel.trim())
            .bind(document.table)
            .bind(request.document)
            .fetch_optional(&mut *db)
            .await
            .map_err(database)?;
        let Some((id, number)) = found else {
            return Ok(None);
        };
        let rows = checklist::example_rows(db, id, request.year.trim()).await?;
        Ok(rows.map(|rows| (number, rows)))
    }
}

pub(super) async fn read(
    db: &DatabaseContext,
    person: &Person<'_>,
    request: &InvoiceMappingRequest,
) -> Result<api::InvoiceMapping, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let invoice = Invoice::load(&mut tx, request).await?;
    let profile = request.year.trim();
    let schema = require_data_scope(&mut *tx, profile).await?;
    let manager = rbac::may_manage_area(person.role, rbac::area::TABLE)?;
    let can_save = manager
        && crate::capabilities::for_schema_on(&mut tx, schema)
            .await?
            .contains(connect_tables::ID)
        && !lifecycle::year_closed(&mut tx, schema).await?;
    let example = {
        let mut part = tx.begin().await.map_err(database)?;
        let found = invoice
            .example(&mut part, request)
            .await
            .unwrap_or_default();
        part.rollback().await.map_err(database)?;
        found
    };
    let rows = example.as_ref().map(|(_, rows)| rows);
    let tables = mapping::read(
        &mut tx,
        person,
        profile,
        schema,
        &invoice.links,
        rows,
        manager,
    )
    .await?;
    Ok(api::InvoiceMapping {
        tables,
        can_save,
        example_number: example.map(|(number, _)| number).unwrap_or_default(),
    })
}

async fn change_year(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    links: &[mapping::Link],
    changes: &[api::MappingChange],
    chosen: Option<&mapping::Changes>,
) -> Result<mapping::Changes, Status> {
    let schema = require_data_scope(&mut **tx, profile).await?;
    let modules = crate::capabilities::for_schema_on(tx, schema).await?;
    if modules.contains("accounting") {
        lifecycle::lock_schema_periods_shared(tx, schema).await?;
    }
    if lifecycle::year_closed(tx, schema).await? {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-invoice-mapping-closed",
        ));
    }
    if !modules.contains(connect_tables::ID) {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-invoice-mapping-off",
        ));
    }
    mapping::save(tx, profile, schema, links, changes, chosen).await
}

pub(super) async fn save(
    db: &DatabaseContext,
    person: &Person<'_>,
    request: &InvoiceMappingRequest,
    changes: &[api::MappingChange],
) -> Result<api::SaveInvoiceMappingResponse, Status> {
    let profile = request.year.trim();
    let mut result = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let invoice = Invoice::load(&mut tx, request).await?;
        let chosen = change_year(&mut tx, profile, &invoice.links, changes, None).await?;
        let mut result = api::SaveInvoiceMappingResponse {
            years: vec![profile.to_owned()],
            ..Default::default()
        };
        let others = invoice
            .links
            .iter()
            .map(|link| link.year.as_str())
            .filter(|year| *year != profile)
            .collect::<BTreeSet<_>>();
        for year in others {
            let mut part = tx.begin().await.map_err(database)?;
            match change_year(&mut part, year, &invoice.links, changes, Some(&chosen)).await {
                Ok(_) => {
                    part.commit().await.map_err(database)?;
                    result.years.push(year.to_owned());
                }
                Err(error)
                    if matches!(
                        error.code(),
                        Code::InvalidArgument | Code::FailedPrecondition | Code::NotFound
                    ) =>
                {
                    part.rollback().await.map_err(database)?;
                    result.left_out.push(api::MappingLeftOut {
                        year: year.to_owned(),
                        reason: error.message().to_owned(),
                    });
                }
                Err(error) => return Err(error),
            }
        }
        tx.commit().await.map_err(database)?;
        Ok(result)
    })
    .await?;
    result.mapping = Some(read(db, person, request).await?);
    Ok(result)
}
