//! An export has two independent formats. A missing layout or a failed
//! rendering leaves the other format and the invoice itself available.

use common::proto::kompress::einvoicing as api;
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};

use super::snapshot::{self, Snapshot};
use super::super::{format::Format, printed, service, storage};
use crate::documents::{self, attached, autogenerate::frozen};
use crate::modules::xml;

pub(super) struct Mapping {
    pub template: xml::service::Template,
    pub definition: xml::service::Mapping,
    pub format: Format,
    /// Why this invoice has no XML. The template then only reads the values
    /// for a standard document.
    pub refused: Option<Status>,
}

/// Selecting a layout for an archived invoice must never read today's type
/// code from the invoice table.
pub(super) async fn mapping(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    channel: &storage::Channel,
    record: i64,
    data: &Snapshot,
) -> Result<Mapping, Status> {
    let (definition, base) = xml::service::mapping_on(tx, schema, &channel.mapping).await?;
    if base.scopes[0].table_id != channel.table_id {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-postman-layout-source"));
    }
    let mut refused = None;
    let layout = if channel.layouts.is_empty() {
        channel.primary_layout()
    } else {
        let column = storage::type_column(&base)?;
        let code = data.tables.get(&channel.table_id).and_then(|rows| rows.get(&record))
            .and_then(|row| row.get(column)).ok_or_else(missing)?;
        channel.layout_for(code).unwrap_or_else(|error| {
            refused = Some(error);
            channel.primary_layout()
        })
    };
    let (definition, template) = if layout.mapping == channel.mapping {
        (definition, base)
    } else {
        let next = xml::service::mapping_on(tx, schema, &layout.mapping).await?;
        if next.1.scopes[0].table_id != channel.table_id
            || storage::type_column(&next.1)? != storage::type_column(&base)?
        {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-postman-layout-source"));
        }
        next
    };
    let (_, format) = storage::load_format(tx, &layout.format).await?;
    Ok(Mapping { template, definition, format, refused })
}

fn missing() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-outgoing-frozen-field")
}

pub(super) fn choose(
    templates: &[api::InvoiceTemplate],
    requested: Option<&api::InvoiceTemplate>,
) -> Result<api::InvoiceTemplate, Status> {
    let mut usable = templates.iter().filter(|template| template.may_use);
    if let Some(named) = requested {
        return usable.find(|candidate| candidate.template_revision_id == named.template_revision_id
            && candidate.profile_name == named.profile_name && candidate.template_name == named.template_name
            && candidate.format == named.format)
            .cloned().ok_or_else(|| crate::i18n::status(Code::FailedPrecondition, "server-printed-template"));
    }
    let only = usable.next().ok_or_else(|| crate::i18n::status(Code::FailedPrecondition, "server-outgoing-no-template"))?;
    if usable.next().is_some() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-outgoing-many-templates"));
    }
    Ok(only.clone())
}

pub(super) async fn template(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    table: i64,
    choice: &api::InvoiceTemplate,
) -> Result<frozen::Template, Status> {
    let attachment = attached::attached_to(tx, table).await?.into_iter()
        .find(|a| a.profile == choice.profile_name && a.template == choice.template_name
            && a.template_revision_id == choice.template_revision_id)
        .ok_or_else(|| crate::i18n::status(Code::FailedPrecondition, "server-printed-template"))?;
    frozen::template(tx, role, &attachment, table).await.map_err(documents::status)
}

pub(in crate::modules::einvoicing) fn missing_pdf(error: &Status) -> bool {
    use common::grpc_error::{DOCUMENT_RENDERER_BUSY_REASON, ERROR_REASON_METADATA_KEY};

    // Busy is a retry of the same review, never a choice to omit the PDF.
    if error.metadata().get(ERROR_REASON_METADATA_KEY).is_some_and(|reason| reason == DOCUMENT_RENDERER_BUSY_REASON) {
        return false;
    }
    super::unavailable(error) || error.code() == Code::DeadlineExceeded
}

async fn derived_xml(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: i64,
    record: i64,
    data: &Snapshot,
) -> Result<String, Status> {
    let schema = service::require_enabled(tx, profile).await?;
    let channel = storage::setup(tx, schema).await?;
    if table != channel.table_id {
        return Err(missing());
    }
    let current = mapping(tx, schema, &channel, record, data).await?;
    if let Some(error) = current.refused {
        return Err(error);
    }
    let (root, _) = snapshot::tree(data, table, record, &current.template)?;
    let xml = xml::service::render_snapshot(&current.definition, &current.template, &root)?;
    xml::parse(&xml)?;
    Ok(xml)
}

pub(in crate::modules::einvoicing) async fn render_missing(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    profile: &str,
    snapshot: &Value,
    requested: Option<&api::InvoiceTemplate>,
    files: &mut api::IssuedInvoiceFiles,
) -> Result<Option<frozen::Printable>, Status> {
    let table = snapshot["table"].as_i64().ok_or_else(missing)?;
    let record = snapshot["record"].as_i64().ok_or_else(missing)?;
    let data: Snapshot = serde_json::from_value(snapshot["data"].clone()).map_err(crate::error::data_loss)?;
    if files.xml.is_empty() {
        match derived_xml(tx, profile, table, record, &data).await {
            Ok(xml) => {
                files.xml = xml;
                files.derived_xml = true;
                files.xml_unavailable.clear();
            }
            Err(error) if super::unavailable(&error) => files.xml_unavailable = error.message().into(),
            Err(error) => return Err(error),
        }
    }
    if files.pdf.is_empty() {
        let year = snapshot["source_profile"].as_str().ok_or_else(missing)?;
        let result = async {
            files.templates = printed::templates(tx, role, table).await?.into_iter()
                .filter(|t| year.is_empty() || t.profile_name == year).collect();
            let choice = choose(&files.templates, requested)?;
            let plan = template(tx, role, table, &choice).await?;
            plan.prepare(&data, record).map_err(documents::status)
        }.await;
        match result {
            Ok(print) => return Ok(Some(print)),
            Err(error) if super::unavailable(&error) => files.pdf_unavailable = error.message().into(),
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}
