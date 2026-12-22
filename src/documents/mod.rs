pub(crate) mod autogenerate;
pub(crate) mod blueprint;
mod format;
pub mod grpc;
pub(crate) mod lifecycle;
mod repo;
pub mod table_definition;
pub(crate) mod tables;
mod templates;

pub use format::DocumentFormat;
pub const ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME: &str = "active_templates";
pub use repo::{
    DocumentDataChangeKind, DocumentDataSnapshotRow, DocumentState,
    FinalizeDocumentInput, finalize_document, refresh_document_draft, discard_document_draft,
    get_latest_snapshot_for_run, get_snapshot_version_for_run, list_documents,
    get_document_output,
};
pub(crate) use repo::{has_issued_invoice, invoice_revision_on, read_invoice_revision_on, issued_document_for_archive, status};
pub(crate) use autogenerate::render_invoice_xml;
pub use templates::{
    DocumentTemplateFieldBindingRow, DocumentTemplateVersionInput, DocumentTemplateVersionRow,
    get_document_template_version, list_document_template_field_bindings, list_document_templates,
    list_enabled_document_templates, register_document_template_version,
};
