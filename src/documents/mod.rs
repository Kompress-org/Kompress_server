pub mod grpc;
mod repo;
mod templates;
pub mod table_definition;
mod format;
pub(crate) mod lifecycle;
pub(crate) mod blueprint;
pub(crate) mod tables;

pub use format::DocumentFormat;
pub const ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME: &str = "enabled_document_templates";
pub use repo::{
    DocumentDataChangeKind, DocumentDataSnapshotInput, DocumentDataSnapshotRow, DocumentState,
    GeneratedDocumentInput, GeneratedDocumentResult, FinalizeDocumentInput, ArchivedDocumentRow,
    generate_document, save_snapshot_version, finalize_document, get_archived_document,
    get_latest_snapshot_for_run, get_snapshot_version_for_run, list_documents, render_text_document,
};
pub use templates::{
    DocumentTemplateVersionInput, DocumentTemplateVersionRow, DocumentTemplateFieldBindingRow,
    register_document_template_version, get_document_template_version,
    list_document_templates, list_enabled_document_templates, list_document_template_field_bindings,
};
