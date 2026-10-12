pub(crate) mod blueprint;
mod format;
pub mod grpc;
pub(crate) mod lifecycle;
mod repo;
pub mod table_definition;
pub(crate) mod tables;
mod templates;

pub use format::DocumentFormat;
pub const ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME: &str = "enabled_document_templates";
pub use repo::{
    ArchivedDocumentRow, DocumentDataChangeKind, DocumentDataSnapshotInput,
    DocumentDataSnapshotRow, DocumentState, FinalizeDocumentInput, GeneratedDocumentInput,
    GeneratedDocumentResult, finalize_document, generate_document, get_archived_document,
    get_latest_snapshot_for_run, get_snapshot_version_for_run, list_documents,
    render_text_document, save_snapshot_version,
};
pub use templates::{
    DocumentTemplateFieldBindingRow, DocumentTemplateVersionInput, DocumentTemplateVersionRow,
    get_document_template_version, list_document_template_field_bindings, list_document_templates,
    list_enabled_document_templates, register_document_template_version,
};
