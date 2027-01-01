pub(crate) mod attached;
pub(crate) mod autogenerate;
pub(crate) mod blueprint;
mod format;
pub(crate) mod issue;
pub(crate) mod stored_sources;
pub mod grpc;
pub(crate) mod lifecycle;
mod rendering;
mod repo;
pub mod table_definition;
pub(crate) mod tables;
mod templates;

pub use format::DocumentFormat;
pub use rendering::run_render_worker;
pub const ID: &str = "documents";
pub const ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME: &str = "active_templates";
pub use repo::{
    DocumentDataChangeKind, DocumentDataSnapshotRow, DocumentState,
    DocumentRevisionInput, issue_document, refresh_document_draft, undo_document_template_change,
    get_latest_snapshot_for_run, get_snapshot_revision_for_run, list_documents,
    get_document_output,
};
pub(crate) use repo::{issued_document_for_archive, status};
pub use templates::{
    DocumentTemplateFieldBindingRow, DocumentTemplateRevisionInput, DocumentTemplateRevisionRow,
    get_document_template_revision, list_document_template_field_bindings, list_document_templates,
    list_enabled_document_templates, register_document_template_revision,
};
