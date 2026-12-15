use anyhow::Result;
use jiff::Timestamp;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use super::DocumentFormat;

#[derive(Clone, Debug)]
pub struct DocumentTemplateVersionInput {
    pub template_name: String,
    pub input_table_name: String,
    pub format: DocumentFormat,
    pub source_code: String,
    pub renderer_version: String,
    pub pdf_layout: Option<common::text_pdf::TextPdfLayout>,
    pub created_by: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct DocumentTemplateVersionRow {
    pub id: i64,
    pub template_id: i64,
    pub template_name: String,
    pub input_table_name: String,
    pub format: DocumentFormat,
    pub version: i32,
    pub source_code: String,
    pub source_sha256: String,
    pub renderer_version: String,
    pub pdf_layout: Option<common::text_pdf::TextPdfLayout>,
    pub created_by: Option<Uuid>,
    pub created_at: Timestamp,
}

#[derive(Clone, Debug)]
pub struct DocumentTemplateFieldBindingRow {
    pub field_path: String,
    pub collection_path: String,
    pub column_name: String,
    pub source_table_name: String,
    pub source_column_name: String,
    pub source_profile_name: String,
    pub source_table_definition_id: Option<i64>,
    pub(crate) source_tables: Vec<i64>,
}

pub(crate) async fn require_available(
    connection: &mut PgConnection,
    format: DocumentFormat,
) -> Result<()> {
    // Hold the selection lock until the operation's transaction completes.
    crate::capabilities::for_profile_on(connection, "global").await?;
    let enabled: bool =
        crate::catalog::repo::profile_modules::any_profile_selects(connection, format.module_id())
            .await?;
    if !enabled {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-bef1bc6e8385").into(),
        );
    }
    Ok(())
}

pub async fn register_document_template_version(
    db: &PgPool,
    input: DocumentTemplateVersionInput,
) -> Result<DocumentTemplateVersionRow> {
    let mut tx = db.begin().await?;
    require_available(&mut tx, input.format).await?;
    let version = register_on(&mut tx, input).await?;
    tx.commit().await?;
    Ok(version)
}

pub(crate) async fn register_on(
    connection: &mut PgConnection,
    input: DocumentTemplateVersionInput,
) -> Result<DocumentTemplateVersionRow> {
    let name = input.template_name.trim();
    if name.is_empty() || name.len() > 512 {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-20a746a01f96").into(),
        );
    }
    if input.source_code.is_empty() || input.source_code.len() > 1024 * 1024 {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f7ca67248a79").into(),
        );
    }
    input.format.fields(&input.source_code)?;
    input.format.validate_renderer(&input.renderer_version)?;
    validate_pdf_layout(input.format, input.pdf_layout.as_ref())?;
    let pdf_layout = input.pdf_layout.as_ref().map(sqlx::types::Json);
    let table = crate::table_definition::operations::post_table_definition::validate_table_identifier(
        &input.input_table_name,
        crate::table_definition::operations::post_table_definition::TableIdentifierKind::Reference { label: "Template input table" },
    )?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!(
            "{}:{}",
            input.format.module_id(),
            common::alias::canonical_table_name(name)
        ))
        .execute(&mut *connection)
        .await?;
    let existing = sqlx::query!(
        "SELECT id, input_table_name FROM doc_templates WHERE canonical_template_name = lower(btrim($1)) AND format = $2",
        name,
        input.format as _,
    ).fetch_optional(&mut *connection).await?;
    let template_id = match existing {
        Some(row) => {
            if row.input_table_name != table { return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-2d6acc5b3943").into()); }
            row.id
        }
        None => sqlx::query_scalar!(
            "INSERT INTO doc_templates (template_name, input_table_name, format, created_by) VALUES ($1, $2, $3, $4) RETURNING id",
            name, &table, input.format as _, input.created_by,
        ).fetch_one(&mut *connection).await?,
    };
    let hash = crate::digest::sha256_hex(input.source_code.as_bytes());
    let latest = sqlx::query!(
        r#"SELECT id, version, source_sha256, source_code, renderer_version,
                  pdf_layout AS "pdf_layout: sqlx::types::Json<common::text_pdf::TextPdfLayout>"
           FROM doc_versions WHERE template_id = $1 ORDER BY version DESC LIMIT 1"#,
        template_id,
    ).fetch_optional(&mut *connection).await?;
    if let Some(row) = &latest {
        if row.source_sha256 == hash
            && row.source_code == input.source_code
            && row.renderer_version == input.renderer_version
            && row.pdf_layout.as_ref().map(|value| &value.0) == input.pdf_layout.as_ref()
        {
            return get_on(connection, row.id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("Template version disappeared"));
        }
    }
    let version = latest
        .map(|row| row.version)
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-feb008e4324e"))?;
    let id: i64 = sqlx::query_scalar!(
        "INSERT INTO doc_versions (template_id, version, source_code, source_sha256, renderer_version, created_by, pdf_layout) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
        template_id, version, input.source_code, hash, &input.renderer_version, input.created_by, pdf_layout as _,
    )
        .fetch_one(&mut *connection).await?;
    get_on(connection, id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Inserted template version was not found"))
}

pub(crate) async fn get_on(
    connection: &mut PgConnection,
    id: i64,
) -> Result<Option<DocumentTemplateVersionRow>> {
    let row = sqlx::query_as!(
        TemplateVersionRecord,
        r#"SELECT version_row.id, version_row.template_id, version_row.version, version_row.source_code,
                  version_row.source_sha256, version_row.renderer_version,
                  version_row.pdf_layout AS "pdf_layout: sqlx::types::Json<common::text_pdf::TextPdfLayout>",
                  version_row.created_by, version_row.created_at AS "created_at: jiff_sqlx::Timestamp",
                  template.template_name, template.input_table_name, template.format AS "format: DocumentFormat"
           FROM doc_versions version_row
           JOIN doc_templates template ON template.id = version_row.template_id
           WHERE version_row.id = $1"#,
        id,
    )
    .fetch_optional(connection)
    .await?;
    Ok(row.map(decode))
}

pub async fn get_document_template_version(
    db: &PgPool,
    profile: &str,
    id: i64,
) -> Result<Option<DocumentTemplateVersionRow>> {
    let mut tx = db.begin().await?;
    let context = super::repo::profile_context(&mut tx, profile).await?;
    let version = get_on(&mut tx, id).await?;
    if version
        .as_ref()
        .is_some_and(|version| version.format != context.format)
    {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-009b753047c5").into(),
        );
    }
    tx.commit().await?;
    Ok(version)
}

pub async fn list_document_templates(
    db: &PgPool,
    format: DocumentFormat,
    search: &str,
    limit: i64,
) -> Result<Vec<DocumentTemplateVersionRow>> {
    let mut tx = db.begin().await?;
    require_available(&mut tx, format).await?;
    let rows = sqlx::query_as!(
        TemplateVersionRecord,
        r#"SELECT version_row.id, version_row.template_id, version_row.version, version_row.source_code,
                  version_row.source_sha256, version_row.renderer_version,
                  version_row.pdf_layout AS "pdf_layout: sqlx::types::Json<common::text_pdf::TextPdfLayout>",
                  version_row.created_by, version_row.created_at AS "created_at: jiff_sqlx::Timestamp",
                  template.template_name, template.input_table_name, template.format AS "format: DocumentFormat"
           FROM doc_templates template
           JOIN LATERAL (
               SELECT * FROM doc_versions candidate
               WHERE candidate.template_id = template.id ORDER BY candidate.version DESC LIMIT 1
           ) version_row ON TRUE
           WHERE template.format = $1 AND ($2 = '' OR template.template_name ILIKE '%' || $2 || '%')
           ORDER BY template.template_name LIMIT $3"#,
        format as _,
        search.trim(),
        limit.clamp(1, 1000),
    )
    .fetch_all(&mut *tx)
    .await?;
    let versions = rows.into_iter().map(decode).collect();
    tx.commit().await?;
    Ok(versions)
}

pub async fn list_enabled_document_templates(
    db: &PgPool,
    profile: &str,
) -> Result<Vec<DocumentTemplateVersionRow>> {
    let mut tx = db.begin().await?;
    let context = super::repo::profile_context(&mut tx, profile).await?;
    let rows = sqlx::query_as!(
        TemplateVersionRecord,
        r#"SELECT version_row.id, version_row.template_id, version_row.version, version_row.source_code,
                  version_row.source_sha256, version_row.renderer_version,
                  version_row.pdf_layout AS "pdf_layout: sqlx::types::Json<common::text_pdf::TextPdfLayout>",
                  version_row.created_by, version_row.created_at AS "created_at: jiff_sqlx::Timestamp",
                  template.template_name, template.input_table_name, template.format AS "format: DocumentFormat"
           FROM active_templates enabled
           JOIN doc_templates template ON template.id = enabled.template_id
           JOIN doc_versions version_row ON version_row.id = enabled.applied_template_version_id
           WHERE enabled.schema_id = $2 AND template.format = $1 ORDER BY template.template_name"#,
        context.format as _,
        context.schema_id,
    ).fetch_all(&mut *tx).await?;
    let versions = rows.into_iter().map(decode).collect();
    tx.commit().await?;
    Ok(versions)
}

pub async fn list_document_template_field_bindings(
    db: &PgPool,
    profile: &str,
    version: i64,
) -> Result<Vec<DocumentTemplateFieldBindingRow>> {
    let mut tx = db.begin().await?;
    let context = super::repo::profile_context(&mut tx, profile).await?;
    let rows = sqlx::query!(
        r#"SELECT binding.field_path, invoice_column.display_name,
                  COALESCE(source_table.table_name, '') AS "source_table!",
                  COALESCE(source_column.display_name, '') AS "source_column!",
                  COALESCE(source_profile.name, '') AS "source_profile!", binding.source_table_definition_id,
                  binding.source_column_definition_id
           FROM doc_bindings binding
           JOIN table_definition_columns invoice_column ON invoice_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table ON source_table.id = binding.source_table_definition_id
           LEFT JOIN schemas source_profile ON source_profile.id = source_table.schema_id
           LEFT JOIN table_definition_columns source_column ON source_column.id = binding.source_column_definition_id
           WHERE binding.schema_id = $2 AND binding.template_version_id = $1 ORDER BY binding.ordinal"#,
        version,
        context.schema_id,
    ).fetch_all(&mut *tx).await?;
    let mut bindings = Vec::with_capacity(rows.len());
    for row in rows {
        let field_path: String = row.field_path;
        let collection_path = common::typst_contract::collection_paths(&field_path)?
            .pop()
            .unwrap_or_default();
        let mut source_tables = Vec::new();
        if let (Some(table), Some(column)) = (row.source_table_definition_id, row.source_column_definition_id) {
            let first = super::repo::SourceColumn { table, column };
            let route = super::repo::linked_path(&mut tx, context.schema_id, &field_path, first).await?;
            source_tables.extend(route.iter().map(|source| source.table));
        }
        bindings.push(DocumentTemplateFieldBindingRow {
            field_path,
            collection_path,
            column_name: row.display_name,
            source_table_name: row.source_table,
            source_column_name: row.source_column,
            source_profile_name: row.source_profile,
            source_table_definition_id: row.source_table_definition_id,
            source_tables,
        });
    }
    tx.commit().await?;
    Ok(bindings)
}

struct TemplateVersionRecord {
    id: i64,
    template_id: i64,
    template_name: String,
    input_table_name: String,
    format: DocumentFormat,
    version: i32,
    source_code: String,
    source_sha256: String,
    renderer_version: String,
    pdf_layout: Option<sqlx::types::Json<common::text_pdf::TextPdfLayout>>,
    created_by: Option<Uuid>,
    created_at: jiff_sqlx::Timestamp,
}

fn decode(row: TemplateVersionRecord) -> DocumentTemplateVersionRow {
    DocumentTemplateVersionRow {
        id: row.id,
        template_id: row.template_id,
        template_name: row.template_name,
        input_table_name: row.input_table_name,
        format: row.format,
        version: row.version,
        source_code: row.source_code,
        source_sha256: row.source_sha256,
        renderer_version: row.renderer_version,
        pdf_layout: row.pdf_layout.map(|value| value.0),
        created_by: row.created_by,
        created_at: row.created_at.to_jiff(),
    }
}

pub(crate) fn validate_pdf_layout(
    format: DocumentFormat,
    layout: Option<&common::text_pdf::TextPdfLayout>,
) -> Result<(), tonic::Status> {
    if let Some(layout) = layout {
        let result = if format != DocumentFormat::PlainText {
            Err("PDF layout is only supported for text templates".to_string())
        } else {
            layout.validate()
        };
        result.map_err(pdf_layout_status)?;
    }
    Ok(())
}

pub(crate) fn pdf_layout_status(detail: String) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-text-pdf-layout-invalid",
        &[("detail0", detail)],
    )
}
