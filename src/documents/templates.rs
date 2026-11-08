use anyhow::Result;
use jiff::Timestamp;
use sqlx::{PgConnection, PgPool, Row};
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
}

pub(crate) async fn require_available(
    connection: &mut PgConnection,
    format: DocumentFormat,
) -> Result<()> {
    // Hold the selection lock until the operation's transaction completes.
    crate::capabilities::for_profile_on(connection, "global").await?;
    let enabled: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM profile_modules WHERE module_id = $1)")
            .bind(format.module_id())
            .fetch_one(connection)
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
    let existing: Option<(i64, String)> = sqlx::query_as(
        "SELECT id, input_table_name FROM doc_templates WHERE canonical_template_name = lower(btrim($1)) AND format = $2",
    ).bind(name).bind(input.format).fetch_optional(&mut *connection).await?;
    let template_id = match existing {
        Some((id, input_table)) => {
            if input_table != table { return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-2d6acc5b3943").into()); }
            id
        }
        None => sqlx::query_scalar::<_, i64>(
            "INSERT INTO doc_templates (template_name, input_table_name, format, created_by) VALUES ($1, $2, $3, $4) RETURNING id",
        ).bind(name).bind(&table).bind(input.format).bind(input.created_by).fetch_one(&mut *connection).await?,
    };
    let hash = crate::digest::sha256_hex(input.source_code.as_bytes());
    let latest: Option<(i64, i32, String, String, String, Option<sqlx::types::Json<common::text_pdf::TextPdfLayout>>)> = sqlx::query_as(
        "SELECT id, version, source_sha256, source_code, renderer_version, pdf_layout FROM doc_versions WHERE template_id = $1 ORDER BY version DESC LIMIT 1",
    ).bind(template_id).fetch_optional(&mut *connection).await?;
    if let Some((id, _, stored_hash, source, renderer, layout)) = &latest {
        if *stored_hash == hash
            && *source == input.source_code
            && *renderer == input.renderer_version
            && layout.as_ref().map(|value| &value.0) == input.pdf_layout.as_ref()
        {
            return get_on(connection, *id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("Template version disappeared"));
        }
    }
    let version = latest
        .map(|row| row.1)
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-feb008e4324e"))?;
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO doc_versions (template_id, version, source_code, source_sha256, renderer_version, created_by, pdf_layout) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
    ).bind(template_id).bind(version).bind(input.source_code).bind(hash).bind(&input.renderer_version).bind(input.created_by).bind(pdf_layout)
        .fetch_one(&mut *connection).await?;
    get_on(connection, id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Inserted template version was not found"))
}

pub(crate) async fn get_on(
    connection: &mut PgConnection,
    id: i64,
) -> Result<Option<DocumentTemplateVersionRow>> {
    let row = sqlx::query(
        r#"SELECT version_row.*, template.template_name, template.input_table_name, template.format
           FROM doc_versions version_row
           JOIN doc_templates template ON template.id = version_row.template_id
           WHERE version_row.id = $1"#,
    )
    .bind(id)
    .fetch_optional(connection)
    .await?;
    row.map(decode).transpose()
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
    let rows = sqlx::query(
        r#"SELECT version_row.*, template.template_name, template.input_table_name, template.format
           FROM doc_templates template
           JOIN LATERAL (
               SELECT * FROM doc_versions candidate
               WHERE candidate.template_id = template.id ORDER BY candidate.version DESC LIMIT 1
           ) version_row ON TRUE
           WHERE template.format = $1 AND ($2 = '' OR template.template_name ILIKE '%' || $2 || '%')
           ORDER BY template.template_name LIMIT $3"#,
    )
    .bind(format)
    .bind(search.trim())
    .bind(limit.clamp(1, 1000))
    .fetch_all(&mut *tx)
    .await?;
    let versions = rows.into_iter().map(decode).collect::<Result<_>>()?;
    tx.commit().await?;
    Ok(versions)
}

pub async fn list_enabled_document_templates(
    db: &PgPool,
    profile: &str,
) -> Result<Vec<DocumentTemplateVersionRow>> {
    let mut tx = db.begin().await?;
    let context = super::repo::profile_context(&mut tx, profile).await?;
    let rows = sqlx::query(
        r#"SELECT version_row.*, template.template_name, template.input_table_name, template.format
           FROM active_templates enabled
           JOIN doc_templates template ON template.id = enabled.template_id
           JOIN doc_versions version_row ON version_row.id = enabled.applied_template_version_id
           WHERE enabled.schema_id = $2 AND template.format = $1 ORDER BY template.template_name"#,
    ).bind(context.format).bind(context.schema_id).fetch_all(&mut *tx).await?;
    let versions = rows.into_iter().map(decode).collect::<Result<_>>()?;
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
    let rows = sqlx::query(
        r#"SELECT binding.field_path, invoice_column.display_name,
                  COALESCE(source_table.table_name, '') AS source_table,
                  COALESCE(source_column.display_name, '') AS source_column,
                  COALESCE(source_profile.name, '') AS source_profile, binding.source_table_definition_id
           FROM doc_bindings binding
           JOIN table_definition_columns invoice_column ON invoice_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table ON source_table.id = binding.source_table_definition_id
           LEFT JOIN schemas source_profile ON source_profile.id = source_table.schema_id
           LEFT JOIN table_definition_columns source_column ON source_column.id = binding.source_column_definition_id
           WHERE binding.schema_id = $2 AND binding.template_version_id = $1 ORDER BY binding.ordinal"#,
    ).bind(version).bind(context.schema_id).fetch_all(&mut *tx).await?;
    let bindings = rows
        .into_iter()
        .map(|row| {
            let field_path: String = row.try_get("field_path")?;
            let collection_path = common::typst_contract::collection_paths(&field_path)?
                .pop()
                .unwrap_or_default();
            Ok(DocumentTemplateFieldBindingRow {
                field_path,
                collection_path,
                column_name: row.try_get("display_name")?,
                source_table_name: row.try_get("source_table")?,
                source_column_name: row.try_get("source_column")?,
                source_profile_name: row.try_get("source_profile")?,
                source_table_definition_id: row.try_get("source_table_definition_id")?,
            })
        })
        .collect::<Result<_>>()?;
    tx.commit().await?;
    Ok(bindings)
}

fn decode(row: sqlx::postgres::PgRow) -> Result<DocumentTemplateVersionRow> {
    Ok(DocumentTemplateVersionRow {
        id: row.try_get("id")?,
        template_id: row.try_get("template_id")?,
        template_name: row.try_get("template_name")?,
        input_table_name: row.try_get("input_table_name")?,
        format: row.try_get("format")?,
        version: row.try_get("version")?,
        source_code: row.try_get("source_code")?,
        source_sha256: row.try_get("source_sha256")?,
        renderer_version: row.try_get("renderer_version")?,
        pdf_layout: row.try_get::<Option<sqlx::types::Json<common::text_pdf::TextPdfLayout>>, _>("pdf_layout")?.map(|value| value.0),
        created_by: row.try_get("created_by")?,
        created_at: row
            .try_get::<jiff_sqlx::Timestamp, _>("created_at")?
            .to_jiff(),
    })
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
