use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use anyhow::{Result, bail};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::HashSet;
use uuid::Uuid;

pub const DEFAULT_VERSION_WINDOW_MINUTES: i64 = 10;

macro_rules! snapshot_select_sql {
    ($prefix:literal) => {
        concat!(
            $prefix,
            " id,
              document_run_id,
              schema_id,
              source_records,
              template_version_id,
              data,
              data_sha256,
              change_kind,
              created_by,
              updated_by,
              version_number,
              created_at,
              updated_at,
              sealed_at"
        )
    };
    ($prefix:literal $suffix:literal) => {
        concat!(
            $prefix,
            " id,
              document_run_id,
              schema_id,
              source_records,
              template_version_id,
              data,
              data_sha256,
              change_kind,
              created_by,
              updated_by,
              version_number,
              created_at,
              updated_at,
              sealed_at",
            $suffix
        )
    };
}

#[derive(Debug, Clone)]
pub struct DocumentDataRunInput {
    pub schema_id: i64,
    pub created_by: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct DocumentDataRunRow {
    pub id: i64,
    pub schema_id: i64,
    pub created_by: Option<Uuid>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

#[derive(Debug, Clone)]
pub struct DocumentDataSnapshotInput {
    pub document_run_id: i64,
    pub schema_id: i64,
    pub source_records: Value,
    pub template_version_id: i64,
    pub data: Value,
    pub change_kind: DocumentDataChangeKind,
    pub changed_by: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum DocumentDataChangeKind {
    Generated,
    UserAdjustment,
}

impl From<DocumentDataChangeKind> for common::proto::komp_ac::document_data::DocumentDataChangeKind {
    fn from(value: DocumentDataChangeKind) -> Self {
        match value {
            DocumentDataChangeKind::Generated => Self::Generated,
            DocumentDataChangeKind::UserAdjustment => Self::UserAdjustment,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DocumentDataSnapshotRow {
    pub id: i64,
    pub document_run_id: i64,
    pub schema_id: i64,
    pub source_records: Value,
    pub template_version_id: i64,
    pub data: Value,
    pub data_sha256: String,
    pub change_kind: DocumentDataChangeKind,
    pub created_by: Option<Uuid>,
    pub updated_by: Option<Uuid>,
    pub version_number: i32,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub sealed_at: Option<Timestamp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotSaveAction {
    Created,
    Updated,
}

#[derive(Debug, Clone)]
pub struct SnapshotSaveResult {
    pub action: SnapshotSaveAction,
    pub snapshot: DocumentDataSnapshotRow,
}

#[derive(Debug, Clone)]
pub struct TypstTemplateVersionInput {
    pub template_name: String,
    pub input_table_name: String,
    pub source_code: String,
    pub typst_compiler_version: String,
    pub created_by: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct TypstTemplateVersionRow {
    pub id: i64,
    pub template_id: i64,
    pub template_name: String,
    pub input_table_name: String,
    pub version: i32,
    pub source_code: String,
    pub source_sha256: String,
    pub typst_compiler_version: String,
    pub created_by: Option<Uuid>,
    pub created_at: Timestamp,
}

#[derive(Debug, Clone)]
pub struct TypstTemplateFieldBindingRow {
    pub field_path: String,
    pub collection_path: String,
    pub column_name: String,
    pub source_table_name: String,
    pub source_column_name: String,
}

pub async fn list_typst_template_field_bindings(
    db: &PgPool,
    profile_name: &str,
    template_version_id: i64,
) -> Result<Vec<TypstTemplateFieldBindingRow>> {
    let rows = sqlx::query(
        r#"SELECT binding.field_path,
                  invoice_column.display_name,
                  COALESCE(source_table.table_name, ''),
                  COALESCE(source_column.display_name, '')
           FROM invoice_template_field_bindings binding
           JOIN schemas profile ON profile.id = binding.schema_id
           JOIN table_definition_columns invoice_column
             ON invoice_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table
             ON source_table.id = binding.source_table_definition_id
           LEFT JOIN table_definition_columns source_column
             ON source_column.id = binding.source_column_definition_id
           WHERE profile.name = $1
             AND binding.template_version_id = $2
           ORDER BY binding.ordinal"#,
    )
    .bind(profile_name)
    .bind(template_version_id)
    .fetch_all(db)
    .await?;
    rows.into_iter().map(|row| {
        let field_path: String = row.try_get(0)?;
        let mut collections = Vec::new();
        let mut path = Vec::new();
        for segment in field_path.split('.') {
            path.push(segment);
            if segment.ends_with("[]") { collections.push(path.join(".")); }
        }
        Ok(TypstTemplateFieldBindingRow {
            collection_path: collections.pop().unwrap_or_default(),
            field_path,
            column_name: row.try_get(1)?,
            source_table_name: row.try_get(2)?,
            source_column_name: row.try_get(3)?,
        })
    }).collect()
}

#[derive(Debug, Clone)]
pub struct GeneratedDocumentInput {
    pub schema_id: i64,
    pub profile_name: String,
    pub source_table_definition_id: i64,
    pub source_table_name: String,
    pub source_record_id: i64,
    pub source_records: Value,
    pub template_name: String,
    pub expected_template_version_id: i64,
    pub data: Value,
    pub created_by: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct GeneratedDocumentResult {
    pub template_version: TypstTemplateVersionRow,
    pub snapshot: DocumentDataSnapshotRow,
}

pub async fn register_typst_template_version(
    db: &PgPool,
    input: TypstTemplateVersionInput,
) -> Result<TypstTemplateVersionRow> {
    let mut tx = db.begin().await?;
    let result = register_typst_template_version_in_tx(&mut tx, input).await?;
    tx.commit().await?;
    Ok(result)
}

async fn register_typst_template_version_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    input: TypstTemplateVersionInput,
) -> Result<TypstTemplateVersionRow> {
    let template_name = input.template_name.trim();
    if template_name.is_empty() {
        bail!("template_name is required");
    }
    if input.source_code.is_empty() {
        bail!("Typst source is required");
    }
    let input_table_name =
        crate::table_definition::operations::post_table_definition::validate_table_identifier(
            &input.input_table_name,
            TableIdentifierKind::Reference { label: "Input table name" },
        )
        .map_err(|error| anyhow::anyhow!(error.message().to_string()))?;
    crate::table_definition::operations::create_invoice_template_table::parse_contract(
        &input.source_code,
    )
    .map_err(|error| anyhow::anyhow!(error.message().to_string()))?;
    let typst_compiler_version = input.typst_compiler_version.trim();
    if typst_compiler_version.is_empty() {
        bail!("Typst compiler version is required");
    }
    let source_sha256 = sha256_bytes(input.source_code.as_bytes());

    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(lower(btrim($1)), 0))")
    .bind(template_name)
    .execute(&mut **tx)
    .await?;

    let template = match sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT id, template_name, input_table_name
           FROM typst_templates
           WHERE canonical_template_name = lower(btrim($1))"#,
    )
    .bind(template_name)
    .fetch_optional(&mut **tx)
    .await?
    {
        Some(template) => template,
        None => {
            sqlx::query_as::<_, (i64, String, String)>(
                r#"INSERT INTO typst_templates
                       (template_name, input_table_name, created_by)
                   VALUES (btrim($1), btrim($2), $3)
                   RETURNING id, template_name, input_table_name"#,
            )
            .bind(template_name)
            .bind(&input_table_name)
            .bind(input.created_by)
            .fetch_one(&mut **tx)
            .await?
        }
    };
    if template.2 != input_table_name {
        bail!(
            "Template '{}' already uses input table '{}'",
            template.1,
            template.2
        );
    }

    let latest = sqlx::query(
        r#"
        SELECT version_row.id, version_row.template_id, template.template_name,
               template.input_table_name, version_row.version, version_row.source_code,
               version_row.source_sha256, version_row.typst_compiler_version,
               version_row.created_by, version_row.created_at
        FROM typst_template_versions version_row
        JOIN typst_templates template ON template.id = version_row.template_id
        WHERE version_row.template_id = $1
        ORDER BY version DESC
        LIMIT 1
        "#,
    )
    .bind(template.0)
    .fetch_optional(&mut **tx)
    .await?;

    if let Some(row) = latest.as_ref()
        && row.get::<String, _>("source_sha256") == source_sha256
        && row.get::<String, _>("source_code") == input.source_code
        && row.get::<String, _>("typst_compiler_version") == typst_compiler_version
    {
        let result = row_to_template_version(latest.expect("latest row exists"));
        return Ok(result);
    }
    let next_version = latest
        .as_ref()
        .map(|row| row.get::<i32, _>("version") + 1)
        .unwrap_or(1);
    let row = sqlx::query(
        r#"
        INSERT INTO typst_template_versions (
            template_id, version, source_code, source_sha256,
            typst_compiler_version, created_by
        )
        VALUES ($1, $2, $3, $4, btrim($5), $6)
        RETURNING id
        "#,
    )
    .bind(template.0)
    .bind(next_version)
    .bind(&input.source_code)
    .bind(source_sha256)
    .bind(typst_compiler_version)
    .bind(input.created_by)
    .fetch_one(&mut **tx)
    .await?;
    let version_id: i64 = row.get("id");
    get_typst_template_version_in_tx(tx, version_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Inserted Typst template version was not found"))
}

/// Verifies the profile enabled this template and that the primary source row
/// belongs to its installed table family, then atomically stores the immutable
/// global document against the newest template version.
pub async fn generate_document(
    db: &PgPool,
    input: GeneratedDocumentInput,
) -> Result<GeneratedDocumentResult> {
    if input.source_table_definition_id <= 0 || input.source_record_id <= 0 {
        bail!("The primary source record must have valid table and record IDs");
    }
    if !matches!(&input.source_records, Value::Array(records) if !records.is_empty()) {
        bail!("At least one source record is required");
    }

    let mut tx = db.begin().await?;
    let enabled_templates = super::provisioning::qualified(
        &input.profile_name,
        super::ENABLED_INVOICE_TEMPLATES_TABLE_NAME,
    );
    let enabled_sql = format!(
        "SELECT applied_template_version_id, root_table_definition_id \
         FROM {enabled_templates} \
         WHERE lower(btrim(template_name)) = lower(btrim($1))"
    );
    let enabled = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(enabled_sql))
        .bind(&input.template_name)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Typst template '{}' is not enabled for profile '{}'",
                input.template_name,
                input.profile_name
            )
        })?;
    if input.expected_template_version_id <= 0 {
        bail!("An expected invoice template version ID is required");
    }
    if enabled.0 != input.expected_template_version_id {
        bail!(
            "The enabled invoice template changed after it was loaded (expected version ID {}, current version ID {}). Reload the invoice before generating it",
            input.expected_template_version_id,
            enabled.0
        );
    }
    let stored_source_table = sqlx::query_scalar::<_, String>(
        r#"SELECT definition.table_name
           FROM table_definitions definition
           WHERE definition.id = $1
             AND definition.schema_id = $2
             AND definition.canonical_table_name = lower(btrim($3))
             AND (definition.id = $4 OR definition.root_table_definition_id = $4)
             AND definition.deleted = FALSE"#,
    )
    .bind(input.source_table_definition_id)
    .bind(input.schema_id)
    .bind(&input.source_table_name)
    .bind(enabled.1)
    .fetch_optional(&mut *tx)
    .await?;
    let stored_source_table = stored_source_table.ok_or_else(|| {
        anyhow::anyhow!("The primary source table does not belong to the document profile")
    })?;
    validate_document_source_records(
        &mut tx,
        input.schema_id,
        &input.profile_name,
        &input.source_records,
    )
    .await?;

    let template_version = get_typst_template_version_in_tx(&mut tx, enabled.0)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Profile's applied Typst template version was not found"))?;

    let document_run_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO document_data_runs (schema_id, created_by)
           VALUES ($1, $2)
           RETURNING id"#,
    )
    .bind(input.schema_id)
    .bind(input.created_by)
    .fetch_one(&mut *tx)
    .await?;
    let data_sha256 = sha256_json(&input.data)?;
    let snapshot = sqlx::query(snapshot_select_sql!(
        r#"INSERT INTO document_data_snapshots (
               document_run_id, schema_id, source_records, template_version_id,
               data, data_sha256, change_kind, created_by, updated_by, version_number
           ) VALUES ($1, $2, $3, $4, $5, $6, 'generated', $7, $7, 1)
           RETURNING "#
    ))
    .bind(document_run_id)
    .bind(input.schema_id)
    .bind(input.source_records)
    .bind(template_version.id)
    .bind(input.data)
    .bind(data_sha256)
    .bind(input.created_by)
    .fetch_one(&mut *tx)
    .await
    .map(row_to_snapshot)??;

    tx.commit().await?;
    Ok(GeneratedDocumentResult {
        template_version,
        snapshot,
    })
}

async fn validate_document_source_records(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    source_records: &Value,
) -> Result<()> {
    let records = source_records.as_array().ok_or_else(|| anyhow::anyhow!("Document source records must be an array"))?;
    let mut sources = records
        .iter()
        .map(|record| {
            let stored_profile = record.get("profile_name").and_then(Value::as_str).unwrap_or_default();
            let requested_table = record.get("table_name").and_then(Value::as_str).unwrap_or_default();
            let table_definition_id = record.get("table_def_id").and_then(Value::as_i64).unwrap_or_default();
            let record_id = record.get("record_id").and_then(Value::as_i64).unwrap_or_default();
            if stored_profile != profile_name || requested_table.trim().is_empty() || table_definition_id <= 0 || record_id <= 0 {
                bail!("Every invoice source must have a valid profile, table, table definition ID, and record ID");
            }
            Ok((table_definition_id, record_id, requested_table.to_string()))
        })
        .collect::<Result<Vec<_>>>()?;
    sources.sort_by(|left, right| (left.0, left.1).cmp(&(right.0, right.1)));
    let mut seen = HashSet::new();
    for (table_definition_id, record_id, requested_table) in sources {
        if !seen.insert((table_definition_id, record_id)) {
            bail!("Invoice source records must not contain duplicates");
        }
        let stored_table = sqlx::query_scalar::<_, String>(
            r#"SELECT table_name
               FROM table_definitions
               WHERE id = $1
                 AND schema_id = $2
                 AND canonical_table_name = lower(btrim($3))
                 AND deleted = FALSE
               FOR SHARE"#,
        )
        .bind(table_definition_id)
        .bind(schema_id)
        .bind(&requested_table)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Invoice source table '{profile_name}.{requested_table}' does not exist"))?;
        let qualified_table = super::provisioning::qualified(profile_name, &stored_table);
        let lock_sql = format!("SELECT id FROM {qualified_table} WHERE id = $1 AND deleted = FALSE FOR SHARE");
        if sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(lock_sql))
            .bind(record_id)
            .fetch_optional(&mut **tx)
            .await?
            .is_none()
        {
            bail!("Invoice source record '{profile_name}.{stored_table}' #{record_id} does not exist");
        }
    }
    Ok(())
}

pub async fn get_typst_template_version(
    db: &PgPool,
    id: i64,
) -> Result<Option<TypstTemplateVersionRow>> {
    let row = sqlx::query(
        r#"
        SELECT version_row.id, version_row.template_id, template.template_name,
               template.input_table_name, version_row.version, version_row.source_code,
               version_row.source_sha256, version_row.typst_compiler_version,
               version_row.created_by, version_row.created_at
        FROM typst_template_versions version_row
        JOIN typst_templates template ON template.id = version_row.template_id
        WHERE version_row.id = $1
        "#,
    )
    .bind(id)
    .fetch_optional(db)
    .await?;
    Ok(row.map(row_to_template_version))
}

pub async fn list_typst_templates(
    db: &PgPool,
    search: &str,
    limit: i64,
) -> Result<Vec<TypstTemplateVersionRow>> {
    let rows = sqlx::query(
        r#"SELECT version_row.id, version_row.template_id, template.template_name,
                  template.input_table_name, version_row.version, version_row.source_code,
                  version_row.source_sha256, version_row.typst_compiler_version,
                  version_row.created_by, version_row.created_at
           FROM typst_templates template
           JOIN LATERAL (
               SELECT *
               FROM typst_template_versions candidate
               WHERE candidate.template_id = template.id
               ORDER BY candidate.version DESC
               LIMIT 1
           ) version_row ON TRUE
           WHERE $1 = '' OR template.template_name ILIKE '%' || $1 || '%'
           ORDER BY template.template_name
           LIMIT $2"#,
    )
    .bind(search.trim())
    .bind(limit.clamp(1, 1000))
    .fetch_all(db)
    .await?;
    Ok(rows.into_iter().map(row_to_template_version).collect())
}

pub async fn list_enabled_typst_templates(
    db: &PgPool,
    profile_name: &str,
) -> Result<Vec<TypstTemplateVersionRow>> {
    let enabled = super::provisioning::qualified(
        profile_name,
        super::ENABLED_INVOICE_TEMPLATES_TABLE_NAME,
    );
    let sql = format!(
        r#"SELECT version_row.id, version_row.template_id, template.template_name,
                  template.input_table_name, version_row.version, version_row.source_code,
                  version_row.source_sha256, version_row.typst_compiler_version,
                  version_row.created_by, version_row.created_at
           FROM {enabled} enabled
           JOIN typst_templates template ON template.id = enabled.template_id
           JOIN typst_template_versions version_row
             ON version_row.id = enabled.applied_template_version_id
           ORDER BY template.template_name"#,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_all(db).await?;
    Ok(rows.into_iter().map(row_to_template_version).collect())
}

async fn get_typst_template_version_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
) -> Result<Option<TypstTemplateVersionRow>> {
    let row = sqlx::query(
        r#"SELECT version_row.id, version_row.template_id, template.template_name,
                  template.input_table_name, version_row.version, version_row.source_code,
                  version_row.source_sha256, version_row.typst_compiler_version,
                  version_row.created_by, version_row.created_at
           FROM typst_template_versions version_row
           JOIN typst_templates template ON template.id = version_row.template_id
           WHERE version_row.id = $1"#,
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(row_to_template_version))
}

pub async fn create_run(db: &PgPool, input: DocumentDataRunInput) -> Result<DocumentDataRunRow> {
    let row = sqlx::query(
        r#"
        INSERT INTO document_data_runs (schema_id, created_by)
        VALUES ($1, $2)
        RETURNING id, schema_id, created_by, created_at, updated_at
        "#,
    )
    .bind(input.schema_id)
    .bind(input.created_by)
    .fetch_one(db)
    .await?;

    Ok(row_to_run(row))
}

pub async fn save_snapshot_version(
    db: &PgPool,
    input: DocumentDataSnapshotInput,
) -> Result<SnapshotSaveResult> {
    save_snapshot_version_with_window(db, input, DEFAULT_VERSION_WINDOW_MINUTES).await
}

pub async fn save_snapshot_version_with_window(
    db: &PgPool,
    input: DocumentDataSnapshotInput,
    window_minutes: i64,
) -> Result<SnapshotSaveResult> {
    if !matches!(&input.source_records, Value::Array(records) if !records.is_empty()) {
        bail!("At least one source record is required");
    }
    let data_sha256 = sha256_json(&input.data)?;
    let mut tx = db.begin().await?;

    let latest = sqlx::query(
        r#"
        SELECT
            id,
            document_run_id,
            schema_id,
            source_records,
            template_version_id,
            data,
            data_sha256,
            change_kind,
            created_by,
            updated_by,
            version_number,
            created_at,
            updated_at,
            sealed_at
        FROM document_data_snapshots
        WHERE document_run_id = $1
        ORDER BY version_number DESC
        LIMIT 1
        FOR UPDATE
        "#,
    )
    .bind(input.document_run_id)
    .fetch_optional(&mut *tx)
    .await?;

    if input.change_kind == DocumentDataChangeKind::Generated && latest.is_some() {
        bail!("A generated document run cannot be generated again");
    }

    let can_update_latest = latest
        .as_ref()
        .map(|row| {
            let sealed_at: Option<jiff_sqlx::Timestamp> = row.get("sealed_at");
            let change_kind: DocumentDataChangeKind = row.try_get("change_kind")?;
            let updated_at: jiff_sqlx::Timestamp = row.get("updated_at");
            Ok::<_, sqlx::Error>(sealed_at.is_none()
                && change_kind == DocumentDataChangeKind::UserAdjustment
                && input.change_kind == DocumentDataChangeKind::UserAdjustment
                && Timestamp::now().duration_since(updated_at.to_jiff())
                    <= SignedDuration::from_mins(window_minutes))
        })
        .transpose()?
        .unwrap_or(false);

    let (action, snapshot) = if can_update_latest {
        let latest_id: i64 = latest.as_ref().map(|row| row.get("id")).unwrap_or_default();
        let row = sqlx::query(snapshot_select_sql!(
            r#"
            UPDATE document_data_snapshots
            SET
                schema_id = $2,
                source_records = $3,
                data = $4,
                data_sha256 = $5,
                change_kind = $6,
                updated_by = $7,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = $1
            RETURNING
            "#
        ))
        .bind(latest_id)
        .bind(input.schema_id)
        .bind(input.source_records)
        .bind(input.data)
        .bind(data_sha256)
        .bind(input.change_kind)
        .bind(input.changed_by)
        .fetch_one(&mut *tx)
        .await?;
        (SnapshotSaveAction::Updated, row_to_snapshot(row)?)
    } else {
        let next_version = latest
            .as_ref()
            .map(|row| row.get::<i32, _>("version_number") + 1)
            .unwrap_or(1);
        let row = sqlx::query(snapshot_select_sql!(
            r#"
            INSERT INTO document_data_snapshots (
                document_run_id,
                schema_id,
                source_records,
                template_version_id,
                data,
                data_sha256,
                change_kind,
                created_by,
                updated_by,
                version_number
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9)
            RETURNING
            "#
        ))
        .bind(input.document_run_id)
        .bind(input.schema_id)
        .bind(input.source_records)
        .bind(input.template_version_id)
        .bind(input.data)
        .bind(data_sha256)
        .bind(input.change_kind)
        .bind(input.changed_by)
        .bind(next_version)
        .fetch_one(&mut *tx)
        .await?;
        (SnapshotSaveAction::Created, row_to_snapshot(row)?)
    };

    sqlx::query(
        r#"
        UPDATE document_data_runs
        SET schema_id = $2, updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        "#,
    )
    .bind(input.document_run_id)
    .bind(input.schema_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(SnapshotSaveResult { action, snapshot })
}

pub async fn seal_snapshot(
    db: &PgPool,
    snapshot_id: i64,
    changed_by: Option<Uuid>,
) -> Result<DocumentDataSnapshotRow> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        UPDATE document_data_snapshots
        SET
            sealed_at = COALESCE(sealed_at, CURRENT_TIMESTAMP),
            updated_by = $2,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        RETURNING
        "#
    ))
    .bind(snapshot_id)
    .bind(changed_by)
    .fetch_one(db)
    .await?;

    row_to_snapshot(row)
}

pub async fn get_snapshot(db: &PgPool, id: i64) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(db)
    .await?;

    row.map(row_to_snapshot).transpose()
}

pub async fn list_snapshots_for_run(
    db: &PgPool,
    document_run_id: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let rows = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE document_run_id = $1 ORDER BY version_number DESC"
    ))
    .bind(document_run_id)
    .fetch_all(db)
    .await?;

    rows.into_iter().map(row_to_snapshot).collect()
}

pub async fn get_latest_snapshot_for_run(
    db: &PgPool,
    document_run_id: i64,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE document_run_id = $1 ORDER BY version_number DESC, updated_at DESC, id DESC LIMIT 1"
    ))
    .bind(document_run_id)
    .fetch_optional(db)
    .await?;

    row.map(row_to_snapshot).transpose()
}

pub async fn get_snapshot_version_for_run(
    db: &PgPool,
    document_run_id: i64,
    version_number: i32,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE document_run_id = $1 AND version_number = $2"
    ))
    .bind(document_run_id)
    .bind(version_number)
    .fetch_optional(db)
    .await?;

    row.map(row_to_snapshot).transpose()
}

pub async fn list_snapshots_for_record(
    db: &PgPool,
    table_def_id: i64,
    record_id: i64,
    limit: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let rows = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE source_records @> $1 ORDER BY updated_at DESC, id DESC LIMIT $2"
    ))
    .bind(json!([{ "table_def_id": table_def_id, "record_id": record_id }]))
    .bind(limit)
    .fetch_all(db)
    .await?;

    rows.into_iter().map(row_to_snapshot).collect()
}

pub async fn list_latest_document_archive_snapshots(
    db: &PgPool,
    schema_id: Option<i64>,
    template_name: Option<String>,
    source_profile_name: Option<String>,
    source_table_name: Option<String>,
    limit: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let rows = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        r#" FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY document_run_id
                    ORDER BY version_number DESC, updated_at DESC, id DESC
                ) AS latest_rank
            FROM document_data_snapshots
            WHERE ($1::BIGINT IS NULL OR schema_id = $1)
              AND ($2::TEXT IS NULL OR EXISTS (
                  SELECT 1
                  FROM typst_template_versions version_row
                  JOIN typst_templates template ON template.id = version_row.template_id
                  WHERE version_row.id = document_data_snapshots.template_version_id
                    AND template.canonical_template_name = lower(btrim($2))
              ))
              AND ($3::TEXT IS NULL OR source_records @> jsonb_build_array(
                  jsonb_build_object('profile_name', $3)
              ))
              AND ($4::TEXT IS NULL OR source_records @> jsonb_build_array(
                  jsonb_build_object('table_name', $4)
              ))
        ) latest
        WHERE latest_rank = 1
        ORDER BY updated_at DESC, id DESC
        LIMIT $5"#
    ))
    .bind(schema_id)
    .bind(template_name)
    .bind(source_profile_name)
    .bind(source_table_name)
    .bind(limit.max(1))
    .fetch_all(db)
    .await?;

    rows.into_iter().map(row_to_snapshot).collect()
}

fn row_to_run(row: sqlx::postgres::PgRow) -> DocumentDataRunRow {
    DocumentDataRunRow {
        id: row.get("id"),
        schema_id: row.get("schema_id"),
        created_by: row.get("created_by"),
        created_at: row.get::<jiff_sqlx::Timestamp, _>("created_at").to_jiff(),
        updated_at: row.get::<jiff_sqlx::Timestamp, _>("updated_at").to_jiff(),
    }
}

fn row_to_snapshot(row: sqlx::postgres::PgRow) -> Result<DocumentDataSnapshotRow> {
    Ok(DocumentDataSnapshotRow {
        id: row.get("id"),
        document_run_id: row.get("document_run_id"),
        schema_id: row.get("schema_id"),
        source_records: row.get("source_records"),
        template_version_id: row.get("template_version_id"),
        data: row.get("data"),
        data_sha256: row.get("data_sha256"),
        change_kind: row.try_get("change_kind")?,
        created_by: row.get("created_by"),
        updated_by: row.get("updated_by"),
        version_number: row.get("version_number"),
        created_at: row.get::<jiff_sqlx::Timestamp, _>("created_at").to_jiff(),
        updated_at: row.get::<jiff_sqlx::Timestamp, _>("updated_at").to_jiff(),
        sealed_at: row
            .get::<Option<jiff_sqlx::Timestamp>, _>("sealed_at")
            .map(|timestamp| timestamp.to_jiff()),
    })
}

fn row_to_template_version(row: sqlx::postgres::PgRow) -> TypstTemplateVersionRow {
    TypstTemplateVersionRow {
        id: row.get("id"),
        template_id: row.get("template_id"),
        template_name: row.get("template_name"),
        input_table_name: row.get("input_table_name"),
        version: row.get("version"),
        source_code: row.get("source_code"),
        source_sha256: row.get("source_sha256"),
        typst_compiler_version: row.get("typst_compiler_version"),
        created_by: row.get("created_by"),
        created_at: row.get::<jiff_sqlx::Timestamp, _>("created_at").to_jiff(),
    }
}

fn sha256_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn sha256_json(data: &Value) -> Result<String> {
    Ok(sha256_bytes(&serde_json::to_vec(data)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn snapshot_change_kind_storage_boundary(pool: PgPool) {
        for (text, kind) in [
            ("generated", DocumentDataChangeKind::Generated),
            ("user_adjustment", DocumentDataChangeKind::UserAdjustment),
        ] {
            let decoded = sqlx::query_scalar::<_, DocumentDataChangeKind>("SELECT $1::text")
                .bind(text).fetch_one(&pool).await.unwrap();
            assert_eq!(decoded, kind);
            let encoded = sqlx::query_scalar::<_, String>("SELECT $1::text")
                .bind(kind).fetch_one(&pool).await.unwrap();
            assert_eq!(encoded, text);
        }
        for text in ["", "Generated", "user-adjustment", "unknown"] {
            assert!(sqlx::query_scalar::<_, DocumentDataChangeKind>("SELECT $1::text")
                .bind(text).fetch_one(&pool).await.is_err());
        }
    }
}
