use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};

pub const ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME: &str = "enabled_document_templates";

const ENABLED_TEMPLATE_COLUMNS: [(&str, &str); 5] = [
    ("template_id", "BIGINT"),
    ("applied_template_version_id", "BIGINT"),
    ("template_name", "TEXT"),
    ("input_table_name", "TEXT"),
    ("root_table_definition_id", "BIGINT"),
];

pub(crate) async fn provision_enabled_document_templates_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    let profile = sqlx::query_as::<_, (String, String)>(
        r#"SELECT profile.name, namespace.nspname
           FROM schemas profile
           JOIN pg_class relation ON relation.oid = profile.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE profile.id = $1
           FOR UPDATE OF profile"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock profile metadata: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Profile ID {schema_id} was not found")))?;
    if profile.0 != profile_name {
        return Err(Status::failed_precondition(format!(
            "Profile ID {schema_id} is named '{}', not '{profile_name}'",
            profile.0
        )));
    }

    let present = sqlx::query_as::<_, (crate::table_definition::managed_table::ManagedTableKind, bool)>(
        "SELECT table_kind, deleted FROM table_definitions WHERE schema_id = $1 AND canonical_table_name = $2",
    ).bind(schema_id).bind(ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME)
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some((kind, deleted)) = present {
        if kind != ManagedTableKind::System || deleted {
            return Err(Status::failed_precondition("The enabled-document-template table conflicts with an existing definition"));
        }
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(qualified(profile_name, ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME))
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !exists { return Err(Status::failed_precondition("The enabled-document-template storage is missing")); }
        return Ok(());
    }

    create_managed_table(
        tx,
        &managed_enabled_templates_table(schema_id, profile_name),
    )
    .await?;

    let table = qualified(profile_name, ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME);
    let control_schema = quote_identifier(&profile.1);
    execute_ddl(
        tx,
        format!(
            r#"ALTER TABLE {table}
                   ALTER COLUMN template_id SET NOT NULL,
                   ALTER COLUMN applied_template_version_id SET NOT NULL,
                   ALTER COLUMN template_name SET NOT NULL,
                   ALTER COLUMN input_table_name SET NOT NULL,
                   ALTER COLUMN root_table_definition_id SET NOT NULL,
                   ALTER COLUMN created_at SET NOT NULL,
                   ADD CONSTRAINT enabled_document_templates_template_fk
                       FOREIGN KEY (template_id)
                       REFERENCES {control_schema}.document_templates(id)
                       ON DELETE RESTRICT,
                   ADD CONSTRAINT enabled_document_templates_applied_version_fk
                       FOREIGN KEY (applied_template_version_id)
                       REFERENCES {control_schema}.document_template_versions(id)
                       ON DELETE RESTRICT,
                   ADD CONSTRAINT enabled_document_templates_root_table_fk
                       FOREIGN KEY (root_table_definition_id)
                       REFERENCES {control_schema}.table_definitions(id)
                       ON DELETE RESTRICT,
                   ADD CONSTRAINT enabled_document_templates_template_unique UNIQUE (template_id),
                   ADD CONSTRAINT enabled_document_templates_name_unique UNIQUE (template_name),
                   ADD CONSTRAINT enabled_document_templates_not_deleted CHECK (deleted = FALSE)"#,
        ),
        "apply enabled invoice template behavior",
    )
    .await?;
    execute_ddl(
        tx,
        format!(
            "CREATE TRIGGER protect_enabled_document_template \
             BEFORE INSERT OR UPDATE OR DELETE ON {table} FOR EACH ROW \
             EXECUTE FUNCTION {control_schema}.protect_enabled_document_template('{schema_id}')"
        ),
        "protect enabled invoice templates",
    )
    .await?;

    Ok(())
}

fn managed_enabled_templates_table(
    schema_id: i64,
    profile_name: &str,
) -> ManagedTableDefinition {
    let stored_columns = ENABLED_TEMPLATE_COLUMNS
        .iter()
        .map(|(name, field_type)| ColumnDefinition {
            name: (*name).to_string(),
            field_type: (*field_type).to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
            required: true,
            linked_value: None,
        })
        .collect();
    let columns = ENABLED_TEMPLATE_COLUMNS
        .iter()
        .zip(1_i32..)
        .map(|((name, field_type), ordinal)| ManagedColumnDefinition {
            ordinal,
            display_name: (*name).to_string(),
            physical_name: (*name).to_string(),
            field_type: (*field_type).to_string(),
            rounding: MoneyRounding::None,
            currency: None,
            required: true,
            quantity_ledger: false,
            boolean_ledger: 0,
            generated_from_display_name: None,
            generated_role: None,
        })
        .collect();

    ManagedTableDefinition {
        schema_id,
        global: false,
        profile_name: profile_name.to_string(),
        table_name: ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME.to_string(),
        stored_columns,
        columns,
        indexes: vec!["template_name".to_string()],
        links: Vec::new(),
        row_display_columns: vec!["template_name".to_string()],
        table_kind: ManagedTableKind::System,
    }
}

async fn execute_ddl(
    tx: &mut Transaction<'_, Postgres>,
    sql: String,
    action: &str,
) -> Result<(), Status> {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to {action}: {error}")))?;
    Ok(())
}

pub(crate) fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_identifier(schema), quote_identifier(table))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
