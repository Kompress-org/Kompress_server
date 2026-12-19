use common::company_registry::{DIRECTORY_TABLE, registry_table};
use common::proto::kompress::companies::CompanySource;
use sqlx::PgConnection;
use tonic::Status;

use crate::catalog::shared::{table_resolution, table_source};

use super::{model::RecordIdentity, records};

pub(super) async fn canonical(
    connection: &mut PgConnection,
    identity: RecordIdentity,
) -> Result<RecordIdentity, Status> {
    let table = table_source::load(&mut *connection, identity.table_id).await?;
    if table.relation != DIRECTORY_TABLE {
        return Ok(identity);
    }
    let company = records::read(&mut *connection, identity.table_id, identity.row_id, None).await?;
    let source_text = records::text(&company, "source")?;
    let source = if source_text.is_empty() {
        Some(CompanySource::Manual)
    } else {
        source_text.parse::<i32>().ok().and_then(|value| CompanySource::try_from(value).ok())
    }
    .filter(|source| *source != CompanySource::Unspecified)
    .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-2cecf8170908"))?;
    // RPO and ARES mirrors live outside this database. The stable
    // directory identity survives renames and all accepted versions.
    if matches!(source, CompanySource::Manual | CompanySource::SlovakRpo | CompanySource::CzechAres) {
        return Ok(identity);
    }
    let source_id = records::text(&company, "source_id")?;
    let target_name = registry_table(source)
        .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-2cecf8170908"))?;
    let target =
        table_resolution::resolve_visible_table(&mut *connection, &table.schema, target_name)
            .await?;
    let storage = table_source::load(&mut *connection, target.table_definition_id).await?;
    let query = format!(
        "SELECT id FROM {} registry WHERE source = $1 AND source_id = $2",
        storage.read_sql()
    );
    let row_id = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(source as i32)
        .bind(source_id)
        .fetch_optional(connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-7bb435de28e6"))?;
    RecordIdentity::new(target.table_definition_id, row_id)
}
