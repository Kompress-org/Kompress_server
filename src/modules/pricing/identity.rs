use common::proto::komp_ac::companies::{CompanyDirectory, CompanySource};
use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::{table_resolution, table_source};

use super::{model::RecordIdentity, records};

pub(super) async fn canonical(
    connection: &mut PgConnection,
    identity: RecordIdentity,
) -> Result<RecordIdentity, Status> {
    let table = table_source::load(&mut *connection, identity.table_id).await?;
    let Some(directory) = CompanyDirectory::from_selections_table(&table.relation) else {
        return Ok(identity);
    };
    let company = records::read(&mut *connection, identity.table_id, identity.row_id, None).await?;
    let source = records::text(&company, "source")?
        .parse::<i32>()
        .ok()
        .and_then(|value| CompanySource::try_from(value).ok())
        .filter(|source| directory.allows(*source))
        .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-2cecf8170908"))?;
    let source_id = records::text(&company, "source_id")?;
    let target_name = if source == CompanySource::Manual {
        directory.manual_table()
    } else {
        directory.registry_table()
    };
    let target =
        table_resolution::resolve_visible_table(&mut *connection, &table.schema, target_name)
            .await?;
    if source == CompanySource::Manual {
        let row_id = source_id
            .parse::<i64>()
            .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-5aea7c966a1b"))?;
        return RecordIdentity::new(target.table_definition_id, row_id);
    }
    let storage = table_source::load(&mut *connection, target.table_definition_id).await?;
    let query = format!(
        "SELECT id FROM {} registry WHERE source = $1 AND source_id = $2",
        storage.read_sql()
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(source as i32)
        .bind(source_id)
        .fetch_optional(connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-7bb435de28e6"))?;
    RecordIdentity::new(
        target.table_definition_id,
        row.try_get("id").map_err(crate::error::internal)?,
    )
}
