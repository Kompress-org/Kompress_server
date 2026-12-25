mod capability;
mod review;
mod setup;

pub(crate) use capability::ConnectTablesCapability;
pub(crate) use review::grpc::ReviewService;
pub(crate) use setup::SetupService;

pub(crate) const ID: &str = "connect_tables";

// Ownership survives retirement. Only read the link, even when its table
// belongs to a profile the reviewer cannot open.
async fn linked_sources(db: &mut sqlx::PgConnection, column_id: i64) -> Result<String, tonic::Status> {
    use crate::catalog::{repo::columns, shared::table_source};
    let column = columns::by_id(&mut *db, column_id).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-connect-invalid"))?;
    let table = table_source::load(db, column.table_definition_id).await?;
    let name = table_source::quote(&column.physical_name);
    Ok(format!(
        "SELECT id, {name} AS source_id FROM {} WHERE NOT deleted AND {name} IS NOT NULL",
        table.read_sql()
    ))
}
