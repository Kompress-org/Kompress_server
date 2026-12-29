use common::proto::kompress::connect_tables as api;

mod capability;
mod review;
mod setup;

pub(crate) use capability::ConnectTablesCapability;
pub(crate) use review::grpc::ReviewService;
pub(crate) use review::{
    Created, Direction, Held, Known, LinkedRow, Measure, Number, OpenRows, Person, Refusals, create, held, labels,
    look,
};
pub(crate) use setup::SetupService;
pub(in crate::modules) use review::transfer;
pub(in crate::modules) use setup::blueprint::omit_defaults;

pub(crate) const ID: &str = "connect_tables";

fn row_path(group: &api::Group) -> impl DoubleEndedIterator<Item = &api::Column> {
    group.each.iter().chain(&group.through)
}

// Saving a record of these tables starts a following connection.
fn starts(def: &api::Connection) -> impl Iterator<Item = &api::Table> {
    let rows = def.groups.iter().filter(|group| group.each_of.is_none()).flat_map(row_path);
    let children = review::child_lookups(def).filter_map(|child| child.via.as_ref());
    std::iter::once(&def.source).chain(rows.chain(children).map(|column| &column.table)).flatten()
}

fn remaining(def: &api::Connection) -> Option<&api::Remaining> {
    def.groups.first()?.targets.first()?.pairs.iter().find_map(|pair| {
        match pair.value.as_ref()?.kind.as_ref()? {
            api::value::Kind::Remaining(rule) => Some(rule),
            _ => None,
        }
    })
}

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
