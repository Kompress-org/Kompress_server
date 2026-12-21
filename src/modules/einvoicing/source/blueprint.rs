//! Invoice sources in profile blueprints and profile copies, by the public
//! names of tables, columns and invoice fields.

use std::collections::BTreeSet;

use common::blueprint::TableDeclaration;
use common::proto::kompress::einvoicing as api;
use invoice_calculation::{Field, Section};
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use tonic::Status;

use super::fields::{field_from_proto, field_to_proto, section_from_proto, section_to_proto};
use super::mapping::InvoiceSource;
use super::{invalid_source, storage};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableSource {
    pub table: String,
    pub line_table: String,
    pub line_link_column: String,
    pub fields: Vec<PortableBinding>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableBinding {
    section: String,
    field: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    constant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    column: Option<PortableColumn>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableColumn {
    name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    link_column: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    translations: Vec<(String, String)>,
}

impl PortableSource {
    fn from_source(source: &InvoiceSource) -> Result<Self, Status> {
        use api::invoice_field_binding::Source;
        let proto = source.to_proto("");
        Ok(Self {
            table: proto.table_name,
            line_table: proto.line_table,
            line_link_column: proto.line_link_column,
            fields: proto
                .fields
                .into_iter()
                .map(|binding| {
                    let (constant, column) = match binding.source {
                        Some(Source::Constant(value)) => (Some(value), None),
                        Some(Source::Column(column)) => (None, Some(column)),
                        None => (None, None),
                    };
                    Ok(PortableBinding {
                        section: section_from_proto(binding.section)?.name().to_owned(),
                        field: field_from_proto(binding.field)?.name().to_owned(),
                        constant,
                        column: column.map(|column| PortableColumn {
                            name: column.column,
                            link_column: column.link_column,
                            translations: column
                                .translations
                                .into_iter()
                                .map(|pair| (pair.source_value, pair.invoice_value))
                                .collect(),
                        }),
                    })
                })
                .collect::<Result<_, Status>>()?,
        })
    }

    pub(crate) fn is_for(&self, table: &str) -> bool {
        common::alias::canonical_table_name(&self.table) == common::alias::canonical_table_name(table)
    }

    /// Whether both say the same, in whatever order their fields are listed.
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        let sorted = |source: &Self| {
            let mut source = source.clone();
            source.fields.sort_by(|a, b| (&a.section, &a.field).cmp(&(&b.section, &b.field)));
            source
        };
        sorted(self) == sorted(other)
    }

    pub(crate) fn to_proto(&self) -> Result<api::InvoiceSource, Status> {
        use api::invoice_field_binding::Source;
        let fields = self
            .fields
            .iter()
            .map(|binding| {
                let unknown = || invalid_source(format!("unknown field '{} · {}'", binding.section, binding.field));
                let source = match (&binding.constant, &binding.column) {
                    (Some(value), None) => Source::Constant(value.clone()),
                    (None, Some(column)) => Source::Column(api::InvoiceColumnBinding {
                        column: column.name.clone(),
                        link_column: column.link_column.clone(),
                        translations: column
                            .translations
                            .iter()
                            .map(|(from, to)| api::InvoiceValueTranslation {
                                source_value: from.clone(),
                                invoice_value: to.clone(),
                            })
                            .collect(),
                    }),
                    _ => {
                        return Err(invalid_source(format!(
                            "'{} · {}' needs either a constant or a column",
                            binding.section, binding.field
                        )));
                    }
                };
                Ok(api::InvoiceFieldBinding {
                    section: section_to_proto(Section::parse(&binding.section).ok_or_else(unknown)?) as i32,
                    field: field_to_proto(Field::parse(&binding.field).ok_or_else(unknown)?) as i32,
                    source: Some(source),
                })
            })
            .collect::<Result<_, Status>>()?;
        Ok(api::InvoiceSource {
            profile_name: String::new(),
            table_name: self.table.clone(),
            line_table: self.line_table.clone(),
            line_link_column: self.line_link_column.clone(),
            fields,
        })
    }
}

/// Every source of a profile, by table name.
pub(crate) async fn capture(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<PortableSource>, Status> {
    storage::load(connection, schema_id, None).await?.iter().map(PortableSource::from_source).collect()
}

/// The sources that travel with these tables. Everything a source needs
/// besides its own table is a dependency of that table.
pub(crate) async fn export(
    connection: &mut PgConnection,
    schema_id: i64,
    table_ids: &[i64],
) -> Result<Vec<PortableSource>, Status> {
    storage::load(connection, schema_id, None)
        .await?
        .iter()
        .filter(|source| table_ids.contains(&source.table.id))
        .map(PortableSource::from_source)
        .collect()
}

pub(crate) async fn dependencies(
    connection: &mut PgConnection,
    schema_id: i64,
    table: &str,
) -> Result<BTreeSet<i64>, Status> {
    let name = common::alias::canonical_table_name(table);
    let mut ids = BTreeSet::new();
    for source in storage::load(connection, schema_id, None).await? {
        if common::alias::canonical_table_name(&source.table.name) == name {
            ids = source.read_tables();
            ids.remove(&source.table.id);
        }
    }
    Ok(ids)
}

/// Linked tables come with the links themselves, so naming the two tables of a
/// source is enough.
pub(crate) fn validate_tables(sources: &[PortableSource], tables: &[TableDeclaration]) -> Result<(), Status> {
    for source in sources {
        for name in [&source.table, &source.line_table] {
            let wanted = common::alias::canonical_table_name(name);
            if !tables.iter().any(|table| common::alias::canonical_table_name(&table.name) == wanted) {
                return Err(invalid_source(format!("table '{name}' is not in the blueprint")));
            }
        }
    }
    Ok(())
}

/// Stores sources in a profile whose tables exist.
pub(crate) async fn apply(
    connection: &mut PgConnection,
    schema_id: i64,
    sources: &[PortableSource],
) -> Result<(), Status> {
    for source in sources {
        let source = InvoiceSource::resolve(connection, schema_id, &source.to_proto()?).await?;
        storage::save(connection, schema_id, &source).await?;
    }
    Ok(())
}
