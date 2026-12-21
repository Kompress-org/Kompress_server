//! What an invoice source is once its tables and columns are known.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::kompress::einvoicing as api;
use invoice_calculation::{CodeList, Field, Section};
use sqlx::PgConnection;
use tonic::Status;

use super::fields::{field_from_proto, field_to_proto, section_from_proto, section_to_proto};
use super::invalid_source;
use crate::catalog::shared::row_data::ColumnNames;

/// The sections a source can fill. Adjustments are entered on the draft.
pub(super) const MAPPED: [Section; 6] = [
    Section::Header,
    Section::Seller,
    Section::Buyer,
    Section::Reference,
    Section::Payment,
    Section::Line,
];

#[derive(Clone, Debug, PartialEq)]
pub(super) struct InvoiceSource {
    pub table: TableRef,
    pub line_table: TableRef,
    /// The column of `line_table` that leads to the record.
    pub line_link: ColumnRef,
    /// Fields without a binding are entered by hand.
    pub fields: BTreeMap<(Section, Field), Binding>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Binding {
    Constant(String),
    Column(ColumnBinding),
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ColumnBinding {
    /// The link column `column` is read through.
    pub link: Option<ColumnRef>,
    pub column: ColumnRef,
    /// Pairs of a source value and its value on the invoice.
    pub translations: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct TableRef {
    pub id: i64,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ColumnRef {
    pub id: i64,
    pub name: String,
    pub links_to: Option<i64>,
}

struct TableInfo {
    name: String,
    names: ColumnNames,
    columns: HashMap<String, ColumnRef>,
}

/// The tables of a source, each read once per request.
#[derive(Default)]
pub(super) struct Tables(HashMap<i64, TableInfo>);

impl Tables {
    async fn load(&mut self, connection: &mut PgConnection, id: i64) -> Result<&TableInfo, Status> {
        if !self.0.contains_key(&id) {
            let rows = sqlx::query!(
                r#"SELECT table_meta.table_name, column_meta.id AS "id?", column_meta.physical_name AS "physical_name?",
                          column_meta.display_name AS "display_name?", link.linked_table_id AS "linked_table_id?"
                   FROM table_definitions table_meta
                   LEFT JOIN table_definition_columns column_meta
                     ON column_meta.table_definition_id = table_meta.id AND column_meta.child_link_column_id IS NULL
                   LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
                   WHERE table_meta.id = $1"#,
                id,
            )
            .fetch_all(connection)
            .await
            .map_err(crate::error::internal)?;
            let name = rows
                .first()
                .map(|row| row.table_name.clone())
                .ok_or_else(|| crate::error::internal("Invoice source table vanished"))?;
            let mut names = ColumnNames::default();
            let mut columns = HashMap::new();
            for row in rows {
                let (Some(id), Some(physical), Some(name)) = (row.id, row.physical_name, row.display_name) else {
                    continue;
                };
                names.insert(&name, &physical)?;
                columns.insert(physical, ColumnRef { id, name, links_to: row.linked_table_id });
            }
            self.0.insert(id, TableInfo { name, names, columns });
        }
        Ok(&self.0[&id])
    }

    pub(super) async fn table(&mut self, connection: &mut PgConnection, id: i64) -> Result<TableRef, Status> {
        Ok(TableRef { id, name: self.load(connection, id).await?.name.clone() })
    }

    pub(super) async fn column(
        &mut self,
        connection: &mut PgConnection,
        table_id: i64,
        column_id: i64,
    ) -> Result<ColumnRef, Status> {
        self.load(connection, table_id)
            .await?
            .columns
            .values()
            .find(|column| column.id == column_id)
            .cloned()
            .ok_or_else(|| crate::error::internal("Invoice source column vanished"))
    }

    async fn table_by_name(
        &mut self,
        connection: &mut PgConnection,
        schema_id: i64,
        name: &str,
    ) -> Result<TableRef, Status> {
        let id = crate::catalog::repo::tables::local_id_in_schema(&mut *connection, schema_id, name.trim())
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| invalid_source(format!("table '{}' does not exist", name.trim())))?;
        self.table(connection, id).await
    }

    async fn column_by_name(
        &mut self,
        connection: &mut PgConnection,
        table_id: i64,
        name: &str,
    ) -> Result<ColumnRef, Status> {
        let table = self.load(connection, table_id).await?;
        let physical = table
            .names
            .physical(name)
            .map_err(|_| invalid_source(format!("table '{}' has no column '{name}'", table.name)))?;
        Ok(table.columns[physical].clone())
    }
}

impl InvoiceSource {
    pub(super) async fn resolve(
        connection: &mut PgConnection,
        schema_id: i64,
        proto: &api::InvoiceSource,
    ) -> Result<Self, Status> {
        let mut tables = Tables::default();
        let table = tables.table_by_name(connection, schema_id, &proto.table_name).await?;
        let line_table = tables.table_by_name(connection, schema_id, &proto.line_table).await?;
        let line_link = tables.column_by_name(connection, line_table.id, &proto.line_link_column).await?;
        if line_table.id == table.id || line_link.links_to != Some(table.id) {
            return Err(invalid_source(format!(
                "column '{}' does not link '{}' to '{}'",
                line_link.name, line_table.name, table.name,
            )));
        }
        let mut fields = BTreeMap::new();
        for binding in &proto.fields {
            let section = section_from_proto(binding.section)?;
            let field = field_from_proto(binding.field)?;
            let described = format!("{} · {}", section.name(), field.name());
            if !MAPPED.contains(&section) || !section.fields().contains(&field) {
                return Err(invalid_source(format!("'{described}' cannot be filled from a record")));
            }
            let scope = if section == Section::Line { line_table.id } else { table.id };
            let source = match &binding.source {
                None => return Err(invalid_source(format!("'{described}' has no source"))),
                Some(api::invoice_field_binding::Source::Constant(value)) if value.trim().is_empty() => {
                    return Err(invalid_source(format!("'{described}' has an empty constant")));
                }
                Some(api::invoice_field_binding::Source::Constant(value)) => {
                    Binding::Constant(value.trim().to_owned())
                }
                Some(api::invoice_field_binding::Source::Column(column)) => {
                    Binding::Column(resolve_column(connection, &mut tables, scope, field, column).await?)
                }
            };
            if fields.insert((section, field), source).is_some() {
                return Err(invalid_source(format!("'{described}' is filled twice")));
            }
        }
        // Every amount is read in this currency, so it is never left to the
        // operator.
        let known_currency = match fields.get(&(Section::Header, Field::CurrencyCode)) {
            None => false,
            Some(Binding::Constant(code)) => CodeList::Currency.contains(code),
            Some(Binding::Column(_)) => true,
        };
        if !known_currency {
            return Err(invalid_source("the currency needs a column or an ISO 4217 code"));
        }
        Ok(Self { table, line_table, line_link, fields })
    }

    pub(super) fn to_proto(&self, profile: &str) -> api::InvoiceSource {
        api::InvoiceSource {
            profile_name: profile.to_owned(),
            table_name: self.table.name.clone(),
            line_table: self.line_table.name.clone(),
            line_link_column: self.line_link.name.clone(),
            fields: self
                .fields
                .iter()
                .map(|((section, field), binding)| api::InvoiceFieldBinding {
                    section: section_to_proto(*section) as i32,
                    field: field_to_proto(*field) as i32,
                    source: Some(match binding {
                        Binding::Constant(value) => {
                            api::invoice_field_binding::Source::Constant(value.clone())
                        }
                        Binding::Column(binding) => {
                            api::invoice_field_binding::Source::Column(api::InvoiceColumnBinding {
                                column: binding.column.name.clone(),
                                link_column: binding.link.as_ref().map_or_else(String::new, |link| link.name.clone()),
                                translations: binding
                                    .translations
                                    .iter()
                                    .map(|(from, to)| api::InvoiceValueTranslation {
                                        source_value: from.clone(),
                                        invoice_value: to.clone(),
                                    })
                                    .collect(),
                            })
                        }
                    }),
                })
                .collect(),
        }
    }

    /// Every table the source reads.
    pub(super) fn read_tables(&self) -> BTreeSet<i64> {
        let linked = self.fields.values().filter_map(|binding| match binding {
            Binding::Column(ColumnBinding { link: Some(link), .. }) => link.links_to,
            _ => None,
        });
        [self.table.id, self.line_table.id].into_iter().chain(linked).collect()
    }
}

async fn resolve_column(
    connection: &mut PgConnection,
    tables: &mut Tables,
    table_id: i64,
    field: Field,
    proto: &api::InvoiceColumnBinding,
) -> Result<ColumnBinding, Status> {
    let link = proto.link_column.trim();
    let link = if link.is_empty() {
        None
    } else {
        Some(tables.column_by_name(connection, table_id, link).await?)
    };
    let owner = match &link {
        None => table_id,
        Some(link) => link
            .links_to
            .ok_or_else(|| invalid_source(format!("column '{}' is not a link", link.name)))?,
    };
    let column = tables.column_by_name(connection, owner, &proto.column).await?;
    if column.links_to.is_some() {
        return Err(invalid_source(format!("column '{}' is a link, choose a column behind it", column.name)));
    }
    let mut translations: Vec<(String, String)> = Vec::with_capacity(proto.translations.len());
    for pair in &proto.translations {
        let (from, to) = (pair.source_value.trim(), pair.invoice_value.trim());
        if from.is_empty()
            || to.is_empty()
            || field.codes().is_some_and(|codes| !codes.contains(to))
            || translations.iter().any(|(known, _)| known == from)
        {
            return Err(invalid_source(format!("'{}' has an unusable translation '{from}' = '{to}'", field.name())));
        }
        translations.push((from.to_owned(), to.to_owned()));
    }
    Ok(ColumnBinding { link, column, translations })
}
