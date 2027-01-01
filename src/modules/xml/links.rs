//! Import-only lookups. Keep the physical identities used by the search
//! separate from the names exposed in definitions and import reports.
use std::collections::BTreeSet;

use common::proto::kompress::xml as api;
use sqlx::{Arguments, PgConnection, postgres::PgArguments};
use tonic::Status;

use super::mapping::{ColumnRef, TableRef};
use super::storage::Catalog;
use super::template::Scope;
use crate::catalog::shared::{
    cell::Cell,
    column_mapping::TableColumnMapping,
    link_paths::{LabelMatch, LinkSearch, LinkTarget, find_link, load_link_targets},
    row_data::PhysicalRow,
    schema_qualifier::quote_identifier,
};
use crate::column_types::{
    row_currency::{CurrencySources, currency_sql},
    storage::Storage,
};
use crate::tables_data::{
    import::link_matching::match_columns_on,
    operations::cell_binding::{BoundColumn, bind_cell},
};

#[derive(Clone, Debug)]
pub(super) struct Rule {
    pub table: TableRef,
    pub target: LinkTarget,
    link_id: i64,
    pairs: Vec<Pair>,
}

#[derive(Clone, Debug)]
struct Pair {
    target: TableColumnMapping,
    currency: Option<String>,
    source: ColumnRef,
    enclosing: Option<TableRef>,
}

fn invalid(link: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-xml-link-rule",
        &[("link", link.to_owned())],
    )
}

impl Rule {
    pub(super) fn to_proto(&self) -> api::XmlLinkRule {
        api::XmlLinkRule {
            table_name: self.table.name.clone(),
            link_column: self.target.display_name.clone(),
            pairs: self
                .pairs
                .iter()
                .map(|pair| api::XmlLinkPair {
                    target_column: pair.target.display_name.clone(),
                    source_column: pair.source.name.clone(),
                    enclosing_table: pair.enclosing.as_ref().map(|table| table.name.clone()),
                })
                .collect(),
        }
    }

    pub(super) fn validate(
        &self,
        scopes: &[Scope],
        imported: &BTreeSet<(usize, String)>,
    ) -> Result<(), Status> {
        let mut found = false;
        let error = || invalid(&self.target.display_name);
        for (index, scope) in scopes
            .iter()
            .enumerate()
            .filter(|(_, s)| s.table_id == self.table.id && s.direction.imports())
        {
            found = true;
            if scope.link.as_ref() == Some(&self.target.link_name)
                || imported.contains(&(index, self.target.link_name.clone()))
            {
                return Err(error());
            }
            for pair in &self.pairs {
                let mut source = index;
                if let Some(table) = &pair.enclosing {
                    loop {
                        source = scopes[source].parent.ok_or_else(error)?;
                        if scopes[source].table_id == table.id {
                            break;
                        }
                    }
                }
                if !imported.contains(&(source, pair.source.physical.clone())) {
                    return Err(error());
                }
            }
        }
        if !found {
            return Err(error());
        }
        Ok(())
    }
}

pub(super) async fn authorize(
    connection: &mut PgConnection,
    role: &str,
    rules: &[Rule],
) -> Result<(), Status> {
    for id in rules
        .iter()
        .map(|rule| rule.target.target_id)
        .collect::<BTreeSet<_>>()
    {
        crate::auth::rbac::authorize_catalogue_read_on(connection, role, id).await?;
    }
    Ok(())
}

pub(super) async fn resolve(
    connection: &mut PgConnection,
    catalog: &mut Catalog,
    rules: &[api::XmlLinkRule],
) -> Result<Vec<Rule>, Status> {
    let mut resolved = Vec::new();
    let mut seen = BTreeSet::new();
    for rule in rules {
        let error = || invalid(&rule.link_column);
        let info = catalog.table_by_name(connection, &rule.table_name).await?;
        let link = info.column(&rule.link_column)?;
        let table = info.table.clone();
        if rule.pairs.is_empty() || !seen.insert(link.id) {
            return Err(error());
        }
        let target = load_link_targets(connection, table.id)
            .await?
            .into_iter()
            .find(|t| t.link_name == link.physical)
            .ok_or_else(error)?;
        let columns = match_columns_on(connection, target.target_id, &target.target_table).await?;
        let currencies = CurrencySources::load(connection, target.target_id, &columns).await?;
        let mut pairs = Vec::new();
        for pair in &rule.pairs {
            let column = catalog
                .table(connection, target.target_id)
                .await?
                .column(&pair.target_column)?;
            let target = columns
                .iter()
                .find(|c| c.id == column.id)
                .ok_or_else(error)?
                .clone();
            let enclosing = match &pair.enclosing_table {
                Some(name) => Some(catalog.table_by_name(connection, name).await?.table.clone()),
                None => None,
            };
            let source_table = enclosing.as_ref().unwrap_or(&table);
            let source = catalog
                .table(connection, source_table.id)
                .await?
                .column(&pair.source_column)?;
            let stored = crate::catalog::repo::columns::by_id(&mut *connection, source.id)
                .await?
                .ok_or_else(error)?;
            if stored.field_type != target.field_type || source.links_to.is_some() {
                return Err(error());
            }
            let currency = currency_sql(&target.row_currency, "candidate.", &currencies)?;
            pairs.push(Pair {
                target,
                currency,
                source,
                enclosing,
            });
        }
        resolved.push(Rule {
            table,
            target,
            link_id: link.id,
            pairs,
        });
    }
    Ok(resolved)
}

pub(super) async fn save(
    connection: &mut PgConnection,
    id: i64,
    rules: &[Rule],
) -> Result<(), Status> {
    sqlx::query("DELETE FROM xml_link_pairs WHERE mapping_id = $1")
        .bind(id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    for (ordinal, rule) in rules.iter().enumerate() {
        for (index, pair) in rule.pairs.iter().enumerate() {
            sqlx::query("INSERT INTO xml_link_pairs (mapping_id, rule_ordinal, pair_ordinal, link_id, target_id, source_id, enclosing)
                         VALUES ($1, $2, $3, $4, $5, $6, $7)")
                .bind(id).bind(ordinal as i32).bind(index as i32).bind(rule.link_id)
                .bind(pair.target.id).bind(pair.source.id).bind(pair.enclosing.is_some())
                .execute(&mut *connection).await.map_err(crate::error::internal)?;
        }
    }
    Ok(())
}

pub(super) async fn load(
    connection: &mut PgConnection,
    catalog: &mut Catalog,
    id: i64,
) -> Result<Vec<Rule>, Status> {
    let rows = sqlx::query_as::<_, (i32, i64, i64, i64, bool)>(
        "SELECT rule_ordinal, link_id, target_id, source_id, enclosing
         FROM xml_link_pairs WHERE mapping_id = $1 ORDER BY rule_ordinal, pair_ordinal",
    )
    .bind(id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut rules = Vec::new();
    for (ordinal, link, target, source, enclosing) in rows {
        let link = catalog.column_by_id(connection, link).await?;
        let target = catalog.column_by_id(connection, target).await?;
        let source = catalog.column_by_id(connection, source).await?;
        if link.links_to.as_ref().map(|t| t.id) != Some(target.table_id)
            || (!enclosing && source.table_id != link.table_id)
        {
            return Err(invalid(&link.name));
        }
        if rules.len() == ordinal as usize {
            rules.push(api::XmlLinkRule {
                table_name: catalog
                    .table(connection, link.table_id)
                    .await?
                    .table
                    .name
                    .clone(),
                link_column: link.name,
                pairs: Vec::new(),
            });
        }
        rules
            .last_mut()
            .ok_or_else(|| crate::error::internal("Missing XML link rule"))?
            .pairs
            .push(api::XmlLinkPair {
                source_column: source.name,
                target_column: target.name,
                enclosing_table: if enclosing {
                    Some(
                        catalog
                            .table(connection, source.table_id)
                            .await?
                            .table
                            .name
                            .clone(),
                    )
                } else {
                    None
                },
            });
    }
    resolve(connection, catalog, &rules).await
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum MissReason {
    None,
    Several,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct UnfilledLink {
    pub target_id: i64,
    pub row_id: i64,
    table: String,
    link_column: String,
    values: Vec<api::XmlSearchValue>,
    reason: MissReason,
}

impl UnfilledLink {
    pub(crate) fn into_proto(self) -> api::XmlUnfilledLink {
        let reason = match self.reason {
            MissReason::None => api::XmlLinkMiss::None,
            MissReason::Several => api::XmlLinkMiss::Several,
        };
        api::XmlUnfilledLink {
            table_name: self.table,
            row_id: self.row_id,
            link_column: self.link_column,
            values: self.values,
            reason: reason as i32,
        }
    }
}

pub(super) enum Resolution {
    Empty,
    Found(i64),
    Miss(UnfilledLink),
}

pub(super) async fn lookup(
    connection: &mut PgConnection,
    rule: &Rule,
    row: &PhysicalRow<Cell>,
    ancestors: &[(i64, PhysicalRow<Cell>)],
    timezone: &str,
) -> Result<Resolution, Status> {
    let mut parameters = PgArguments::default();
    let mut predicates = Vec::new();
    let mut values = Vec::new();
    for pair in &rule.pairs {
        let source = match &pair.enclosing {
            Some(table) => {
                &ancestors
                    .iter()
                    .rev()
                    .find(|(id, _)| *id == table.id)
                    .ok_or_else(|| invalid(&rule.target.display_name))?
                    .1
            }
            None => row,
        };
        let Some(value) = source.get(&pair.source.physical).filter(|v| !v.is_empty()) else {
            return Ok(Resolution::Empty);
        };
        let target = &pair.target;
        let storage =
            Storage::of(&target.field_type).ok_or_else(|| invalid(&rule.target.display_name))?;
        // Never round a search key to the target column's precision.
        if let Cell::Money(amount) = value {
            if let Some(currency) = &pair.currency {
                parameters
                    .add(amount.currency().iso_alpha_code)
                    .map_err(crate::error::internal)?;
                predicates.push(format!("{currency} = ${}", parameters.len()));
            } else if target.currency.as_deref() != Some(amount.currency().iso_alpha_code) {
                predicates.push("FALSE".to_owned());
            }
            parameters
                .add(*amount.amount())
                .map_err(crate::error::internal)?;
        } else {
            bind_cell(
                &mut parameters,
                value.clone(),
                &BoundColumn {
                    label: &target.display_name,
                    storage,
                    mapping: Some(target),
                },
                timezone,
            )?;
        }
        predicates.push(format!(
            "candidate.{} = ${}",
            quote_identifier(&target.physical_name),
            parameters.len()
        ));
        values.push(api::XmlSearchValue {
            target_column: target.display_name.clone(),
            value: Some(value.to_proto()),
        });
    }
    let search = LinkSearch::Values {
        predicate: sqlx::AssertSqlSafe(predicates.join(" AND ")),
        parameters,
    };
    let reason = match find_link(connection, &rule.target, search).await? {
        LabelMatch::Unique(id) => return Ok(Resolution::Found(id)),
        LabelMatch::Missing => MissReason::None,
        LabelMatch::Ambiguous => MissReason::Several,
    };
    Ok(Resolution::Miss(UnfilledLink {
        target_id: rule.target.target_id,
        table: rule.table.name.clone(),
        row_id: 0,
        link_column: rule.target.display_name.clone(),
        values,
        reason,
    }))
}

#[cfg(test)]
mod tests;
