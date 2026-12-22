//! Project the reviewed template input into the XML writer's record tree.
//! Only the two binding plans come from the catalog. No row, lookup or
//! collection is read a second time to produce this output.

use anyhow::Result;
use common::typst_contract::path_segments;
use serde_json::Value;
use sqlx::{Postgres, Transaction};

use super::{Binding, DocumentPlan, MoneyOutput, load_plan, repo};
use crate::catalog::shared::column_mapping::{
    TableColumnMapping, load_table_column_mappings_by_table,
};
use crate::modules::xml::{
    invalid_mapping,
    path::Path,
    service::{Mapping, Record, RenderedMapping, Slot, Source, Template, mapping_on},
};
use common::row_currency::RowCurrency;
use std::collections::HashMap;

pub(crate) async fn render_invoice_xml(
    tx: &mut Transaction<'_, Postgres>,
    draft: &repo::DocumentDataSnapshotRow,
    mapping: &str,
) -> Result<(String, RenderedMapping)> {
    let root = draft
        .source_records
        .first()
        .ok_or_else(|| anyhow::anyhow!("Missing document root"))?;
    let (mapping, template) = mapping_on(tx, draft.schema_id, mapping).await?;
    if template.scopes[0].table_id != root.table_def_id {
        return Err(invalid_mapping(format!(
            "'{}' must read the invoice table '{}'",
            mapping.name, root.table_name
        ))
        .into());
    }
    let plan = load_plan(
        tx,
        draft.schema_id,
        draft.template_version_id,
        root.table_def_id,
        MoneyOutput::Text,
    )
    .await?;
    let tables = plan
        .scopes
        .values()
        .map(|scope| scope.table)
        .chain(
            plan.bindings
                .iter()
                .flat_map(|binding| binding.source.iter().map(|step| step.target.table)),
        )
        .collect::<Vec<_>>();
    let columns = load_table_column_mappings_by_table(&mut **tx, &tables).await?;
    let projection = Projection::bind(&plan, &mapping, &template, &columns, 0, "")?;
    let record = projection.record(&draft.data, None)?;
    Ok(RenderedMapping::render(&template, &record, mapping)?)
}

struct Field {
    via: Option<String>,
    physical: String,
    path: Vec<String>,
    from_parent: bool,
    money: Option<MoneyField>,
}

type Columns = HashMap<i64, Vec<TableColumnMapping>>;

struct MoneyField {
    currency: Currency,
    label: Slot,
}

enum Currency {
    Fixed(String),
    Reviewed { path: Vec<String>, parent: bool },
}

// Use the currency that owns the amount, independently of the XML attribute
// chosen to label it. A dynamic currency must itself be a reviewed input.
fn currency(
    plan: &DocumentPlan,
    columns: &Columns,
    binding: &Binding,
    amount: &TableColumnMapping,
    from_parent: bool,
) -> Result<Currency> {
    let missing = || {
        invalid_mapping(format!(
            "include the currency source for '{}' in the reviewed document fields",
            amount.display_name
        ))
    };
    let physical = |table: i64, column: i64| {
        columns
            .get(&table)?
            .iter()
            .find(|c| c.id == column)
            .map(|c| c.physical_name.as_str())
    };
    let scope = &plan.scopes[&binding.scope];
    let mut parent = from_parent;
    let target = match &amount.row_currency {
        RowCurrency::None => return Ok(Currency::Fixed(amount.currency.clone().ok_or_else(missing)?)),
        RowCurrency::Amount { currency_column } => plan.bindings.iter().find(|other| {
            other.scope == binding.scope && match (binding.source.as_slice(), other.source.as_slice()) {
                ([], []) => physical(scope.table, other.column) == Some(currency_column.as_str()),
                ([a], [b]) => binding.column == other.column && a.target.table == b.target.table
                    && physical(b.target.table, b.target.column) == Some(currency_column.as_str()),
                _ => false,
            }
        }),
        RowCurrency::SourceAmount { source, .. } if binding.source.is_empty() => {
            let owner = plan.links.get(&binding.scope)
                .is_some_and(|route| route.via.is_none() && route.link == source.link_column);
            if owner && parent {
                return Err(missing().into());
            }
            parent |= owner;
            plan.bindings.iter().find(|other| {
                let expected = Some(source.source_column.as_str());
                if owner {
                    other.scope == scope.parent && other.source.is_empty()
                        && physical(plan.scopes[&scope.parent].table, other.column) == expected
                } else {
                    other.scope == binding.scope && physical(scope.table, other.column) == Some(source.link_column.as_str())
                        && matches!(other.source.as_slice(), [step] if physical(step.target.table, step.target.column) == expected)
                }
            })
        }
        _ => None,
    }.ok_or_else(missing)?;
    Ok(Currency::Reviewed {
        path: path_segments(&target.relative)?,
        parent,
    })
}

impl MoneyField {
    fn label(template: &Template, path: &Path) -> Result<Slot> {
        let missing = || {
            invalid_mapping(format!(
                "money field '{path}' requires an element with currencyID"
            ))
        };
        if path.attribute.is_some() {
            return Err(missing().into());
        }
        let mut element = &template.root;
        for step in &path.elements {
            element = element
                .children
                .iter()
                .find(|child| child.name == step.name && child.index == step.index)
                .ok_or_else(missing)?;
        }
        let label = element
            .attributes
            .iter()
            .find(|attr| {
                attr.name.local == "currencyID"
                    && attr.namespace.is_none()
                    && attr.slot.export.is_some()
            })
            .ok_or_else(missing)?;
        Ok(label.slot.clone())
    }

    fn validate(&self, record: &Record, data: &Value, parent: Option<&Value>) -> Result<()> {
        let expected = match &self.currency {
            Currency::Fixed(code) => code.as_str(),
            Currency::Reviewed {
                path,
                parent: from_parent,
            } => {
                let row = if *from_parent { parent } else { Some(data) };
                row.and_then(|row| at(row, path))
                    .and_then(Value::as_str)
                    .filter(|code| !code.is_empty())
                    .ok_or_else(|| invalid_mapping("missing reviewed money currency"))?
            }
        };
        if self.label.attribute_value(record).as_deref() != Some(expected) {
            return Err(invalid_mapping(format!(
                "currencyID must match the reviewed amount's currency ({expected})"
            ))
            .into());
        }
        Ok(())
    }
}

struct Projection {
    index: usize,
    key: Vec<String>,
    fields: Vec<Field>,
    children: Vec<Projection>,
}

impl Projection {
    // Validate the entire mapping up front, even for empty collections.
    // A configured XML default applies only to a bound, reviewed empty value.
    fn bind(
        plan: &DocumentPlan,
        mapping: &Mapping,
        template: &Template,
        columns: &Columns,
        index: usize,
        path: &str,
    ) -> Result<Self> {
        let scope = &template.scopes[index];
        let document = &plan.scopes[path];
        let mut fields = Vec::new();
        for &ordinal in &scope.export_nodes {
            let node = &mapping.nodes[ordinal];
            let (via, column, default) = match &node.source {
                Source::Column { column, default } => (None, column, default),
                Source::Linked {
                    via,
                    column,
                    default,
                } => (Some(via), column, default),
                Source::Constant(_) | Source::RowNumber | Source::Repeat { .. } => continue,
            };
            let binding = plan.bindings.iter().find(|binding| {
                binding.scope == path
                    && match (via, binding.source.as_slice()) {
                        (None, []) => binding.column == column.id,
                        (Some(link), [step]) => {
                            binding.column == link.id
                                && step.target.table == column.table_id
                                && step.target.column == column.id
                        }
                        _ => false,
                    }
            });
            // A line's currencyID can refer back to the reviewed invoice's
            // currency through the very link that defines this collection.
            let from_parent = binding.is_none()
                && via.as_ref().is_some_and(|link| {
                    scope.route.as_ref().is_some_and(|route| route.via.is_none() && route.link == link.physical)
                        && plan.scopes[&document.parent].table == column.table_id
                });
            let binding = if from_parent {
                plan.bindings.iter().find(|binding| {
                    binding.scope == document.parent
                        && binding.column == column.id
                        && binding.source.is_empty()
                })
            } else {
                binding
            }
            .ok_or_else(|| {
                let link = via
                    .as_ref()
                    .map(|link| format!("{}.", link.name))
                    .unwrap_or_default();
                invalid_mapping(format!(
                    "'{}.{link}{}' is missing from the reviewed document fields",
                    scope.table_name, column.name
                ))
            })?;
            let definition = columns
                .get(&column.table_id)
                .and_then(|columns| columns.iter().find(|candidate| candidate.id == column.id))
                .ok_or_else(|| {
                    invalid_mapping(format!("unknown document column '{}'", column.name))
                })?;
            let money = if definition.field_type.is_money() {
                if default.is_some() {
                    return Err(invalid_mapping("a money amount cannot have an XML default").into());
                }
                Some(MoneyField {
                    currency: currency(plan, columns, binding, definition, from_parent)?,
                    label: MoneyField::label(template, &node.path)?,
                })
            } else {
                None
            };
            fields.push(Field {
                via: via.map(|via| via.physical.clone()),
                physical: column.physical.clone(),
                path: path_segments(&binding.relative)?,
                from_parent,
                money,
            });
        }
        let mut children = Vec::new();
        for (child_index, child) in template.scopes.iter().enumerate() {
            if child.parent != Some(index) || !child.direction.exports() {
                continue;
            }
            let mut matching = plan.scopes.iter().filter(|(candidate, scope)| {
                !candidate.is_empty()
                    && scope.parent == path
                    && scope.table == child.table_id
                    && plan.links.get(*candidate) == child.route.as_ref()
            });
            let Some((child_path, _)) = matching.next().filter(|_| matching.next().is_none())
            else {
                return Err(invalid_mapping(format!(
                    "'{}' must match one reviewed collection under '{}'",
                    child.table_name, scope.table_name
                ))
                .into());
            };
            children.push(Self::bind(
                plan,
                mapping,
                template,
                columns,
                child_index,
                child_path,
            )?);
        }
        Ok(Self {
            index,
            key: if path.is_empty() {
                Vec::new()
            } else {
                path_segments(&document.key)?
            },
            fields,
            children,
        })
    }

    fn record(&self, data: &Value, parent: Option<&Value>) -> Result<Record> {
        let mut record = Record::default();
        let mut amounts = Vec::new();
        for field in &self.fields {
            let source = if field.from_parent {
                parent.ok_or_else(|| invalid_mapping("missing invoice parent"))?
            } else {
                data
            };
            let text = at(source, &field.path)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    invalid_mapping(format!(
                        "expected reviewed text at '{}'",
                        field.path.join(".")
                    ))
                })?;
            let values = match &field.via {
                Some(link) => record.linked.entry(link.clone()).or_default(),
                None => &mut record.values,
            };
            values.insert(field.physical.clone(), text.to_owned());
            if !text.is_empty()
                && let Some(money) = &field.money
            {
                amounts.push(money);
            }
        }
        for money in amounts {
            money.validate(&record, data, parent)?;
        }
        for child in &self.children {
            let rows = at(data, &child.key)
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    invalid_mapping(format!(
                        "expected reviewed collection '{}'",
                        child.key.join(".")
                    ))
                })?;
            let records = rows
                .iter()
                .map(|row| child.record(row, Some(data)))
                .collect::<Result<_>>()?;
            record.children.insert(child.index, records);
        }
        Ok(record)
    }
}

fn at<'a>(data: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter()
        .try_fold(data, |value, key| value.get(key.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn xml_projection_keeps_nested_rows_and_rejects_missing_values() {
        let taxes = Projection {
            index: 2,
            key: path_segments("details.taxes").unwrap(),
            fields: vec![
                Field {
                    via: None,
                    physical: "amount".into(),
                    path: path_segments(r#""Net.amount""#).unwrap(),
                    from_parent: false,
                    money: None,
                },
                Field {
                    via: Some("owner".into()),
                    physical: "currency".into(),
                    path: vec!["currency".into()],
                    from_parent: true,
                    money: None,
                },
            ],
            children: Vec::new(),
        };
        let lines = Projection {
            index: 1,
            key: path_segments("invoice.lines").unwrap(),
            fields: Vec::new(),
            children: vec![taxes],
        };
        let invoice = Projection {
            index: 0,
            key: Vec::new(),
            fields: Vec::new(),
            children: vec![lines],
        };
        let mut data = json!({"invoice": {"lines": [
            {"currency": "EUR", "details": {"taxes": [{"Net.amount": "9.20"}, {"Net.amount": "8.00"}]}},
            {"currency": "JPY", "details": {"taxes": [{"Net.amount": "43"}]}}
        ]}});
        let record = invoice.record(&data, None).unwrap();
        let lines = &record.children[&1];
        assert_eq!(lines[0].children[&2][0].values["amount"], "9.20");
        assert_eq!(lines[0].children[&2][1].values["amount"], "8.00");
        assert_eq!(lines[1].children[&2][0].linked["owner"]["currency"], "JPY");
        data["invoice"]["lines"][1]["details"]["taxes"][0] = json!({});
        assert!(invoice.record(&data, None).is_err());
    }
}
