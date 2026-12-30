use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::dependencies::{DependencyKind, ScriptDependencyContext};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ColumnUse {
    Calculates(String),
    Reads(String),
    Reaches(i64),
    Aggregates(String),
    AggregatePath(String),
    LedgerEffect(String),
    LinkedSource(i64),
    LinkedLink(i64),
}

impl ColumnUse {
    fn matches(&self, id: i64, name: &str) -> bool {
        match self {
            Self::Calculates(column)
            | Self::Reads(column)
            | Self::Aggregates(column)
            | Self::AggregatePath(column)
            | Self::LedgerEffect(column) => column == name,
            Self::Reaches(column) | Self::LinkedSource(column) | Self::LinkedLink(column) => {
                *column == id
            }
        }
    }
}

impl ScriptColumnUse {
    pub(crate) fn uses(&self, table_id: i64, table_name: &str) -> Vec<ColumnUse> {
        let mut uses = Vec::new();
        if self.script_table_id == table_id {
            uses.push(ColumnUse::Calculates(self.target_column.clone()));
        }
        if let Some(link) = self.link_column_id {
            uses.push(ColumnUse::Reaches(link));
        }
        if let Some(context) = &self.context {
            match &context.0 {
                ScriptDependencyContext::ColumnAccess { column, .. }
                    if self.target_table_id == Some(table_id) =>
                {
                    uses.push(ColumnUse::Reads(column.clone()))
                }
                ScriptDependencyContext::LedgerEffect { column, .. }
                    if self.target_table_id == Some(table_id) =>
                {
                    uses.push(ColumnUse::LedgerEffect(column.clone()))
                }
                ScriptDependencyContext::RelatedAggregate { column, path, .. } => {
                    if self.target_table_id == Some(table_id) {
                        if let Some(column) = column {
                            uses.push(ColumnUse::Aggregates(column.clone()));
                        }
                    }
                    for hop in path {
                        if hop.fk_source_table == table_name {
                            uses.push(ColumnUse::AggregatePath(hop.fk_column.clone()));
                        }
                    }
                }
                _ => {}
            }
        }
        uses
    }
}

pub(crate) struct LinkedValueUse {
    pub(crate) owner_id: i64,
    pub(crate) profile: String,
    pub(crate) table: String,
    pub(crate) column: String,
    pub(crate) uses: Vec<ColumnUse>,
}

pub(crate) struct TableUsage {
    pub(crate) scripts: Vec<ScriptColumnUse>,
    pub(crate) linked_values: Vec<LinkedValueUse>,
    pub(crate) script_owners: Vec<(i64, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableUseKind {
    LinkedValueSource,
    ScriptReads,
}

pub(crate) struct TableUse {
    pub(crate) kind: TableUseKind,
    pub(crate) profile: String,
    pub(crate) table: String,
    pub(crate) column: String,
}

impl TableUsage {
    pub(crate) fn deletion_uses(&self, table_id: i64, removing: &[i64]) -> Result<Vec<TableUse>, Status> {
        let mut uses = Vec::new();
        for linked in &self.linked_values {
            if !removing.contains(&linked.owner_id)
                && linked
                    .uses
                    .iter()
                    .any(|usage| matches!(usage, ColumnUse::LinkedSource(_)))
            {
                uses.push(TableUse {
                    kind: TableUseKind::LinkedValueSource,
                    profile: linked.profile.clone(),
                    table: linked.table.clone(),
                    column: linked.column.clone(),
                });
            }
        }
        // A target-table dependency counts even for count/exists and ledger effects.
        for script in &self.scripts {
            if script.script_table_id != table_id && script.target_table_id == Some(table_id) {
                let profile = self
                    .script_owners
                    .iter()
                    .find(|owner| owner.0 == script.script_table_id)
                    .ok_or_else(|| crate::error::internal("Script profile is missing"))?;
                uses.push(TableUse {
                    kind: TableUseKind::ScriptReads,
                    profile: profile.1.clone(),
                    table: script.script_table.clone(),
                    column: script.script_column.clone(),
                });
            }
        }
        Ok(uses)
    }

    pub(crate) async fn load(
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<Self, Status> {
        let graph = super::derived::DependencyGraph::load(tx, &[table_id], super::derived::GraphScope::UsedBy).await?;
        let tables = &graph.tables;
        let columns = &graph.metadata;
        let on_table = |id: i64| columns.iter().any(|column| column.id == id && column.table_definition_id == table_id);
        let schema = tables.iter().find(|table| table.id == table_id)
            .ok_or_else(|| crate::error::internal("Usage table is missing"))?.schema_id;
        let mut result = Self {
            scripts: vec![],
            linked_values: vec![],
            script_owners: vec![],
        };
        for script in &graph.scripts {
            let owner = tables
                .iter()
                .find(|table| table.id == script.table_id)
                .ok_or_else(|| crate::error::internal("Script owner is missing"))?;
            let Some(output) = columns.iter().find(|column| {
                column.table_definition_id == script.table_id && column.physical_name == script.target_column
            }) else {
                continue;
            };
            result.script_owners.push((owner.id, owner.profile.clone()));
            let deps = graph.dependencies
                .iter()
                .filter(|dependency| dependency.script_id == script.id)
                .collect::<Vec<_>>();
            if deps.is_empty() && script.schema_id == schema {
                result.scripts.push(ScriptColumnUse {
                    script_table_id: owner.id,
                    script_table: owner.table_name.clone(),
                    target_column: script.target_column.clone(),
                    script_column: output.display_name.clone(),
                    target_table_id: None,
                    link_column_id: None,
                    context: None,
                });
            }
            for dependency in deps {
                if script.schema_id != schema
                    && dependency.target_table_id != table_id
                    && !dependency.link_column_id.is_some_and(on_table)
                {
                    continue;
                }
                result.scripts.push(ScriptColumnUse {
                    script_table_id: owner.id,
                    script_table: owner.table_name.clone(),
                    target_column: script.target_column.clone(),
                    script_column: output.display_name.clone(),
                    target_table_id: Some(dependency.target_table_id),
                    link_column_id: dependency.link_column_id.filter(|id| on_table(*id)),
                    context: Some(sqlx::types::Json(dependency.context.clone())),
                });
            }
        }
        for projection in &graph.projections {
            let mut uses = Vec::new();
            if on_table(projection.source_column_id) {
                uses.push(ColumnUse::LinkedSource(projection.source_column_id));
            }
            if on_table(projection.link_column_id) {
                uses.push(ColumnUse::LinkedLink(projection.link_column_id));
            }
            if uses.is_empty() {
                continue;
            }
            let output = columns
                .iter()
                .find(|column| column.id == projection.output_column_id)
                .ok_or_else(|| crate::error::internal("Projection output is missing"))?;
            let owner = tables
                .iter()
                .find(|table| table.id == output.table_definition_id)
                .ok_or_else(|| crate::error::internal("Projection owner is missing"))?;
            result.linked_values.push(LinkedValueUse {
                owner_id: owner.id,
                profile: owner.profile.clone(),
                table: owner.table_name.clone(),
                column: output.display_name.clone(),
                uses,
            });
        }
        Ok(result)
    }
}
#[derive(sqlx::FromRow)]
pub(crate) struct ScriptColumnUse {
    pub(crate) script_table_id: i64,
    pub(crate) script_table: String,
    pub(crate) target_column: String,
    pub(crate) script_column: String,
    pub(crate) target_table_id: Option<i64>,
    pub(crate) link_column_id: Option<i64>,
    pub(crate) context:
        Option<sqlx::types::Json<crate::table_script::dependencies::ScriptDependencyContext>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ScriptColumnRemovalReason {
    Calculated,
    Used,
}

pub(crate) fn script_column_removal_reason(
    table_id: i64,
    table_name: &str,
    column_id: i64,
    physical_name: &str,
    candidate: &ScriptColumnUse,
) -> Option<ScriptColumnRemovalReason> {
    let uses = candidate.uses(table_id, table_name);
    if uses
        .iter()
        .any(|usage| matches!(usage, ColumnUse::Calculates(column) if column == physical_name))
    {
        return Some(ScriptColumnRemovalReason::Calculated);
    }
    uses.iter()
        .any(|usage| usage.matches(column_id, physical_name))
        .then_some(ScriptColumnRemovalReason::Used)
}

#[cfg(test)]
mod usage_tests {
    use super::*;

    #[test]
    fn deletion_usage_preserves_count_dependencies_and_ignores_own_scripts_and_link_only_values() {
        use super::super::dependencies::AggregateOperation;
        let script = |owner| ScriptColumnUse {
            script_table_id: owner,
            script_table: "Orders".into(),
            target_column: "total".into(),
            script_column: "Total".into(),
            target_table_id: Some(1),
            link_column_id: None,
            context: Some(sqlx::types::Json(
                ScriptDependencyContext::RelatedAggregate {
                    operation: AggregateOperation::CountRows,
                    column: None,
                    via_table: "items".into(),
                    path: vec![],
                },
            )),
        };
        let linked = |uses| LinkedValueUse {
            owner_id: 2,
            profile: "profile".into(),
            table: "Orders".into(),
            column: "Name".into(),
            uses,
        };
        let model = TableUsage {
            scripts: vec![script(1), script(2)],
            linked_values: vec![
                linked(vec![ColumnUse::LinkedLink(10)]),
                linked(vec![ColumnUse::LinkedSource(11)]),
            ],
            script_owners: vec![(1, "profile".into()), (2, "profile".into())],
        };
        let uses = model.deletion_uses(1, &[1]).unwrap();
        assert_eq!(uses.len(), 2);
        assert_eq!(uses[0].kind, TableUseKind::LinkedValueSource);
        assert_eq!(uses[1].kind, TableUseKind::ScriptReads);
        assert_eq!(uses[1].column, "Total");
        let within_set = model.deletion_uses(1, &[1, 2]).unwrap();
        assert_eq!(within_set.len(), 1);
        assert_eq!(within_set[0].kind, TableUseKind::ScriptReads);
    }

    #[test]
    fn usage_decoding_validates_the_context_kind() {
        let read = ScriptDependencyContext::ColumnAccess {
            presence_only: false,
            column: "amount".into(),
            name_in_script: "orders".into(),
        };
        let context = serde_json::to_value(read).unwrap();
        assert!(
            super::super::derived::decode_dependency(DependencyKind::ColumnAccess, context.clone())
                .is_ok()
        );
        assert!(
            super::super::derived::decode_dependency(DependencyKind::RelatedAggregate, context)
                .is_err()
        );
    }

    #[test]
    fn usage_matching_keeps_names_and_ids_typed() {
        for usage in [
            ColumnUse::Reads("amount".into()),
            ColumnUse::Aggregates("amount".into()),
            ColumnUse::AggregatePath("amount".into()),
            ColumnUse::LedgerEffect("amount".into()),
        ] {
            assert!(usage.matches(10, "amount"));
            assert!(!usage.matches(10, "other"));
        }
        for usage in [
            ColumnUse::Reaches(10),
            ColumnUse::LinkedSource(10),
            ColumnUse::LinkedLink(10),
        ] {
            assert!(usage.matches(10, "anything"));
            assert!(!usage.matches(11, "anything"));
        }
    }
}
