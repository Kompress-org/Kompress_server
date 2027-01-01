//! XML mappings in profile blueprints and profile copies. Mappings refer to
//! tables and columns by their public names, so a blueprint is readable and
//! can be edited by hand.

use std::collections::BTreeSet;

use common::proto::kompress::xml as api;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::mapping::{Direction, Mapping};
use super::storage::{self, Catalog};
use crate::capabilities::contracts::{
    BlueprintAction, BlueprintActionKind, BlueprintApplyResult, BlueprintImportContext,
    BlueprintImportPhase, BlueprintOperation, BlueprintPlanContext,
    BlueprintStep, ProfileBlueprint, ProfileCopyContext, ProfileCopyPhase,
};
use crate::capabilities::TableContract;
use common::blueprint::{BlueprintSettings, TableDeclaration};

const FIELD: &str = "xml_mappings";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableNamespace {
    #[serde(default)]
    pub prefix: String,
    pub uri: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableNode {
    pub path: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub column: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub via_column: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub value: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repeat_table: String,
    #[serde(default, skip_serializing_if = "is_both")]
    pub direction: Direction,
}

fn is_both(direction: &Direction) -> bool {
    *direction == Direction::Both
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableLinkPair {
    target_column: String,
    source_column: String,
    enclosing_table: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableLinkRule {
    table: String,
    link_column: String,
    pairs: Vec<PortableLinkPair>,
}

impl PortableLinkRule {
    fn from_proto(rule: api::XmlLinkRule) -> Self {
        Self {
            table: rule.table_name,
            link_column: rule.link_column,
            pairs: rule.pairs.into_iter().map(|pair| PortableLinkPair {
                target_column: pair.target_column,
                source_column: pair.source_column,
                enclosing_table: pair.enclosing_table,
            }).collect(),
        }
    }

    pub(super) fn to_proto(&self) -> api::XmlLinkRule {
        api::XmlLinkRule {
            table_name: self.table.clone(),
            link_column: self.link_column.clone(),
            pairs: self.pairs.iter().map(|pair| api::XmlLinkPair {
                target_column: pair.target_column.clone(),
                source_column: pair.source_column.clone(),
                enclosing_table: pair.enclosing_table.clone(),
            }).collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableMapping {
    pub name: String,
    pub table: String,
    pub root: String,
    #[serde(default)]
    pub namespaces: Vec<PortableNamespace>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub link_rules: Vec<PortableLinkRule>,
    pub nodes: Vec<PortableNode>,
}

impl PortableMapping {
    fn from_mapping(resolved: Mapping) -> Result<Self, Status> {
        let mapping = resolved.to_proto("");
        Ok(Self {
            link_rules: resolved.rules.iter()
                .map(|rule| PortableLinkRule::from_proto(rule.to_proto())).collect(),
            name: mapping.name,
            table: mapping.table_name,
            root: mapping.root_element,
            namespaces: mapping
                .namespaces
                .into_iter()
                .map(|namespace| PortableNamespace {
                    prefix: namespace.prefix,
                    uri: namespace.uri,
                })
                .collect(),
            nodes: mapping
                .nodes
                .into_iter()
                .map(|node| {
                    Ok(PortableNode {
                        path: node.path,
                        column: node.column,
                        via_column: node.via_column,
                        value: node.value,
                        repeat_table: node.repeat_table,
                        direction: Direction::from_proto(node.direction)?,
                    })
                })
                .collect::<Result<_, Status>>()?,
        })
    }

    pub(crate) fn to_proto(&self, profile: &str) -> api::XmlMapping {
        api::XmlMapping {
            profile_name: profile.to_string(),
            name: self.name.clone(),
            table_name: self.table.clone(),
            root_element: self.root.clone(),
            namespaces: self
                .namespaces
                .iter()
                .map(|namespace| api::XmlNamespace {
                    prefix: namespace.prefix.clone(),
                    uri: namespace.uri.clone(),
                })
                .collect(),
            nodes: self
                .nodes
                .iter()
                .map(|node| api::XmlMappingNode {
                    path: node.path.clone(),
                    column: node.column.clone(),
                    via_column: node.via_column.clone(),
                    value: node.value.clone(),
                    repeat_table: node.repeat_table.clone(),
                    direction: node.direction.to_proto() as i32,
                })
                .collect(),
        }
    }
}

/// Every mapping of a profile, in name order.
async fn load_all(connection: &mut PgConnection, schema_id: i64) -> Result<Vec<Mapping>, Status> {
    let mut catalog = Catalog::new(schema_id);
    let mut mappings = Vec::new();
    for summary in storage::list(&mut *connection, schema_id).await? {
        let (mapping, _) = storage::load(&mut *connection, &mut catalog, &summary.name).await?;
        mappings.push(mapping);
    }
    Ok(mappings)
}

/// Every mapping of a profile, in name order.
pub(crate) async fn capture(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<PortableMapping>, Status> {
    load_all(connection, schema_id)
        .await?
        .into_iter()
        .map(PortableMapping::from_mapping)
        .collect()
}

/// Resolves and stores mappings in a profile whose tables exist.
pub(crate) async fn apply(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    mappings: &[PortableMapping],
) -> Result<(), Status> {
    let mut catalog = Catalog::new(schema_id);
    for mapping in mappings {
        let rules = mapping.link_rules.iter().map(PortableLinkRule::to_proto).collect::<Vec<_>>();
        let (mapping, _) = storage::resolve_definition(
            &mut *connection, &mut catalog, &mapping.to_proto(profile), &rules,
        ).await?;
        storage::save(&mut *connection, schema_id, &mapping).await?;
    }
    Ok(())
}

fn decode(settings: &BlueprintSettings) -> Result<Vec<PortableMapping>, Status> {
    let Some(value) = settings.get(FIELD) else {
        return Ok(Vec::new());
    };
    serde_json::from_value(value.clone()).map_err(|error| super::invalid_mapping(error.to_string()))
}

fn validate_tables(
    mappings: &[PortableMapping],
    tables: &[TableDeclaration],
) -> Result<(), Status> {
    let known = |name: &str| {
        tables.iter().any(|table| {
            common::alias::canonical_table_name(&table.name)
                == common::alias::canonical_table_name(name)
        })
    };
    for mapping in mappings {
        let referenced = std::iter::once(mapping.table.as_str()).chain(
            mapping
                .nodes
                .iter()
                .map(|node| node.repeat_table.as_str())
                .filter(|table| !table.is_empty()),
        );
        for table in referenced {
            if !known(table) {
                return Err(super::invalid_mapping(format!(
                    "mapping '{}' uses table '{table}', which the blueprint does not contain",
                    mapping.name
                )));
            }
        }
    }
    Ok(())
}

pub(crate) struct XmlBlueprint;

impl ProfileBlueprint for XmlBlueprint {
    type ImportOperation = XmlMappingOperation;

    fn fields(&self) -> &'static [&'static str] {
        &[FIELD]
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings).map(|_| ())
    }

    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if table.global {
            return Ok(Vec::new());
        }
        let name = common::alias::canonical_table_name(&table.name);
        let mut ids = BTreeSet::new();
        for mapping in load_all(tx, schema_id).await? {
            if common::alias::canonical_table_name(&mapping.table.name) == name {
                ids.extend(mapping.table_ids());
                ids.remove(&mapping.table.id);
            }
        }
        Ok(ids
            .into_iter()
            .map(|id| (id, "XML mapping".to_owned()))
            .collect())
    }

    fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableDeclaration],
        _created: &crate::capabilities::CreatedTables,
    ) -> Result<(), Status> {
        validate_tables(&decode(settings)?, tables)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        // A mapping travels with its table; the other tables it needs are
        // that table's dependencies.
        let mappings = load_all(tx, schema_id)
            .await?
            .into_iter()
            .filter(|mapping| table_ids.contains(&mapping.table.id))
            .map(PortableMapping::from_mapping)
            .collect::<Result<Vec<_>, _>>()?;
        if mappings.is_empty() {
            return Ok(BlueprintSettings::new());
        }
        Ok(BlueprintSettings::from([(
            FIELD.into(),
            serde_json::to_value(mappings).map_err(crate::error::internal)?,
        )]))
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<XmlMappingOperation>>, Status> {
        let mappings = decode(settings)?;
        validate_tables(&mappings, context.tables)?;
        let current = match context.target_schema_id {
            Some(schema_id) => capture(tx, schema_id).await?,
            None => Vec::new(),
        };
        Ok(mappings
            .into_iter()
            .map(|mapping| {
                let resource = format!("xml/{}", mapping.name);
                match current
                    .iter()
                    .find(|existing| existing.name.eq_ignore_ascii_case(&mapping.name))
                {
                    Some(existing) if *existing == mapping => BlueprintStep::Reuse {
                        resource,
                        detail: "The XML mapping already matches".into(),
                    },
                    Some(_) => BlueprintStep::Conflict {
                        resource,
                        detail: "A different XML mapping with this name exists".into(),
                    },
                    None => BlueprintStep::Execute(XmlMappingOperation { mapping }),
                }
            })
            .collect())
    }
}

#[derive(Serialize)]
pub(crate) struct XmlMappingOperation {
    mapping: PortableMapping,
}

impl BlueprintOperation for XmlMappingOperation {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterTables
    }

    fn action(&self) -> BlueprintAction {
        BlueprintAction {
            differences: None,
            action: BlueprintActionKind::Create,
            resource: format!("xml/{}", self.mapping.name),
            detail: format!("Create the XML mapping for table '{}'", self.mapping.table),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        apply(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            std::slice::from_ref(&self.mapping),
        )
        .await?;
        Ok(BlueprintApplyResult::default())
    }
}

pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase != ProfileCopyPhase::AfterTables {
        return Ok(());
    }
    let mappings = capture(tx, context.source_schema_id).await?;
    apply(
        tx,
        context.target_schema_id,
        context.target_profile_name,
        &mappings,
    )
    .await
}
