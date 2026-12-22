//! A mapping with its columns and tables resolved to catalog identities.

use std::collections::BTreeSet;

use common::proto::kompress::xml as api;
use tonic::Status;

use super::path::{Name, Path};

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, sqlx::Type,
)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub(crate) enum Direction {
    #[default]
    Both,
    Export,
    Import,
}

impl Direction {
    pub(crate) fn from_proto(value: i32) -> Result<Self, Status> {
        match api::XmlDirection::try_from(value) {
            Ok(api::XmlDirection::Unspecified | api::XmlDirection::Both) => Ok(Self::Both),
            Ok(api::XmlDirection::Export) => Ok(Self::Export),
            Ok(api::XmlDirection::Import) => Ok(Self::Import),
            Err(_) => Err(super::invalid_mapping(format!("unknown direction {value}"))),
        }
    }

    pub(crate) fn to_proto(self) -> api::XmlDirection {
        match self {
            Self::Both => api::XmlDirection::Both,
            Self::Export => api::XmlDirection::Export,
            Self::Import => api::XmlDirection::Import,
        }
    }

    /// What is left of this direction inside an element limited to `outer`.
    pub(crate) fn within(self, outer: Self) -> Option<Self> {
        match (
            self.exports() && outer.exports(),
            self.imports() && outer.imports(),
        ) {
            (true, true) => Some(Self::Both),
            (true, false) => Some(Self::Export),
            (false, true) => Some(Self::Import),
            (false, false) => None,
        }
    }

    pub(crate) fn exports(self) -> bool {
        matches!(self, Self::Both | Self::Export)
    }

    pub(crate) fn imports(self) -> bool {
        matches!(self, Self::Both | Self::Import)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct TableRef {
    pub id: i64,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ColumnRef {
    pub id: i64,
    pub table_id: i64,
    pub physical: String,
    pub name: String,
    /// The table a link column points at.
    pub links_to: Option<TableRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum Source {
    /// A column of the scope table; the default is exported when it is empty.
    Column {
        column: ColumnRef,
        default: Option<String>,
    },
    /// A column of the row a scope column links to. Export only.
    Linked {
        via: ColumnRef,
        column: ColumnRef,
        default: Option<String>,
    },
    /// A fixed value. Export only.
    Constant(String),
    RowNumber,
    /// The enclosing row supplies either its id or its link to a shared record.
    Repeat {
        table: TableRef,
        link: ColumnRef,
        via: Option<crate::catalog::shared::collection_route::Via>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Node {
    pub path: Path,
    pub source: Source,
    pub direction: Direction,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Mapping {
    pub name: String,
    pub table: TableRef,
    pub root: Name,
    pub namespaces: Vec<(String, String)>,
    pub nodes: Vec<Node>,
}

impl Mapping {
    /// Every table the mapping reads or writes.
    pub(crate) fn table_ids(&self) -> BTreeSet<i64> {
        std::iter::once(self.table.id)
            .chain(self.nodes.iter().filter_map(|node| match &node.source {
                Source::Repeat { table, .. } => Some(table.id),
                Source::Linked { column, .. } => Some(column.table_id),
                Source::Column { .. } | Source::Constant(_) | Source::RowNumber => None,
            }))
            .chain(self.nodes.iter().filter_map(|node| match &node.source {
                Source::Repeat { via: Some(via), .. } => Some(via.table),
                _ => None,
            }))
            .collect()
    }

    pub(crate) fn to_proto(&self, profile_name: &str) -> api::XmlMapping {
        api::XmlMapping {
            profile_name: profile_name.into(),
            name: self.name.clone(),
            table_name: self.table.name.clone(),
            root_element: self.root.to_string(),
            namespaces: self
                .namespaces
                .iter()
                .map(|(prefix, uri)| api::XmlNamespace {
                    prefix: prefix.clone(),
                    uri: uri.clone(),
                })
                .collect(),
            nodes: self
                .nodes
                .iter()
                .map(|node| {
                    let mut proto = api::XmlMappingNode {
                        path: node.path.to_string(),
                        direction: node.direction.to_proto() as i32,
                        ..Default::default()
                    };
                    match &node.source {
                        Source::Column { column, default } => {
                            proto.column = column.name.clone();
                            proto.value = default.clone().unwrap_or_default();
                        }
                        Source::Linked {
                            via,
                            column,
                            default,
                        } => {
                            proto.via_column = via.name.clone();
                            proto.column = column.name.clone();
                            proto.value = default.clone().unwrap_or_default();
                        }
                        Source::Constant(value) => proto.value = value.clone(),
                        Source::RowNumber => proto.row_number = true,
                        Source::Repeat { table, link, .. } => {
                            proto.repeat_table = table.name.clone();
                            proto.column = link.name.clone();
                        }
                    }
                    proto
                })
                .collect(),
        }
    }
}
