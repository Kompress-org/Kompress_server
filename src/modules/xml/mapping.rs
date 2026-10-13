//! A mapping with its columns and tables resolved to catalog identities.

use common::proto::komp_ac::xml as api;
use tonic::Status;

use super::path::{Name, Path};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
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

    pub(crate) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "both" => Ok(Self::Both),
            "export" => Ok(Self::Export),
            "import" => Ok(Self::Import),
            _ => Err(crate::error::internal(format!(
                "Stored XML direction '{value}' is invalid"
            ))),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Both => "both",
            Self::Export => "export",
            Self::Import => "import",
        }
    }

    pub(crate) fn exports(self) -> bool {
        matches!(self, Self::Both | Self::Export)
    }

    pub(crate) fn imports(self) -> bool {
        matches!(self, Self::Both | Self::Import)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableRef {
    pub id: i64,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ColumnRef {
    pub id: i64,
    pub table_id: i64,
    pub physical: String,
    pub name: String,
    /// The table a link column points at.
    pub links_to: Option<TableRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// The element repeats once per row of `table` whose `link` points at
    /// the enclosing scope's row.
    Repeat { table: TableRef, link: ColumnRef },
}

#[derive(Clone, Debug)]
pub(crate) struct Node {
    pub path: Path,
    pub source: Source,
    pub direction: Direction,
}

#[derive(Clone, Debug)]
pub(crate) struct Mapping {
    pub name: String,
    pub table: TableRef,
    pub root: Name,
    pub namespaces: Vec<(String, String)>,
    pub nodes: Vec<Node>,
}

impl Mapping {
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
                        Source::Repeat { table, link } => {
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
