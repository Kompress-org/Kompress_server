//! Link matching for staged imports: public rules, permissions and row resolution.

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::catalog::shared::link_paths::{
    LabelMatches, LinkTarget, load_link_targets, resolve_label,
};
use common::proto::kompress::tables_data::TableDataImportRow;
use sqlx::{PgConnection, PgPool};
use std::collections::{HashMap, HashSet, hash_map::Entry};
use tonic::Status;

/// What the text of an imported link column is looked up in.
#[derive(Clone, Debug, PartialEq, Eq)]
enum LinkMatchBy {
    /// The linked table's row display value.
    DisplayValue,
    /// One column of the linked table.
    Column(String),
}

/// One link column of an import row whose text names the linked row.
#[derive(Clone, Debug)]
struct ImportLinkMatch {
    link_column: String,
    by: LinkMatchBy,
}

impl ImportLinkMatch {
    /// Reads a match from the import contract. The column names stay as the
    /// message carries them: public in a request, physical in a staged row.
    fn from_proto(
        link_match: &common::proto::kompress::tables_data::ImportLinkMatch,
    ) -> Result<Self, Status> {
        use common::proto::kompress::tables_data::import_link_match::By;
        let by = match &link_match.by {
            Some(By::DisplayValue(_)) => LinkMatchBy::DisplayValue,
            Some(By::TargetColumn(column)) if !column.is_empty() => {
                LinkMatchBy::Column(column.clone())
            }
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-import-link-match-missing",
                    &[("link", link_match.link_column.clone())],
                ));
            }
        };
        Ok(Self {
            link_column: link_match.link_column.clone(),
            by,
        })
    }
}

/// The columns of a linked table an import may match a link by, as public and
/// physical names: every column the table shows that is not itself a link.
pub(crate) async fn import_match_columns(
    db_pool: &PgPool,
    target_table_id: i64,
    target_table_name: &str,
) -> Result<Vec<(String, String)>, Status> {
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let columns = match_columns_on(&mut tx, target_table_id, target_table_name).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(columns
        .into_iter()
        .map(|column| (column.display_name, column.physical_name))
        .collect())
}

pub(crate) async fn match_columns_on(
    connection: &mut PgConnection,
    target_table_id: i64,
    target_table_name: &str,
) -> Result<Vec<crate::catalog::shared::column_mapping::TableColumnMapping>, Status> {
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection,
        target_table_id,
        &[],
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load linked table columns: {error}"))
    })?;
    let visibility = crate::capabilities::for_table_on(connection, target_table_id)
        .await?
        .column_visibility(target_table_name, &mappings)?;
    Ok(mappings
        .into_iter()
        .filter(|mapping| {
            mapping.field_type.link_target().is_none()
                && visibility.is_visible(&mapping.display_name)
        })
        .collect())
}

/// Turns the public column names of a requested link match into the physical
/// names a staged row carries, refusing a column the link cannot be matched by.
async fn stage_import_link_match(
    db_pool: &PgPool,
    table_definition_id: i64,
    column_names: &crate::catalog::shared::row_data::ColumnNames,
    requested: &common::proto::kompress::tables_data::ImportLinkMatch,
) -> Result<common::proto::kompress::tables_data::ImportLinkMatch, Status> {
    use common::proto::kompress::tables_data::import_link_match::By;
    let link_match = ImportLinkMatch::from_proto(requested)?;
    let link_column = column_names.physical(&link_match.link_column)?.to_string();
    let by = match link_match.by {
        LinkMatchBy::DisplayValue => By::DisplayValue(common::proto::kompress::common::Empty {}),
        LinkMatchBy::Column(target_column) => {
            let links = load_link_targets(
                &mut *db_pool.acquire().await.map_err(crate::error::internal)?,
                table_definition_id,
            )
            .await?;
            let link = links
                .into_iter()
                .find(|link| link.link_name == link_column)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-c84faf41eb59",
                        &[("v0", link_match.link_column.clone())],
                    )
                })?;
            let physical = import_match_columns(db_pool, link.target_id, &link.target_table)
                .await?
                .into_iter()
                .find(|(public, _)| *public == target_column)
                .map(|(_, physical)| physical)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-import-link-match-column",
                        &[
                            ("link", link.display_name.clone()),
                            ("table", link.target_table.clone()),
                            ("column", target_column.clone()),
                        ],
                    )
                })?;
            By::TargetColumn(physical)
        }
    };
    Ok(common::proto::kompress::tables_data::ImportLinkMatch {
        link_column,
        by: Some(by),
    })
}

/// Public-to-physical rules resolved once per staging chunk.
pub(super) struct StagedLinkMatches {
    matches: Vec<(
        common::proto::kompress::tables_data::ImportLinkMatch,
        common::proto::kompress::tables_data::ImportLinkMatch,
    )>,
}

impl StagedLinkMatches {
    pub(super) async fn prepare(
        db_pool: &PgPool,
        table_definition_id: i64,
        column_names: &ColumnNames,
        rows: &[TableDataImportRow],
    ) -> Result<Self, Status> {
        let mut matches = Vec::new();
        for requested in rows.iter().flat_map(|row| &row.link_matches) {
            if matches.iter().any(|(known, _)| known == requested) {
                continue;
            }
            let staged =
                stage_import_link_match(db_pool, table_definition_id, column_names, requested)
                    .await?;
            matches.push((requested.clone(), staged));
        }
        Ok(Self { matches })
    }

    pub(super) fn translate(&self, row: &mut TableDataImportRow) -> Result<(), Status> {
        row.link_matches = row
            .link_matches
            .iter()
            .map(|requested| {
                self.matches
                    .iter()
                    .find(|(known, _)| known == requested)
                    .map(|(_, staged)| staged.clone())
                    .ok_or_else(|| crate::error::internal("Import link match was not staged"))
            })
            .collect::<Result<Vec<_>, Status>>()?;
        Ok(())
    }
}

/// Permissions and lookup caches shared by all rows of one import attempt.
pub(crate) struct ImportLinkResolver {
    readable_link_targets: HashSet<i64>,
    links_by_table: HashMap<i64, Vec<LinkTarget>>,
    ids_by_label: LabelMatches,
}

/// One row's validated rules, borrowing its import's resolver until insertion finishes.
pub(crate) struct ImportRowLinks<'a> {
    resolver: &'a mut ImportLinkResolver,
    matches: Vec<ImportLinkMatch>,
}

impl ImportLinkResolver {
    pub(super) fn new(readable_link_targets: &HashSet<i64>) -> Self {
        Self {
            readable_link_targets: readable_link_targets.clone(),
            links_by_table: HashMap::new(),
            ids_by_label: HashMap::new(),
        }
    }

    pub(super) fn row_links<'a>(
        &'a mut self,
        row: &TableDataImportRow,
    ) -> Result<ImportRowLinks<'a>, Status> {
        let matches = row
            .link_matches
            .iter()
            .map(ImportLinkMatch::from_proto)
            .collect::<Result<Vec<_>, Status>>()?;
        Ok(ImportRowLinks {
            resolver: self,
            matches,
        })
    }

    async fn resolve_row(
        &mut self,
        connection: &mut PgConnection,
        table_definition_id: i64,
        link_matches: &[ImportLinkMatch],
        data: &mut PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        if link_matches.is_empty() {
            return Ok(());
        }
        let links = match self.links_by_table.entry(table_definition_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                entry.insert(load_link_targets(&mut *connection, table_definition_id).await?)
            }
        };
        for link_match in link_matches {
            let link_name = &link_match.link_column;
            let link = links
                .iter()
                .find(|link| &link.link_name == link_name)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-c84faf41eb59",
                        &[("v0", format!("{}", link_name))],
                    )
                })?;
            let Some(value) = data.get(link_name) else {
                continue;
            };
            if matches!(value, Cell::Empty) {
                continue;
            }
            let Cell::Text(label) = value else {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-da479c300751",
                    &[("v0", format!("{}", link_name))],
                ));
            };
            if label.is_empty() {
                continue;
            }
            let (columns, matched_column) = match &link_match.by {
                LinkMatchBy::DisplayValue => {
                    if link.display_columns.is_empty() {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-797f421f80ab",
                            &[
                                ("v0", format!("{}", link.display_name)),
                                ("v1", format!("{}", link.target_table)),
                            ],
                        ));
                    }
                    (link.display_columns.as_slice(), None)
                }
                LinkMatchBy::Column(physical) => {
                    if !self.readable_link_targets.contains(&link.target_id) {
                        return Err(crate::i18n::status_args(
                            tonic::Code::PermissionDenied,
                            "server-import-link-match-unreadable",
                            &[
                                ("link", link.display_name.clone()),
                                ("table", link.target_table.clone()),
                            ],
                        ));
                    }
                    let (public, column) = link
                        .columns
                        .iter()
                        .find(|(_, column)| column.name == *physical)
                        .ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-import-link-match-column",
                                &[
                                    ("link", link.display_name.clone()),
                                    ("table", link.target_table.clone()),
                                    ("column", physical.clone()),
                                ],
                            )
                        })?;
                    (std::slice::from_ref(column), Some(public.as_str()))
                }
            };

            let target_row_id = resolve_label(
                &mut *connection,
                link,
                columns,
                matched_column,
                label,
                Some(&mut self.ids_by_label),
            )
            .await?;
            data.insert(
                link_name.clone(),
                Cell::Link {
                    id: target_row_id,
                    version: None,
                },
            );
        }

        Ok(())
    }
}

impl ImportRowLinks<'_> {
    /// Run after module bindings have consumed their own reference inputs.
    pub(crate) async fn resolve(
        mut self,
        connection: &mut PgConnection,
        table_definition_id: i64,
        data: &mut PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        let bindings = crate::capabilities::registry()
            .value_bindings(&mut *connection, table_definition_id)
            .await?;
        let imports = bindings.import_bindings();
        self.matches.retain(|link_match| {
            !imports
                .iter()
                .any(|binding| link_match.link_column == binding.physical_name)
        });
        self.resolver
            .resolve_row(connection, table_definition_id, &self.matches, data)
            .await
    }
}
