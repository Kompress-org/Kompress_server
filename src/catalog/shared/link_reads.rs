//! What a link shows of its target row: the target's row label and the
//! columns its linked values read. Search fan-out and in-place edit checks
//! both follow a change through links with this, so they agree.

use std::collections::BTreeSet;

use sqlx::PgConnection;

pub(crate) struct LinkReads {
    /// Target columns in the target's row label.
    label: Vec<String>,
    /// (target column read, linked-value column on the linking table, whether
    /// that value is COPIED and so reads the saved version). A COPIED link
    /// carries only COPIED values.
    values: Vec<(String, String, bool)>,
}

impl LinkReads {
    /// Every target column this link shows.
    pub(crate) fn shown(&self) -> impl Iterator<Item = &str> {
        self.label.iter().chain(self.values.iter().map(|(source, _, _)| source)).map(String::as_str)
    }

    /// Whether changing `changed` target columns changes the link's label.
    pub(crate) fn label_changed(&self, changed: &BTreeSet<String>) -> bool {
        self.label.iter().any(|column| changed.contains(column))
    }

    /// The linked-value columns that change when `changed` target columns change.
    pub(crate) fn changed_values(&self, changed: &BTreeSet<String>) -> BTreeSet<String> {
        self.values
            .iter()
            .filter(|(source, _, _)| changed.contains(source))
            .map(|(_, output, _)| output.clone())
            .collect()
    }

    /// The source and linked-value columns that follow a change at once.
    pub(crate) fn changed_live_values(
        &self,
        changed: &BTreeSet<String>,
    ) -> impl Iterator<Item = (&str, &str)> {
        self.values
            .iter()
            .filter(|(source, _, copied)| !*copied && changed.contains(source))
            .map(|(source, output, _)| (source.as_str(), output.as_str()))
    }

    /// The COPIED linked-value columns that change when `changed` target columns change.
    pub(crate) fn changed_copied_values(&self, changed: &BTreeSet<String>) -> BTreeSet<String> {
        self.values
            .iter()
            .filter(|(source, _, copied)| *copied && changed.contains(source))
            .map(|(_, output, _)| output.clone())
            .collect()
    }
}

pub(crate) async fn load(
    connection: &mut PgConnection,
    link_column_id: i64,
) -> Result<LinkReads, sqlx::Error> {
    let label = sqlx::query_scalar!(
        "SELECT target.physical_name FROM table_definition_links link
         JOIN table_definitions target_table ON target_table.id = link.linked_table_id
         JOIN table_definition_columns target ON target.table_definition_id = target_table.id
         WHERE link.column_id = $1 AND target_table.deleted = FALSE AND target.display_name = ANY(target_table.row_display_columns)",
        link_column_id,
    )
    .fetch_all(&mut *connection)
    .await?;
    // A linked money value also shows its source amount's currency.
    let values = sqlx::query!(
        r#"SELECT read.column_name AS "column_name!", output.physical_name, projection.mode = $2 AS "copied!"
         FROM table_definition_link_projections projection
         JOIN table_definition_columns source ON source.id = projection.source_column_id
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         CROSS JOIN LATERAL (VALUES (source.physical_name), (source.currency_column), (source.currency_source_link)) read(column_name)
         WHERE projection.link_column_id = $1 AND read.column_name IS NOT NULL"#,
        link_column_id,
        common::proto::kompress::table_definition::LinkMode::Copied as i16,
    )
    .fetch_all(&mut *connection)
    .await?
    .into_iter()
    .map(|row| (row.column_name, row.physical_name, row.copied))
    .collect();
    Ok(LinkReads { label, values })
}

/// Adds the columns generated from `changed` ones (converted amounts, rates,
/// currency companions): they change with their source.
pub(crate) async fn with_generated(
    connection: &mut PgConnection,
    table_definition_id: i64,
    mut changed: BTreeSet<String>,
) -> Result<BTreeSet<String>, sqlx::Error> {
    let sources = changed.iter().cloned().collect::<Vec<_>>();
    changed.extend(
        sqlx::query_scalar!(
            "SELECT physical_name FROM table_definition_columns
             WHERE table_definition_id = $1 AND generated_from_physical_column = ANY($2)",
            table_definition_id,
            &sources,
        )
        .fetch_all(&mut *connection)
        .await?,
    );
    Ok(changed)
}
