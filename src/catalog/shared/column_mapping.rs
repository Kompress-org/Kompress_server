use common::field_type::FieldType;
use crate::catalog::shared::object_naming::{column_unique_index_name, foreign_key_physical_column};
use common::money::MoneyRounding;
use common::proto::kompress::table_definition::ColumnDefinition;
use common::system_column::{internal_column_names, is_internal_column, is_system_column};
use sqlx::PgExecutor;
use std::collections::{HashMap, HashSet};
use tonic::Status;

#[derive(Debug, Clone)]
pub struct TableColumnMapping {
    pub id: i64,
    pub ordinal: i32,
    pub physical_name: String,
    pub display_name: String,
    pub field_type: FieldType,
    pub rounding: MoneyRounding,
    pub currency: Option<String>,
    pub row_currency: common::row_currency::RowCurrency,
    /// Physical column of whatever generated this one, and the role it plays
    /// for it. Both `None` for a column the user declared.
    ///
    /// The parent is stored physically because that is the name that never
    /// changes; [`companion_display_names`] is what turns it back into the
    /// names a request speaks in.
    pub generated_from_physical_column: Option<String>,
    pub generated_role: Option<String>,
}

impl TableColumnMapping {
    pub(crate) fn preview_value(&self, value: &super::cell::Cell) -> common::proto::kompress::common::CellValue {
        super::option_aliases::public_program_cell(&self.field_type, value).to_proto()
    }

    /// Ordinary user inputs, including editable companions such as a phone
    /// extension. Module-specific outputs need their own replay rules.
    pub(crate) fn accepts_record_input(&self) -> bool {
        let semantics = crate::table_definition::models::column_semantics(
            &self.field_type, self.generated_from_physical_column.as_deref(),
        );
        !semantics.read_only && (semantics.generated
            || (self.generated_from_physical_column.is_none() && self.generated_role.is_none()))
    }
}

/// Which physical column plays each role for a physical parent column.
///
/// The answer comes from what was written when the column was created, so it
/// stays right however either column is renamed: ask for "this phone's
/// country", never for `format!("{parent}_country")`.
#[derive(Debug, Default, Clone)]
pub struct CompanionColumns {
    /// Parent physical name -> role -> companion physical name.
    by_parent_and_role: HashMap<String, HashMap<String, String>>,
    /// Companion physical name -> parent physical name.
    parent_by_companion: HashMap<String, String>,
}

impl CompanionColumns {
    pub fn from_mappings(mappings: &[TableColumnMapping]) -> Self {
        let physical_columns = mappings
            .iter()
            .map(|mapping| mapping.physical_name.as_str())
            .collect::<HashSet<_>>();

        let relationships = mappings
            .iter()
            .filter_map(|mapping| {
                let parent_physical = mapping.generated_from_physical_column.as_deref()?;
                let role = mapping.generated_role.as_deref()?;
                // A parent that is not in the mapping list is a broken
                // relationship rather than a companion of nothing, but there is
                // no caller here to tell: the column is simply not offered, and
                // whatever asked for it says so in its own words.
                if !physical_columns.contains(parent_physical) {
                    return None;
                }
                Some((
                    parent_physical.to_string(),
                    role.to_string(),
                    mapping.physical_name.clone(),
                ))
            })
            .collect::<Vec<_>>();

        let mut by_parent_and_role: HashMap<String, HashMap<String, String>> = HashMap::new();
        for (parent, role, companion) in &relationships {
            by_parent_and_role
                .entry(parent.clone())
                .or_default()
                .insert(role.clone(), companion.clone());
        }
        let parent_by_companion = relationships
            .into_iter()
            .map(|(parent, _, companion)| (companion, parent))
            .collect();

        Self {
            by_parent_and_role,
            parent_by_companion,
        }
    }

    /// The column playing `role` for `parent`, if the table has one.
    pub fn of(&self, parent: &str, role: &str) -> Option<&str> {
        self.by_parent_and_role
            .get(parent)?
            .get(role)
            .map(String::as_str)
    }

    /// The physical column that generated `companion`.
    pub fn parent_of(&self, companion: &str) -> Option<&str> {
        self.parent_by_companion.get(companion).map(String::as_str)
    }

    /// Every companion of `parent`, whatever its role.
    pub fn all_of<'a>(&'a self, parent: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.by_parent_and_role
            .get(parent)
            .into_iter()
            .flat_map(|roles| roles.values())
            .map(String::as_str)
    }
}

pub async fn load_table_column_mappings<'e, E: PgExecutor<'e>>(
    executor: E,
    table_definition_id: i64,
    stored_columns: &[ColumnDefinition],
) -> Result<Vec<TableColumnMapping>, sqlx::Error> {
    let rows = sqlx::query_as!(
        StoredColumnMapping,
        r#"
        SELECT table_definition_id, id, ordinal, physical_name, display_name, field_type,
               rounding, currency, currency_column, currency_fill, currency_source_link,
               currency_source_column, generated_from_physical_column, generated_role
        FROM table_definition_columns
        WHERE table_definition_id = $1 AND child_link_column_id IS NULL
        ORDER BY ordinal
        "#,
        table_definition_id,
    )
    .fetch_all(executor)
    .await?;

    if rows.is_empty() && !stored_columns.is_empty() {
        return Err(sqlx::Error::RowNotFound);
    }

    rows.into_iter().map(read_table_column_mapping).collect()
}

/// [`load_table_column_mappings`] for many tables in one query, keyed by table.
/// A table without columns has no entry.
pub async fn load_table_column_mappings_by_table<'e, E: PgExecutor<'e>>(
    executor: E,
    table_definition_ids: &[i64],
) -> Result<HashMap<i64, Vec<TableColumnMapping>>, sqlx::Error> {
    let rows = sqlx::query_as!(
        StoredColumnMapping,
        r#"
        SELECT table_definition_id, id, ordinal, physical_name, display_name, field_type,
               rounding, currency, currency_column, currency_fill, currency_source_link,
               currency_source_column, generated_from_physical_column, generated_role
        FROM table_definition_columns
        WHERE table_definition_id = ANY($1) AND child_link_column_id IS NULL
        ORDER BY table_definition_id, ordinal
        "#,
        table_definition_ids,
    )
    .fetch_all(executor)
    .await?;

    let mut mappings = HashMap::<i64, Vec<TableColumnMapping>>::new();
    for row in rows {
        mappings
            .entry(row.table_definition_id)
            .or_default()
            .push(read_table_column_mapping(row)?);
    }
    Ok(mappings)
}

struct StoredColumnMapping {
    table_definition_id: i64,
    id: i64,
    ordinal: i32,
    physical_name: String,
    display_name: String,
    field_type: String,
    rounding: String,
    currency: Option<String>,
    currency_column: Option<String>,
    currency_fill: Option<String>,
    currency_source_link: Option<String>,
    currency_source_column: Option<String>,
    generated_from_physical_column: Option<String>,
    generated_role: Option<String>,
}

fn read_table_column_mapping(row: StoredColumnMapping) -> Result<TableColumnMapping, sqlx::Error> {
    Ok(TableColumnMapping {
        id: row.id,
        ordinal: row.ordinal,
        physical_name: row.physical_name,
        display_name: row.display_name,
        field_type: crate::table_definition::models::decode_field_type(&row.field_type, "field_type")?,
        rounding: row.rounding.parse().map_err(|error| sqlx::Error::ColumnDecode {
            index: "rounding".to_string(),
            source: Box::new(error),
        })?,
        currency: row.currency,
        row_currency: crate::column_types::row_currency::decode(
            row.currency_column,
            row.currency_fill,
            row.currency_source_link,
            row.currency_source_column,
        )?,
        generated_from_physical_column: row.generated_from_physical_column,
        generated_role: row.generated_role,
    })
}

/// For each of `table_definition_ids`, which column was generated from which,
/// by the names they carry now.
///
/// The relationship is stored physically, so this is the translation back into
/// the names a client sees. A caller describing a column reads its parent from
/// here rather than taking the column's own name apart -- a name that may never
/// have contained the parent's to begin with.
pub async fn load_generated_from_by_table<'e, E>(
    executor: E,
    table_definition_ids: &[i64],
) -> Result<HashMap<i64, HashMap<String, String>>, sqlx::Error>
where
    E: PgExecutor<'e>,
{
    let rows = sqlx::query!(
        r#"SELECT companion.table_definition_id,
                  companion.display_name AS companion_name,
                  parent.display_name AS parent_name
           FROM table_definition_columns companion
           JOIN table_definition_columns parent
             ON parent.table_definition_id = companion.table_definition_id
            AND parent.physical_name = companion.generated_from_physical_column
           WHERE companion.table_definition_id = ANY($1)
             AND companion.generated_from_physical_column IS NOT NULL"#,
        table_definition_ids,
    )
    .fetch_all(executor)
    .await?;

    let mut by_table: HashMap<i64, HashMap<String, String>> = HashMap::new();
    for row in rows {
        by_table
            .entry(row.table_definition_id)
            .or_default()
            .insert(row.companion_name, row.parent_name);
    }
    Ok(by_table)
}

pub async fn load_internal_column_names<'e, E>(
    executor: E,
    table_definition_id: i64,
) -> Result<HashSet<String>, sqlx::Error>
where
    E: PgExecutor<'e>,
{
    let columns = sqlx::query_scalar!(
        r#"SELECT version_column_name
           FROM table_definition_links
           WHERE source_table_id = $1"#,
        table_definition_id,
    )
    .fetch_all(executor)
    .await?;
    let mut internal = internal_column_names()
        .map(str::to_string)
        .collect::<HashSet<_>>();
    internal.extend(columns);
    Ok(internal)
}

pub fn display_to_physical_map(mappings: &[TableColumnMapping]) -> HashMap<String, String> {
    mappings
        .iter()
        .map(|mapping| (mapping.display_name.clone(), mapping.physical_name.clone()))
        .collect()
}

pub fn physical_to_display_map(mappings: &[TableColumnMapping]) -> HashMap<String, String> {
    mappings
        .iter()
        .map(|mapping| (mapping.physical_name.clone(), mapping.display_name.clone()))
        .collect()
}

pub fn ordered_display_names(mappings: &[TableColumnMapping]) -> Vec<String> {
    let mut ordered: Vec<_> = mappings.iter().collect();
    ordered.sort_by_key(|mapping| mapping.ordinal);
    ordered
        .into_iter()
        .map(|mapping| mapping.display_name.clone())
        .collect()
}

pub fn remap_row_json_to_display_names(
    value: serde_json::Value,
    mappings: &[TableColumnMapping],
) -> Result<serde_json::Value, String> {
    let physical_to_display = physical_to_display_map(mappings);

    match value {
        serde_json::Value::Object(object) => {
            let mut remapped = serde_json::Map::with_capacity(object.len());
            for (key, value) in object {
                if is_internal_column(&key) {
                    continue;
                }
                let final_key = match physical_to_display.get(&key) {
                    Some(display_name) => display_name.clone(),
                    None if is_system_column(&key) => key,
                    None => {
                        return Err("A table column has no public alias mapping".to_string());
                    }
                };
                remapped.insert(final_key, value);
            }
            Ok(serde_json::Value::Object(remapped))
        }
        other => Ok(other),
    }
}

/// Postgres's `foreign_key_violation`.
const FOREIGN_KEY_VIOLATION: &str = "23503";

/// Explain a write that failed because it named a row that is not there.
///
/// A link is stored as a foreign key, so the database is what discovers a
/// dangling reference -- and it reports the constraint, which is named after
/// the physical column. Recovering the alias from it is the whole reason
/// foreign keys are named by [`crate::catalog::shared::object_naming`] instead of by
/// Postgres: without it the caller would be handed an ordinal, and with it the
/// caller is handed the column they wrote.
///
/// A violation this cannot attribute to a column returns `None`, because
/// guessing which column the caller got wrong is worse than saying nothing.
pub fn dangling_link_status(
    error: &sqlx::Error,
    mappings: &[TableColumnMapping],
) -> Option<Status> {
    let database_error = error.as_database_error()?;
    if database_error.code().as_deref() != Some(FOREIGN_KEY_VIOLATION) {
        return None;
    }

    let physical_name = foreign_key_physical_column(database_error.constraint()?)?;
    let alias = match physical_to_display_map(mappings).remove(physical_name) {
        Some(alias) => alias,
        None if is_system_column(physical_name) => physical_name.to_string(),
        None => return None,
    };

    Some(crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-f682a4e7518e",
        &[("v0", format!("{}", alias))],
    ))
}

/// Postgres's `unique_violation`.
const UNIQUE_VIOLATION: &str = "23505";

/// Explain a write that failed because a unique column already holds its value
/// in another active row. The violated index is named after the column's
/// physical name, which leads back to the alias the caller wrote.
pub fn duplicate_value_status(
    error: &sqlx::Error,
    table_name: &str,
    mappings: &[TableColumnMapping],
    groups: &[common::proto::kompress::table_definition::UniqueGroup],
) -> Option<Status> {
    let database_error = error.as_database_error()?;
    if database_error.code().as_deref() != Some(UNIQUE_VIOLATION) {
        return None;
    }
    let index_name = database_error.constraint()?;
    if let Some((_, group)) = groups.iter().enumerate().find(|(position, _)| {
        super::object_naming::group_unique_index_name(table_name, *position as u32) == index_name
    }) {
        let column = group.columns.join(", ");
        let args = &[("v0", column.clone())];
        return Some(common::grpc_error::with_import_row_problem(crate::i18n::status_args(
            tonic::Code::AlreadyExists, "server-group-duplicate", args,
        ), &common::proto::kompress::tables_data::ImportRowProblem {
            title: crate::i18n::text_args("server-import-unique-title", &[]),
            column,
            database: crate::i18n::text_args("server-group-duplicate", args),
            help: crate::i18n::text_args("server-group-help", args),
            ..Default::default()
        }));
    }
    let mapping = mappings.iter().find(|mapping| {
        column_unique_index_name(table_name, &mapping.physical_name) == index_name
    })?;
    let args = &[("table", table_name.to_owned()), ("column", mapping.display_name.clone())];
    Some(common::grpc_error::with_import_row_problem(crate::i18n::status_args(
        tonic::Code::AlreadyExists,
        "server-unique-value-exists",
        &[("v0", mapping.display_name.clone())],
    ), &common::proto::kompress::tables_data::ImportRowProblem {
        title: crate::i18n::text_args("server-import-unique-title", &[]),
        column: mapping.display_name.clone(),
        received: None,
        database: crate::i18n::text_args("server-import-unique-database", args),
        help: crate::i18n::text_args("server-import-unique-help", args),
        ..Default::default()
    }))
}

#[cfg(test)]
mod tests {
    use super::{CompanionColumns, TableColumnMapping, remap_row_json_to_display_names};
    use common::field_type::FieldType;

    fn mapping(physical_name: &str, display_name: &str) -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: physical_name.to_string(),
            display_name: display_name.to_string(),
            field_type: FieldType::Text,
            rounding: common::money::MoneyRounding::None,
            currency: None,
            row_currency: Default::default(),
            generated_from_physical_column: None,
            generated_role: None,
        }
    }

    fn companion(
        physical_name: &str,
        display_name: &str,
        parent_physical: &str,
        role: &str,
    ) -> TableColumnMapping {
        TableColumnMapping {
            generated_from_physical_column: Some(parent_physical.to_string()),
            generated_role: Some(role.to_string()),
            ..mapping(physical_name, display_name)
        }
    }

    /// The companions are found by role, under whatever names they carry -- the
    /// whole point of recording the relationship instead of deriving it.
    #[test]
    fn companions_are_found_by_role_under_any_name() {
        let mappings = vec![
            // Neither the parent nor its companions keep a default name.
            mapping("1", "mobil"),
            companion("2", "klapka", "1", "extension"),
            companion("3", "krajina", "1", "country"),
            mapping("4", "unrelated"),
        ];

        let companions = CompanionColumns::from_mappings(&mappings);

        assert_eq!(companions.of("1", "extension"), Some("2"));
        assert_eq!(companions.of("1", "country"), Some("3"));
        assert_eq!(companions.parent_of("2"), Some("1"));
        assert_eq!(companions.parent_of("3"), Some("1"));
        assert_eq!(companions.of("1", "bban"), None);
        assert_eq!(companions.parent_of("4"), None);
        assert_eq!(companions.of("4", "country"), None);

        let mut all = companions.all_of("1").collect::<Vec<_>>();
        all.sort_unstable();
        assert_eq!(all, ["2", "3"]);
    }

    #[test]
    fn row_mapping_exposes_aliases_and_public_system_columns_only() {
        let row = serde_json::json!({
            "1": "value",
            "id": 7,
            "version": 3,
            "closed_by_user_id": "550e8400-e29b-41d4-a716-446655440000"
        });
        let mapped = remap_row_json_to_display_names(row, &[mapping("1", "code")]).unwrap();

        assert_eq!(mapped, serde_json::json!({"code": "value", "id": 7}));
    }

    #[test]
    fn row_mapping_does_not_leak_an_unmapped_physical_column() {
        let error = remap_row_json_to_display_names(
            serde_json::json!({"1": "value", "2": "secret"}),
            &[mapping("1", "code")],
        )
        .unwrap_err();

        assert!(!error.contains("'2'"));
    }
}
