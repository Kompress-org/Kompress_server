use crate::catalog::object_naming::foreign_key_physical_column;
use common::alias::canonical_alias;
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::system_column::{internal_column_names, is_internal_column, is_system_column};
use sqlx::{PgExecutor, PgPool, Row};
use std::collections::{HashMap, HashSet};
use tonic::Status;

/// Resolves caller spelling to the exact display aliases stored for a table.
/// Equivalent keys are rejected when a request supplies more than one of them.
pub fn resolve_public_data_keys<T>(
    data: &mut HashMap<String, T>,
    public_names: impl IntoIterator<Item = String>,
) -> Result<(), Status> {
    let mut display_by_canonical = HashMap::new();
    for display_name in public_names {
        let canonical = canonical_alias(&display_name);
        if let Some(existing) = display_by_canonical.insert(canonical, display_name.clone())
            && existing != display_name
        {
            return Err(crate::error::internal(format!(
                "Stored column aliases '{}' and '{}' have the same lookup key",
                existing, display_name
            )));
        }
    }

    let original = std::mem::take(data);
    for (supplied_name, value) in original {
        let resolved_name = display_by_canonical
            .get(&canonical_alias(&supplied_name))
            .cloned()
            .unwrap_or(supplied_name.clone());
        if data.insert(resolved_name.clone(), value).is_some() {
            return Err(Status::invalid_argument(format!(
                "Columns '{}' and another supplied key both resolve to '{}'",
                supplied_name, resolved_name
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct TableColumnMapping {
    pub id: i64,
    pub ordinal: i32,
    pub physical_name: String,
    pub display_name: String,
    pub field_type: String,
    pub rounding: String,
    pub currency: Option<String>,
    /// Physical column of whatever generated this one, and the role it plays
    /// for it. Both `None` for a column the user declared.
    ///
    /// The parent is stored physically because that is the name that never
    /// changes; [`companion_display_names`] is what turns it back into the
    /// names a request speaks in.
    pub generated_from_physical_column: Option<String>,
    pub generated_role: Option<String>,
}

/// Which column plays which role for which parent, under the names they
/// currently carry.
///
/// The answer comes from what was written when the column was created, so it
/// stays right however either column is renamed: ask for "this phone's
/// country", never for `format!("{parent}_country")`.
#[derive(Debug, Default, Clone)]
pub struct CompanionColumns {
    /// (parent display name, role) -> companion display name.
    by_parent_and_role: HashMap<(String, String), String>,
    /// Companion display name -> parent display name.
    parent_by_companion: HashMap<String, String>,
}

impl CompanionColumns {
    pub fn from_mappings(mappings: &[TableColumnMapping]) -> Self {
        let display_by_physical = mappings
            .iter()
            .map(|mapping| (mapping.physical_name.as_str(), mapping.display_name.as_str()))
            .collect::<HashMap<_, _>>();

        let relationships = mappings
            .iter()
            .filter_map(|mapping| {
                let parent_physical = mapping.generated_from_physical_column.as_deref()?;
                let role = mapping.generated_role.as_deref()?;
                // A parent that is not in the mapping list is a broken
                // relationship rather than a companion of nothing, but there is
                // no caller here to tell: the column is simply not offered, and
                // whatever asked for it says so in its own words.
                let parent_display = display_by_physical.get(parent_physical)?;
                Some((
                    (*parent_display).to_string(),
                    role.to_string(),
                    mapping.display_name.clone(),
                ))
            })
            .collect::<Vec<_>>();

        let by_parent_and_role = relationships
            .iter()
            .map(|(parent, role, companion)| {
                ((parent.clone(), role.clone()), companion.clone())
            })
            .collect();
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
            .get(&(parent.to_string(), role.to_string()))
            .map(String::as_str)
    }

    /// The column that generated `companion`, under the name it carries now.
    pub fn parent_of(&self, companion: &str) -> Option<&str> {
        self.parent_by_companion
            .get(companion)
            .map(String::as_str)
    }

    /// Every companion of `parent`, whatever its role.
    pub fn all_of<'a>(&'a self, parent: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.by_parent_and_role
            .iter()
            .filter(move |((companion_parent, _), _)| companion_parent == parent)
            .map(|(_, companion)| companion.as_str())
    }
}

pub async fn load_table_column_mappings(
    db_pool: &PgPool,
    table_definition_id: i64,
    stored_columns: &[ColumnDefinition],
) -> Result<Vec<TableColumnMapping>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT id, ordinal, physical_name, display_name, field_type, rounding, currency,
               generated_from_physical_column, generated_role
        FROM table_definition_columns
        WHERE table_definition_id = $1
        ORDER BY ordinal
        "#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await?;

    if rows.is_empty() && !stored_columns.is_empty() {
        return Err(sqlx::Error::RowNotFound);
    }

    rows.into_iter()
        .map(|row| {
            Ok(TableColumnMapping {
                id: row.try_get("id")?,
                ordinal: row.try_get("ordinal")?,
                physical_name: row.try_get("physical_name")?,
                display_name: row.try_get("display_name")?,
                field_type: row.try_get("field_type")?,
                rounding: row.try_get("rounding")?,
                currency: row.try_get("currency")?,
                generated_from_physical_column: row.try_get("generated_from_physical_column")?,
                generated_role: row.try_get("generated_role")?,
            })
        })
        .collect()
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
    let rows = sqlx::query(
        r#"SELECT companion.table_definition_id,
                  companion.display_name AS companion_name,
                  parent.display_name AS parent_name
           FROM table_definition_columns companion
           JOIN table_definition_columns parent
             ON parent.table_definition_id = companion.table_definition_id
            AND parent.physical_name = companion.generated_from_physical_column
           WHERE companion.table_definition_id = ANY($1)
             AND companion.generated_from_physical_column IS NOT NULL"#,
    )
    .bind(table_definition_ids)
    .fetch_all(executor)
    .await?;

    let mut by_table: HashMap<i64, HashMap<String, String>> = HashMap::new();
    for row in rows {
        let table_definition_id: i64 = row.try_get("table_definition_id")?;
        let companion: String = row.try_get("companion_name")?;
        let parent: String = row.try_get("parent_name")?;
        by_table
            .entry(table_definition_id)
            .or_default()
            .insert(companion, parent);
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
    let columns = sqlx::query_scalar::<_, String>(
        r#"SELECT version_column_name
           FROM table_definition_links
           WHERE source_table_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await?;
    let mut internal = internal_column_names().map(str::to_string).collect::<HashSet<_>>();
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
    let mut ordered = mappings.to_vec();
    ordered.sort_by_key(|mapping| mapping.ordinal);
    ordered
        .into_iter()
        .map(|mapping| mapping.display_name)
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
/// foreign keys are named by [`crate::catalog::object_naming`] instead of by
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

    Some(Status::invalid_argument(format!(
        "Column '{alias}' refers to a row that does not exist"
    )))
}

#[cfg(test)]
mod tests {
    use super::{
        CompanionColumns, TableColumnMapping, remap_row_json_to_display_names,
        resolve_public_data_keys,
    };
    use std::collections::HashMap;

    fn mapping(physical_name: &str, display_name: &str) -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: physical_name.to_string(),
            display_name: display_name.to_string(),
            field_type: "text".to_string(),
            rounding: "none".to_string(),
            currency: None,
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

        assert_eq!(companions.of("mobil", "extension"), Some("klapka"));
        assert_eq!(companions.of("mobil", "country"), Some("krajina"));
        assert_eq!(companions.parent_of("klapka"), Some("mobil"));
        assert_eq!(companions.parent_of("krajina"), Some("mobil"));
        assert_eq!(companions.of("mobil", "bban"), None);
        assert_eq!(companions.parent_of("unrelated"), None);
        assert_eq!(companions.of("unrelated", "country"), None);

        let mut all = companions.all_of("mobil").collect::<Vec<_>>();
        all.sort_unstable();
        assert_eq!(all, ["klapka", "krajina"]);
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

    #[test]
    fn public_data_keys_resolve_case_compatibility_and_emoji() {
        let mut data = HashMap::from([("apple".to_string(), 7)]);
        resolve_public_data_keys(&mut data, ["APPLE🙂".to_string()]).unwrap();

        assert_eq!(data, HashMap::from([("APPLE🙂".to_string(), 7)]));
    }

    #[test]
    fn equivalent_public_data_keys_are_ambiguous() {
        let mut data = HashMap::from([
            ("Apple".to_string(), 7),
            ("APPLE🙂".to_string(), 8),
        ]);

        assert!(resolve_public_data_keys(&mut data, ["apple".to_string()]).is_err());
    }
}
