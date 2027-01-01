// src/table_script/dependencies.rs

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use steel::compiler::passes::VisitorMutUnitRef;
use steel::parser::ast::{Atom, ExprKind, If, List, Quote};
use steel::parser::parser::Parser;
use tonic::Status;

pub use common::relationship::{
    RelationshipHop, RelationshipLink, resolve_anchored_relationship_path,
};

use crate::script_support::database_calls::{
    DatabaseCallMatch, is_database_function, match_database_call, nested_expressions_start_at,
};
use crate::script_support::link_resolution::{LinkResolutionError, LinkResolver, ResolvedLink};

#[cfg(test)]
mod tests {
    use super::{
        DependencyAnalyzer, DependencyKind, DependencyType, RelationshipLink,
        resolve_anchored_relationship_path,
    };

    #[test]
    fn dependency_kinds_keep_their_stored_names() {
        for (kind, name) in [
            (DependencyKind::ColumnAccess, "column_access"),
            (DependencyKind::LedgerEffect, "quantity_effect"),
            (DependencyKind::RelatedAggregate, "related_aggregate"),
        ] {
            assert_eq!(kind.as_str(), name);
            assert_eq!(name.parse::<DependencyKind>().unwrap(), kind);
        }
    }

    #[test]
    fn resolves_general_fk_path_through_required_anchor() {
        let links = [("b", "a"), ("a", "m"), ("c", "m"), ("d", "c")]
            .into_iter()
            .map(|(source_table, target_table)| RelationshipLink {
                source_table: source_table.to_string(),
                fk_column: target_table.to_string(),
                target_table: target_table.to_string(),
            })
            .collect::<Vec<_>>();

        let path = resolve_anchored_relationship_path("b", "d", "m", &links)
            .expect("the anchored path should resolve");
        assert_eq!(
            path.iter()
                .map(|hop| (hop.from_table.as_str(), hop.to_table.as_str()))
                .collect::<Vec<_>>(),
            vec![("b", "a"), ("a", "m"), ("m", "c"), ("c", "d")]
        );
    }

    #[test]
    fn extracts_related_collection_aggregates() {
        let analyzer = DependencyAnalyzer::new(1);
        let dependencies = analyzer
            .analyze_script_dependencies(
                r#"(decimal-add (steel_related_aggregate "sum" "c" "amount" "m") (steel_related_count_rows "c" "m") (steel_related_exists "d" "m"))"#,
            )
            .expect("aggregate dependencies should parse");

        assert_eq!(dependencies.len(), 3);
        assert!(dependencies.iter().any(|dependency| {
            dependency.name_in_script == "c"
                && matches!(
                    &dependency.dependency_type,
                    DependencyType::RelatedAggregate { operation, column, .. }
                        if *operation == super::AggregateOperation::Sum && column.as_deref() == Some("amount")
                )
        }));
        assert!(dependencies.iter().any(|dependency| {
            matches!(
                &dependency.dependency_type,
                DependencyType::RelatedAggregate { operation, column, .. }
                    if *operation == super::AggregateOperation::CountRows && column.is_none()
            )
        }));
        assert!(dependencies.iter().any(|dependency| {
            dependency.name_in_script == "d"
                && matches!(
                    &dependency.dependency_type,
                    DependencyType::RelatedAggregate { operation, column, .. }
                        if *operation == super::AggregateOperation::Exists && column.is_none()
                )
        }));
    }

    #[test]
    fn dependency_extraction_uses_steel_syntax_not_string_contents() {
        let analyzer = DependencyAnalyzer::new(1);
        let dependencies = analyzer
            .analyze_script_dependencies(
                r#"(if #true "(steel_get_column \"secret\" \"value\")" (steel_get_column "orders" "amount"))"#,
            )
            .expect("valid Steel should parse");

        assert_eq!(dependencies.len(), 1);
        assert_eq!(dependencies[0].name_in_script, "orders");
    }

    #[test]
    fn rejects_dynamic_database_function_arguments() {
        let analyzer = DependencyAnalyzer::new(1);
        let error = analyzer
            .analyze_script_dependencies(r#"(steel_get_column "orders" column-name)"#)
            .expect_err("database arguments must be literals");

        assert!(matches!(
            error,
            super::DependencyError::ScriptParseError { .. }
        ));
    }

    #[test]
    fn rejects_database_functions_used_as_values() {
        let analyzer = DependencyAnalyzer::new(1);
        let error = analyzer
            .analyze_script_dependencies(
                r#"(let ([read-column steel_get_column]) (read-column "orders" "amount"))"#,
            )
            .expect_err("database functions must only appear as direct calls");

        assert!(matches!(
            error,
            super::DependencyError::ScriptParseError { .. }
        ));
    }

    #[test]
    fn presence_guard_only_makes_the_guarded_read_optional() {
        let analyzer = DependencyAnalyzer::new(1);
        let guarded = r#"(if (has-var? "rate") (steel_get_column "rate") 0)"#;
        let inputs = analyzer.analyze_script_dependencies(guarded).unwrap();
        assert_eq!(inputs.len(), 1);
        assert!(matches!(inputs[0].dependency_type, DependencyType::ColumnAccess {
            origin: super::ColumnAccessOrigin::Presence, ..
        }));
        let other = format!(r#"(decimal-add {guarded} (steel_get_column "rate"))"#);
        assert_eq!(analyzer.analyze_script_dependencies(&other).unwrap().len(), 2);
    }

    #[test]
    fn quantity_effect_keeps_target_and_amount_dependencies() {
        let analyzer = DependencyAnalyzer::new(1);
        let dependencies = analyzer
            .analyze_script_dependencies(
                r#"(quantity-add "product" "stock" (steel_get_column "delivery" "quantity"))"#,
            )
            .unwrap();

        assert!(dependencies.iter().any(|dependency| {
            dependency.name_in_script == "product"
                && matches!(
                    &dependency.dependency_type,
                    DependencyType::LedgerEffect { operation, column }
                        if *operation == super::LedgerEffectOperation::Add && column == "stock"
                )
        }));
        assert!(dependencies.iter().any(|dependency| {
            dependency.name_in_script == "delivery"
                && matches!(
                    &dependency.dependency_type,
                    DependencyType::ColumnAccess { column, .. } if column == "quantity"
                )
        }));
        let quantity_dependency = dependencies
            .iter()
            .find(|dependency| {
                matches!(
                    &dependency.dependency_type,
                    DependencyType::LedgerEffect { .. }
                )
            })
            .unwrap();
        let stored =
            serde_json::to_value(quantity_dependency.dependency_type.to_context("product"))
                .unwrap();
        assert!(matches!(
            serde_json::from_value::<super::ScriptDependencyContext>(stored).unwrap(),
            super::ScriptDependencyContext::LedgerEffect { .. }
        ));
    }
}

/// Represents a dependency relationship between tables in Steel scripts.
#[derive(Debug, Clone)]
pub struct Dependency {
    /// The first argument of the call, exactly as the script wrote it: a link
    /// alias, or a table name where one link makes it unambiguous. Meaningless
    /// on its own -- read `resolved` for what it points at.
    pub name_in_script: String,
    pub dependency_type: DependencyType,
    pub context: Option<Value>,
    /// What that name turned out to mean. Filled in by
    /// [`DependencyAnalyzer::resolve_dependencies`] before the dependency is
    /// stored or validated against.
    pub resolved: Option<ResolvedLink>,
}

impl Dependency {
    pub(crate) fn new(name_in_script: String, dependency_type: DependencyType) -> Self {
        Self {
            name_in_script,
            dependency_type,
            context: None,
            resolved: None,
        }
    }

    /// The table this dependency ends at, once resolved.
    pub fn target_table(&self) -> Option<&str> {
        self.resolved
            .as_ref()
            .map(|resolved| resolved.target_table.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[derive(strum::IntoStaticStr)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
#[strum(serialize_all = "snake_case")]
pub enum DependencyKind {
    ColumnAccess,
    #[serde(rename = "quantity_effect")]
    #[sqlx(rename = "quantity_effect")]
    #[strum(serialize = "quantity_effect")]
    LedgerEffect,
    RelatedAggregate,
}

impl DependencyKind {
    pub fn as_str(self) -> &'static str {
        self.into()
    }
}

impl std::str::FromStr for DependencyKind {
    type Err = serde::de::value::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::deserialize(serde::de::value::StrDeserializer::new(value))
    }
}

impl From<DependencyKind> for common::proto::kompress::table_script::ScriptDependencyKind {
    fn from(kind: DependencyKind) -> Self {
        match kind {
            DependencyKind::ColumnAccess => Self::ColumnAccess,
            DependencyKind::LedgerEffect => Self::LedgerEffect,
            DependencyKind::RelatedAggregate => Self::RelatedAggregate,
        }
    }
}

pub use common::script_operations::{AggregateOperation, LedgerEffectOperation};

/// How a column-read call identifies the row it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnAccessOrigin {
    /// `(steel_get_column "<col>")` — always the script's own row.
    OwnRow,
    /// `has-var?` reads the presence of an own-row value, including linked values.
    Presence,
    /// `(steel_get_column "<link>" "<col>")` — always a declared link.
    Link,
}

/// Types of dependencies that can exist between tables in Steel scripts.
#[derive(Debug, Clone)]
pub enum DependencyType {
    /// Direct column access via 1-arg or 2-arg `steel_get_column`
    ColumnAccess {
        column: String,
        origin: ColumnAccessOrigin,
    },
    LedgerEffect {
        operation: LedgerEffectOperation,
        column: String,
    },
    RelatedAggregate {
        operation: AggregateOperation,
        column: Option<String>,
        via_table: String,
        path: Vec<RelationshipHop>,
    },
}

impl DependencyType {
    /// Returns the string representation used in the database.
    pub fn as_str(&self) -> &'static str {
        match self {
            DependencyType::ColumnAccess { .. } => DependencyKind::ColumnAccess.as_str(),
            DependencyType::LedgerEffect { .. } => DependencyKind::LedgerEffect.as_str(),
            DependencyType::RelatedAggregate { .. } => DependencyKind::RelatedAggregate.as_str(),
        }
    }
}

/// Strongly-typed JSON for script_dependencies.context_info
/// Using untagged so JSON stays minimal (no "type" field), and we can still
/// deserialize it into a proper enum.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ScriptDependencyContext {
    RelatedAggregate {
        operation: AggregateOperation,
        column: Option<String>,
        via_table: String,
        path: Vec<RelationshipHop>,
    },
    LedgerEffect {
        operation: LedgerEffectOperation,
        column: String,
        /// The link alias the effect was written against, stored for the same
        /// reason as on `ColumnAccess`: a ledger effect takes the same
        /// first argument and it cannot be reconstructed from the table.
        name_in_script: String,
    },
    ColumnAccess {
        column: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        presence_only: bool,
        /// The first argument exactly as the script wrote it. The Steel runtime
        /// looks its inputs up by that text, so it is stored rather than
        /// reconstructed -- the alias naming the link is the only name the
        /// script carries, and the table it reaches is not written anywhere.
        name_in_script: String,
    },
}

impl ScriptDependencyContext {
    pub fn kind(&self) -> DependencyKind {
        match self {
            Self::ColumnAccess { .. } => DependencyKind::ColumnAccess,
            Self::LedgerEffect { .. } => DependencyKind::LedgerEffect,
            Self::RelatedAggregate { .. } => DependencyKind::RelatedAggregate,
        }
    }
}

impl DependencyType {
    /// Convert this dependency into its JSON context struct.
    pub fn to_context(&self, name_in_script: &str) -> ScriptDependencyContext {
        match self {
            DependencyType::ColumnAccess { column, origin } => ScriptDependencyContext::ColumnAccess {
                column: column.clone(),
                presence_only: *origin == ColumnAccessOrigin::Presence,
                name_in_script: name_in_script.to_string(),
            },
            DependencyType::LedgerEffect { operation, column } => {
                ScriptDependencyContext::LedgerEffect {
                    operation: *operation,
                    column: column.clone(),
                    name_in_script: name_in_script.to_string(),
                }
            }
            DependencyType::RelatedAggregate {
                operation,
                column,
                via_table,
                path,
            } => ScriptDependencyContext::RelatedAggregate {
                operation: *operation,
                column: column.clone(),
                via_table: via_table.clone(),
                path: path.clone(),
            },
        }
    }
}

/// Errors that can occur during dependency analysis.
#[derive(Debug)]
pub enum DependencyError {
    InvalidTableReference {
        table_name: String,
        script_context: String,
    },
    ScriptParseError {
        error: String,
    },
    DatabaseError {
        error: sqlx::Error,
    },
    /// A dependency the server itself left incomplete.
    InvalidDependency {
        error: String,
    },
    /// A name in a script matched no link, or a table reached by several.
    LinkResolution(LinkResolutionError),
}

impl From<DependencyError> for Status {
    fn from(error: DependencyError) -> Self {
        match error {
            DependencyError::InvalidTableReference {
                table_name,
                script_context,
            } => crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-script-table-missing",
                &[("table", table_name), ("script", script_context)],
            ),
            DependencyError::ScriptParseError { error } => crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-detail-4522195289f1",
                &[("detail0", format!("{}", error))],
            ),
            DependencyError::DatabaseError { error } => {
                crate::error::internal_with("Database error", error)
            }
            DependencyError::InvalidDependency { error } => {
                crate::error::internal(format!("Database error: {}", error))
            }
            DependencyError::LinkResolution(error) => error.into(),
        }
    }
}

/// Analyzes Steel scripts to extract table dependencies and validate referential integrity.
///
/// This analyzer identifies how tables reference each other through Steel function calls
/// and ensures that structured access respects table link constraints.
pub struct DependencyAnalyzer {
    schema_id: i64,
}

#[derive(Default)]
struct DatabaseDependencyExtractor {
    guarded: Vec<String>,
    dependencies: Vec<Dependency>,
    error: Option<String>,
}

impl DatabaseDependencyExtractor {
    fn set_error(&mut self, message: impl Into<String>) {
        if self.error.is_none() {
            self.error = Some(message.into());
        }
    }

    fn literal_argument(list: &List, index: usize, function: &str) -> Result<String, String> {
        list.args
            .get(index)
            .and_then(ExprKind::to_string_literal)
            .ok_or_else(|| {
                crate::i18n::text_args(
                    "server-script-static-argument",
                    &[
                        ("function", function.to_string()),
                        ("position", index.to_string()),
                    ],
                )
            })
    }

    fn extract_direct_call(&mut self, list: &List, function: &str) {
        let dependency = match function {
            "steel_get_column" | "has-var?" if list.args.len() == 2 => {
                let column = match Self::literal_argument(list, 1, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                // The guard already records this input, including changes to its value.
                if function == "steel_get_column" && self.guarded.contains(&column) {
                    return;
                }
                Dependency::new(
                    String::new(),
                    DependencyType::ColumnAccess {
                        column,
                        origin: if function == "has-var?" {
                            ColumnAccessOrigin::Presence
                        } else {
                            ColumnAccessOrigin::OwnRow
                        },
                    },
                )
            }
            "steel_get_column" => {
                let table = match Self::literal_argument(list, 1, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                let column = match Self::literal_argument(list, 2, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                Dependency::new(
                    table,
                    DependencyType::ColumnAccess {
                        column,
                        origin: ColumnAccessOrigin::Link,
                    },
                )
            }
            "quantity-add" | "quantity-subtract" | "boolean-contribute" | "enum-push" => {
                let table = match Self::literal_argument(list, 1, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                let column = match Self::literal_argument(list, 2, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                Dependency::new(
                    table,
                    DependencyType::LedgerEffect {
                        operation: match function {
                            "quantity-add" => LedgerEffectOperation::Add,
                            "quantity-subtract" => LedgerEffectOperation::Subtract,
                            "enum-push" => LedgerEffectOperation::Enum,
                            _ => LedgerEffectOperation::Boolean,
                        },
                        column,
                    },
                )
            }
            "steel_related_aggregate" => {
                let operation = match Self::literal_argument(list, 1, function) {
                    Ok(value) => match value.parse::<AggregateOperation>() {
                        Ok(operation) => operation,
                        Err(error) => return self.set_error(error.to_string()),
                    },
                    Err(error) => return self.set_error(error),
                };
                let table = match Self::literal_argument(list, 2, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                let column = match Self::literal_argument(list, 3, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                let via_table = match Self::literal_argument(list, 4, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                Dependency::new(
                    table,
                    DependencyType::RelatedAggregate {
                        operation,
                        column: Some(column),
                        via_table,
                        path: Vec::new(),
                    },
                )
            }
            "steel_related_count_rows" | "steel_related_exists" => {
                let table = match Self::literal_argument(list, 1, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                let via_table = match Self::literal_argument(list, 2, function) {
                    Ok(value) => value,
                    Err(error) => return self.set_error(error),
                };
                Dependency::new(
                    table,
                    DependencyType::RelatedAggregate {
                        operation: if function == "steel_related_count_rows" {
                            AggregateOperation::CountRows
                        } else {
                            AggregateOperation::Exists
                        },
                        column: None,
                        via_table,
                        path: Vec::new(),
                    },
                )
            }
            _ => return,
        };
        self.dependencies.push(dependency);
    }
}

impl<'a> VisitorMutUnitRef<'a> for DatabaseDependencyExtractor {
    fn visit_if(&mut self, branch: &'a If) {
        self.visit(&branch.test_expr);
        let depth = self.guarded.len();
        if let ExprKind::List(test) = &branch.test_expr
            && test.first_ident().is_some_and(|name| name.resolve() == "has-var?")
            && let Some(column) = test.args.get(1).and_then(ExprKind::to_string_literal)
        {
            self.guarded.push(column);
        }
        self.visit(&branch.then_expr);
        self.guarded.truncate(depth);
        self.visit(&branch.else_expr);
    }

    fn visit_list(&mut self, list: &'a List) {
        if self.error.is_some() {
            return;
        }
        if let Some(function) = list.first_ident().map(|identifier| identifier.resolve()) {
            match match_database_call(function, list.args.len().saturating_sub(1)) {
                DatabaseCallMatch::Valid(_) => {
                    self.extract_direct_call(list, function);
                    if let Some(first_nested) = nested_expressions_start_at(function) {
                        for expression in list.args.iter().skip(first_nested) {
                            self.visit(expression);
                        }
                    }
                    return;
                }
                DatabaseCallMatch::InvalidArity(error) => return self.set_error(error),
                DatabaseCallMatch::NotDatabaseCall => {}
            }
        }
        for expression in &list.args {
            self.visit(expression);
        }
    }

    fn visit_atom(&mut self, atom: &'a Atom) {
        if let Some(identifier) = atom.ident().map(|identifier| identifier.resolve()) {
            if is_database_function(identifier) {
                self.set_error(crate::i18n::text_args(
                    "server-script-direct-call",
                    &[("function", identifier.to_string())],
                ));
            }
        }
    }

    fn visit_quote(&mut self, _quote: &'a Quote) {}
}

/// Presence checks guard optional reads in event conditions just as they
/// do in computed columns. Transition predicates can observe a cleared cell.
pub(crate) fn required_own_inputs(condition: &ExprKind) -> Result<Vec<String>, Status> {
    let mut extractor = DatabaseDependencyExtractor::default();
    extractor.visit(condition);
    if let Some(error) = extractor.error {
        return Err(Status::invalid_argument(error));
    }
    Ok(extractor.dependencies.into_iter().filter_map(|dep| match dep.dependency_type {
        DependencyType::ColumnAccess { column, origin: ColumnAccessOrigin::OwnRow } => Some(column),
        _ => None,
    }).collect())
}

impl DependencyAnalyzer {
    /// Creates a new dependency analyzer for the specified schema.
    pub fn new(schema_id: i64) -> Self {
        Self { schema_id }
    }

    /// Analyzes a Steel script to extract all table dependencies.
    ///
    /// Uses Steel's syntax tree to identify direct database calls. Their names,
    /// arities, and nested-expression positions come from `database_calls`.
    ///
    /// # Arguments
    /// * `script` - The Steel script code to analyze
    /// # Returns
    /// * `Ok(Vec<Dependency>)` - List of identified dependencies
    /// * `Err(DependencyError)` - If script parsing fails
    pub fn analyze_script_dependencies(
        &self,
        script: &str,
    ) -> Result<Vec<Dependency>, DependencyError> {
        let mut dependencies = Vec::new();

        // Extract dependencies from executable syntax, excluding comments and
        // quoted data.
        dependencies.extend(self.extract_function_calls(script)?);

        // Deduplication keys on the name as written rather than the table it
        // resolves to:
        // "buyer" and "seller" read the same column of the same table through
        // different links, and both dependencies have to survive.
        let mut seen = HashSet::new();
        dependencies.retain(|dependency| {
            let context = serde_json::to_string(
                &dependency
                    .dependency_type
                    .to_context(&dependency.name_in_script),
            )
            .unwrap_or_default();
            seen.insert((dependency.name_in_script.clone(), context))
        });

        Ok(dependencies)
    }

    /// Extracts Steel function calls that create table dependencies.
    fn extract_function_calls(&self, script: &str) -> Result<Vec<Dependency>, DependencyError> {
        let expressions =
            Parser::parse(script).map_err(|error| DependencyError::ScriptParseError {
                error: error.to_string(),
            })?;
        let mut extractor = DatabaseDependencyExtractor::default();
        for expression in &expressions {
            extractor.visit(expression);
        }
        match extractor.error {
            Some(error) => Err(DependencyError::ScriptParseError { error }),
            None => Ok(extractor.dependencies),
        }
    }

    pub async fn resolve_related_aggregate_paths(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        source_table_id: i64,
        dependencies: &mut [Dependency],
    ) -> Result<(), DependencyError> {
        let source_table = sqlx::query_scalar!(
            "SELECT table_name FROM table_definitions WHERE deleted = FALSE AND id = $1 AND schema_id = $2",
            source_table_id,
            self.schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| DependencyError::DatabaseError { error })?;

        let links = sqlx::query_as!(
            RelationshipLink,
            r#"SELECT source.table_name AS source_table, target.table_name AS target_table,
                      link_column.physical_name AS fk_column
               FROM table_definition_links link
               JOIN table_definitions source ON source.id = link.source_table_id AND source.deleted = FALSE
               JOIN table_definitions target ON target.id = link.linked_table_id AND target.deleted = FALSE
               JOIN table_definition_columns link_column ON link_column.id = link.column_id
               WHERE source.schema_id = $1 AND target.schema_id = $1"#,
            self.schema_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| DependencyError::DatabaseError { error })?;

        for dependency in dependencies {
            let DependencyType::RelatedAggregate {
                via_table, path, ..
            } = &mut dependency.dependency_type
            else {
                continue;
            };
            // An aggregate names the table at the far end of a path, not a
            // link, so its first argument is a table name and needs no link
            // resolution.
            *path = resolve_anchored_relationship_path(
                &source_table,
                &dependency.name_in_script,
                via_table,
                &links,
            )
            .map_err(|message| DependencyError::InvalidTableReference {
                table_name: dependency.name_in_script.clone(),
                script_context: message,
            })?;
        }
        Ok(())
    }

    /// Turns the name every dependency carries into a concrete link.
    ///
    /// Dependencies are read off the stored script, so those names are already
    /// real column names; this pairs each one with the link it belongs to so
    /// the link's id can be stored alongside.
    ///
    /// Aggregates keep their name as a table name -- they travel a resolved
    /// path, not a single link -- so they are looked up by name.
    pub async fn resolve_dependencies(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        source_table_id: i64,
        dependencies: &mut [Dependency],
    ) -> Result<(), DependencyError> {
        let resolver = LinkResolver::load(tx, source_table_id)
            .await
            .map_err(|error| DependencyError::LinkResolution(error))?;

        for dependency in dependencies.iter_mut() {
            if matches!(
                dependency.dependency_type,
                DependencyType::RelatedAggregate { .. }
            ) {
                let target = sqlx::query!(
                    "SELECT id, table_name FROM table_definitions WHERE deleted = FALSE AND schema_id = $1 AND canonical_table_name = $2",
                    self.schema_id,
                    common::alias::canonical_table_name(&dependency.name_in_script),
                )
                .fetch_optional(&mut **tx)
                .await
                .map_err(|error| DependencyError::DatabaseError { error })?
                .ok_or_else(|| DependencyError::InvalidTableReference {
                    table_name: dependency.name_in_script.clone(),
                    script_context: crate::i18n::text_args("server-detail-72e9901361b4", &[("v0", format!("{}", dependency.name_in_script))]),
                })?;
                dependency.resolved = Some(ResolvedLink {
                    target_table_id: target.id,
                    target_table: target.table_name,
                    link: None,
                });
                continue;
            }

            dependency.resolved = Some(match &dependency.dependency_type {
                DependencyType::ColumnAccess {
                    origin: ColumnAccessOrigin::OwnRow | ColumnAccessOrigin::Presence,
                    ..
                } => resolver.own_table(),
                DependencyType::LedgerEffect { .. }
                | DependencyType::ColumnAccess {
                    origin: ColumnAccessOrigin::Link,
                    ..
                } => resolver
                    .resolve_stored(&dependency.name_in_script)
                    .map_err(DependencyError::LinkResolution)?,
                DependencyType::RelatedAggregate { .. } => unreachable!(),
            });
        }

        Ok(())
    }

    /// Saves dependencies to the database within an existing transaction.
    ///
    /// This function replaces all existing dependencies for a script with the new set,
    /// ensuring the database reflects the current script analysis results.
    ///
    /// # Arguments
    /// * `tx` - Database transaction for atomic updates
    /// * `script_id` - ID of the script these dependencies belong to
    /// * `table_id` - ID of the table containing the script
    /// * `dependencies` - Dependencies to save
    pub async fn save_dependencies(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        script_id: i64,
        table_id: i64,
        dependencies: &[Dependency],
    ) -> Result<(), DependencyError> {
        // Clear existing dependencies for this script
        sqlx::query!(
            "DELETE FROM script_dependencies WHERE script_id = $1",
            script_id
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| DependencyError::DatabaseError { error })?;

        // Insert new dependencies
        for dep in dependencies {
            let resolved = dep
                .resolved
                .as_ref()
                .ok_or_else(|| DependencyError::InvalidDependency {
                    error: crate::i18n::text_args(
                        "server-detail-e58d554d677e",
                        &[("v0", format!("{}", dep.name_in_script))],
                    ),
                })?;

            let value = serde_json::to_value(dep.dependency_type.to_context(&dep.name_in_script))
                .map_err(|e| DependencyError::InvalidDependency {
                error: format!("Failed to serialize dependency type: {}", e),
            })?;
            let link_column_id = resolved.link.as_ref().map(|link| link.column_id);
            sqlx::query!(
                r#"INSERT INTO script_dependencies
                   (script_id, source_table_id, target_table_id, dependency_type, context_info,
                    link_column_id)
                   VALUES ($1, $2, $3, $4, $5, $6)"#,
                script_id,
                table_id,
                resolved.target_table_id,
                dep.dependency_type.as_str(),
                value,
                link_column_id,
            )
            .execute(&mut **tx)
            .await
            .map_err(|error| DependencyError::DatabaseError { error })?;
        }

        Ok(())
    }
}
