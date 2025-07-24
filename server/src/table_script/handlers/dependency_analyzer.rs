// src/table_script/handlers/dependency_analyzer.rs

use std::collections::HashMap;
use tonic::Status;
use sqlx::PgPool;
use serde_json::{json, Value};

#[derive(Clone, Copy, PartialEq)]
enum NodeState {
    Unvisited,
    Visiting,  // Currently in recursion stack
    Visited,   // Completely processed
}

#[derive(Debug, Clone)]
pub struct Dependency {
    pub target_table: String,
    pub dependency_type: DependencyType,
    pub context: Option<Value>,
}

#[derive(Debug, Clone)]
pub enum DependencyType {
    ColumnAccess { column: String },
    IndexedAccess { column: String, index: i64 },
    SqlQuery { query_fragment: String },
}

impl DependencyType {
    pub fn as_str(&self) -> &'static str {
        match self {
            DependencyType::ColumnAccess { .. } => "column_access",
            DependencyType::IndexedAccess { .. } => "indexed_access",
            DependencyType::SqlQuery { .. } => "sql_query",
        }
    }

    pub fn context_json(&self) -> Value {
        match self {
            DependencyType::ColumnAccess { column } => {
                json!({ "column": column })
            }
            DependencyType::IndexedAccess { column, index } => {
                json!({ "column": column, "index": index })
            }
            DependencyType::SqlQuery { query_fragment } => {
                json!({ "query_fragment": query_fragment })
            }
        }
    }
}

#[derive(Debug)]
pub enum DependencyError {
    CircularDependency {
        cycle_path: Vec<String>,
        involving_script: String
    },
    InvalidTableReference {
        table_name: String,
        script_context: String
    },
    ScriptParseError {
        error: String
    },
    DatabaseError {
        error: String
    },
}

impl From<DependencyError> for Status {
    fn from(error: DependencyError) -> Self {
        match error {
            DependencyError::CircularDependency { cycle_path, involving_script } => {
                Status::failed_precondition(format!(
                    "Circular dependency detected in script for '{}': {}",
                    involving_script,
                    cycle_path.join(" -> ")
                ))
            }
            DependencyError::InvalidTableReference { table_name, script_context } => {
                Status::not_found(format!(
                    "Table '{}' referenced in script '{}' does not exist",
                    table_name, script_context
                ))
            }
            DependencyError::ScriptParseError { error } => {
                Status::invalid_argument(format!("Script parsing failed: {}", error))
            }
            DependencyError::DatabaseError { error } => {
                Status::internal(format!("Database error: {}", error))
            }
        }
    }
}

pub struct DependencyAnalyzer {
    schema_id: i64,
    pool: PgPool,
}

impl DependencyAnalyzer {
    pub fn new(schema_id: i64, pool: PgPool) -> Self {
        Self { schema_id, pool }
    }

    /// Analyzes a Steel script to extract all table dependencies
    /// Uses regex patterns to find function calls that create dependencies
    /// 
    /// # Arguments
    /// * `script` - The Steel script to analyze
    /// * `current_table_name` - Name of the table this script belongs to (for self-references)
    pub fn analyze_script_dependencies(&self, script: &str, current_table_name: &str) -> Result<Vec<Dependency>, DependencyError> {
        let mut dependencies = Vec::new();

        // Extract function calls and SQL dependencies using regex
        dependencies.extend(self.extract_function_calls(script)?);
        dependencies.extend(self.extract_sql_dependencies(script)?);

        // Extract get-var calls (for transformed scripts with variables)
        dependencies.extend(self.extract_get_var_calls(script, current_table_name)?);

        // Extract direct variable references like @price, @quantity
        dependencies.extend(self.extract_variable_references(script, current_table_name)?);

        Ok(dependencies)
    }

    /// Extract function calls using regex patterns
    fn extract_function_calls(&self, script: &str) -> Result<Vec<Dependency>, DependencyError> {
        let mut dependencies = Vec::new();

        // Look for steel_get_column patterns
        let column_pattern = regex::Regex::new(r#"\(\s*steel_get_column\s+"([^"]+)"\s+"([^"]+)""#)
            .map_err(|e: regex::Error| DependencyError::ScriptParseError { error: e.to_string() })?;

        for caps in column_pattern.captures_iter(script) {
            let table = caps[1].to_string();
            let column = caps[2].to_string();
            dependencies.push(Dependency {
                target_table: table,
                dependency_type: DependencyType::ColumnAccess { column },
                context: None,
            });
        }

        // Look for steel_get_column_with_index patterns
        let indexed_pattern = regex::Regex::new(r#"\(\s*steel_get_column_with_index\s+"([^"]+)"\s+(\d+)\s+"([^"]+)""#)
            .map_err(|e: regex::Error| DependencyError::ScriptParseError { error: e.to_string() })?;

        for caps in indexed_pattern.captures_iter(script) {
            let table = caps[1].to_string();
            let index: i64 = caps[2].parse()
                .map_err(|e: std::num::ParseIntError| DependencyError::ScriptParseError { error: e.to_string() })?;
            let column = caps[3].to_string();
            dependencies.push(Dependency {
                target_table: table,
                dependency_type: DependencyType::IndexedAccess { column, index },
                context: None,
            });
        }

        Ok(dependencies)
    }

    /// Extract get-var calls as dependencies (for transformed scripts with variables)
    /// These are self-references to the current table
    fn extract_get_var_calls(&self, script: &str, current_table_name: &str) -> Result<Vec<Dependency>, DependencyError> {
        let mut dependencies = Vec::new();

        // Look for get-var patterns in transformed scripts: (get-var "variable")
        let get_var_pattern = regex::Regex::new(r#"\(get-var\s+"([^"]+)"\)"#)
            .map_err(|e: regex::Error| DependencyError::ScriptParseError { error: e.to_string() })?;

        for caps in get_var_pattern.captures_iter(script) {
            let variable_name = caps[1].to_string();
            dependencies.push(Dependency {
                target_table: current_table_name.to_string(), // Use actual table name
                dependency_type: DependencyType::ColumnAccess { column: variable_name },
                context: None,
            });
        }

        Ok(dependencies)
    }

    /// Extract direct variable references like @price, @quantity
    /// These are self-references to the current table
    fn extract_variable_references(&self, script: &str, current_table_name: &str) -> Result<Vec<Dependency>, DependencyError> {
        let mut dependencies = Vec::new();

        // Look for @variable patterns: @price, @quantity, etc.
        let variable_pattern = regex::Regex::new(r#"@([a-zA-Z_][a-zA-Z0-9_]*)"#)
            .map_err(|e: regex::Error| DependencyError::ScriptParseError { error: e.to_string() })?;

        for caps in variable_pattern.captures_iter(script) {
            let variable_name = caps[1].to_string();
            dependencies.push(Dependency {
                target_table: current_table_name.to_string(), // Use actual table name
                dependency_type: DependencyType::ColumnAccess { column: variable_name },
                context: None,
            });
        }

        Ok(dependencies)
    }

    /// Extract table references from SQL queries in steel_query_sql calls
    fn extract_sql_dependencies(&self, script: &str) -> Result<Vec<Dependency>, DependencyError> {
        let mut dependencies = Vec::new();

        // Look for steel_query_sql calls and extract table names from the SQL
        let sql_pattern = regex::Regex::new(r#"\(\s*steel_query_sql\s+"([^"]+)""#)
            .map_err(|e: regex::Error| DependencyError::ScriptParseError { error: e.to_string() })?;

        for caps in sql_pattern.captures_iter(script) {
            let query = caps[1].to_string();
            let table_refs = self.extract_table_references_from_sql(&query)?;

            for table in table_refs {
                dependencies.push(Dependency {
                    target_table: table.clone(),
                    dependency_type: DependencyType::SqlQuery {
                        query_fragment: query.clone()
                    },
                    context: None,
                });
            }
        }

        Ok(dependencies)
    }

    /// Extract table names from SQL query text
    fn extract_table_references_from_sql(&self, sql: &str) -> Result<Vec<String>, DependencyError> {
        let mut tables = Vec::new();

        // Simple extraction - look for FROM and JOIN clauses
        // This could be made more sophisticated with a proper SQL parser
        let table_pattern = regex::Regex::new(r#"(?i)\b(?:FROM|JOIN)\s+(?:"([^"]+)"|(\w+))"#)
            .map_err(|e: regex::Error| DependencyError::ScriptParseError { error: e.to_string() })?;

        for caps in table_pattern.captures_iter(sql) {
            let table = caps.get(1)
                .or_else(|| caps.get(2))
                .map(|m| m.as_str().to_string());

            if let Some(table_name) = table {
                tables.push(table_name);
            }
        }

        Ok(tables)
    }

    /// Check for cycles in the dependency graph using proper DFS
    /// Self-references are allowed and filtered out from cycle detection
    pub async fn check_for_cycles(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table_id: i64,
        new_dependencies: &[Dependency],
    ) -> Result<(), DependencyError> {
        // FIRST: Validate that structured table access respects link constraints
        self.validate_link_constraints(tx, table_id, new_dependencies).await?;

        // Get current dependency graph for this schema
        let current_deps = sqlx::query!(
            r#"SELECT sd.source_table_id, sd.target_table_id, st.table_name as source_name, tt.table_name as target_name
               FROM script_dependencies sd
               JOIN table_definitions st ON sd.source_table_id = st.id
               JOIN table_definitions tt ON sd.target_table_id = tt.id
               WHERE st.schema_id = $1"#,
            self.schema_id
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?;

        // Build adjacency list - EXCLUDE self-references since they're always allowed
        let mut graph: HashMap<i64, Vec<i64>> = HashMap::new();
        let mut table_names: HashMap<i64, String> = HashMap::new();

        for dep in current_deps {
            // Skip self-references in cycle detection
            if dep.source_table_id != dep.target_table_id {
                graph.entry(dep.source_table_id).or_default().push(dep.target_table_id);
            }
            table_names.insert(dep.source_table_id, dep.source_name);
            table_names.insert(dep.target_table_id, dep.target_name);
        }

        // Add new dependencies to test - EXCLUDE self-references
        for dep in new_dependencies {
            // Look up target table ID using the actual table name
            let target_id = sqlx::query_scalar!(
                "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
                self.schema_id,
                dep.target_table
            )
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?
            .ok_or_else(|| DependencyError::InvalidTableReference {
                table_name: dep.target_table.clone(),
                script_context: format!("table_id_{}", table_id),
            })?;

            // Only add to cycle detection graph if it's NOT a self-reference
            if table_id != target_id {
                graph.entry(table_id).or_default().push(target_id);
            }

            // Get table name for error reporting
            if !table_names.contains_key(&table_id) {
                let source_name = sqlx::query_scalar!(
                    "SELECT table_name FROM table_definitions WHERE id = $1",
                    table_id
                )
                .fetch_one(&mut **tx)
                .await
                .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?;

                table_names.insert(table_id, source_name);
            }
        }

        // Detect cycles using proper DFS algorithm (now without self-references)
        self.detect_cycles_dfs(&graph, &table_names, table_id)?;

        Ok(())
    }

    fn dfs_visit(
        &self,
        node: i64,
        states: &mut HashMap<i64, NodeState>,
        graph: &HashMap<i64, Vec<i64>>,
        path: &mut Vec<i64>,
        table_names: &HashMap<i64, String>,
        starting_table: i64,
    ) -> Result<(), DependencyError> {
        states.insert(node, NodeState::Visiting);
        path.push(node);

        if let Some(neighbors) = graph.get(&node) {
            for &neighbor in neighbors {
                // Ensure neighbor is in states map
                if !states.contains_key(&neighbor) {
                    states.insert(neighbor, NodeState::Unvisited);
                }

                match states.get(&neighbor).copied().unwrap_or(NodeState::Unvisited) {
                    NodeState::Visiting => {
                        // Check if this is a self-reference (allowed) or a real cycle (not allowed)
                        if neighbor == node {
                            // Self-reference: A table referencing itself is allowed
                            // Skip this - it's not a harmful cycle
                            continue;
                        }

                        // Found a real cycle! Build the cycle path
                        let cycle_start_idx = path.iter().position(|&x| x == neighbor).unwrap_or(0);
                        let cycle_path: Vec<String> = path[cycle_start_idx..]
                            .iter()
                            .chain(std::iter::once(&neighbor))
                            .map(|&id| table_names.get(&id).cloned().unwrap_or_else(|| id.to_string()))
                            .collect();

                        // Only report as error if the cycle involves more than one table
                        if cycle_path.len() > 2 || (cycle_path.len() == 2 && cycle_path[0] != cycle_path[1]) {
                            let involving_script = table_names.get(&starting_table)
                                .cloned()
                                .unwrap_or_else(|| starting_table.to_string());

                            return Err(DependencyError::CircularDependency {
                                cycle_path,
                                involving_script,
                            });
                        }
                    }
                    NodeState::Unvisited => {
                        // Recursively visit unvisited neighbor
                        self.dfs_visit(neighbor, states, graph, path, table_names, starting_table)?;
                    }
                    NodeState::Visited => {
                        // Already processed, no cycle through this path
                    }
                }
            }
        }

        path.pop();
        states.insert(node, NodeState::Visited);
        Ok(())
    }

    /// Validates that structured table access (steel_get_column functions) respects link constraints
    /// Raw SQL access (steel_query_sql) is allowed to reference any table
    /// SELF-REFERENCES are always allowed (table can access its own columns)
    ///
    /// Example:
    /// - Table A can ALWAYS use: (steel_get_column "table_a" "column_name") ✅ (self-reference)
    /// - Table A is linked to Table B via table_definition_links
    /// - Script for Table A can use: (steel_get_column "table_b" "column_name") ✅
    /// - Script for Table A CANNOT use: (steel_get_column "table_c" "column_name") ❌
    /// - Script for Table A CAN use: (steel_query_sql "SELECT * FROM table_c") ✅
    async fn validate_link_constraints(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        source_table_id: i64,
        dependencies: &[Dependency],
    ) -> Result<(), DependencyError> {
        // Get the current table name for self-reference checking
        let current_table_name = sqlx::query_scalar!(
            "SELECT table_name FROM table_definitions WHERE id = $1",
            source_table_id
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?;

        // Get all valid linked tables for the source table
        let linked_tables = sqlx::query!(
            r#"SELECT td.table_name, tdl.is_required
               FROM table_definition_links tdl
               JOIN table_definitions td ON tdl.linked_table_id = td.id
               WHERE tdl.source_table_id = $1"#,
            source_table_id
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?;

        // Create a set of allowed table names for quick lookup
        let mut allowed_tables: std::collections::HashSet<String> = linked_tables
            .into_iter()
            .map(|row| row.table_name)
            .collect();

        // ALWAYS allow self-references
        allowed_tables.insert(current_table_name.clone());

        // Validate each dependency
        for dep in dependencies {
            match &dep.dependency_type {
                // Structured access must respect link constraints (but self-references are always allowed)
                DependencyType::ColumnAccess { column } | DependencyType::IndexedAccess { column, .. } => {
                    // Self-references are always allowed (compare table names directly)
                    if dep.target_table == current_table_name {
                        continue;
                    }

                    if !allowed_tables.contains(&dep.target_table) {
                        return Err(DependencyError::InvalidTableReference {
                            table_name: dep.target_table.clone(),
                            script_context: format!(
                                "Table '{}' is not linked to '{}'. Add a link in the table definition to access '{}' via steel_get_column functions. Column attempted: '{}'. Note: Self-references are always allowed.",
                                dep.target_table,
                                current_table_name,
                                dep.target_table,
                                column
                            ),
                        });
                    }
                }
                // Raw SQL access is unrestricted
                DependencyType::SqlQuery { .. } => {
                    // No validation - raw SQL can access any table
                }
            }
        }

        Ok(())
    }

    /// Proper DFS-based cycle detection with state tracking
    fn detect_cycles_dfs(
        &self,
        graph: &HashMap<i64, Vec<i64>>,
        table_names: &HashMap<i64, String>,
        starting_table: i64,
    ) -> Result<(), DependencyError> {
        let mut states: HashMap<i64, NodeState> = HashMap::new();

        // Initialize all nodes as unvisited
        for &node in graph.keys() {
            states.insert(node, NodeState::Unvisited);
        }

        // Run DFS from each unvisited node
        for &node in graph.keys() {
            if states.get(&node) == Some(&NodeState::Unvisited) {
                let mut path = Vec::new();
                if let Err(cycle_error) = self.dfs_visit(
                    node,
                    &mut states,
                    graph,
                    &mut path,
                    table_names,
                    starting_table
                ) {
                    return Err(cycle_error);
                }
            }
        }

        Ok(())
    }

    /// Save dependencies to database within an existing transaction
    pub async fn save_dependencies(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        script_id: i64,
        table_id: i64,
        dependencies: &[Dependency],
    ) -> Result<(), DependencyError> {
        // Clear existing dependencies for this script
        sqlx::query!("DELETE FROM script_dependencies WHERE script_id = $1", script_id)
            .execute(&mut **tx)
            .await
            .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?;

        // Insert new dependencies
        for dep in dependencies {
            // Look up target table ID using actual table name (no magic strings!)
            let target_id = sqlx::query_scalar!(
                "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
                self.schema_id,
                dep.target_table
            )
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?
            .ok_or_else(|| DependencyError::InvalidTableReference {
                table_name: dep.target_table.clone(),
                script_context: format!("script_id_{}", script_id),
            })?;

            sqlx::query!(
                r#"INSERT INTO script_dependencies
                   (script_id, source_table_id, target_table_id, dependency_type, context_info)
                   VALUES ($1, $2, $3, $4, $5)"#,
                script_id,
                table_id,
                target_id,
                dep.dependency_type.as_str(),
                dep.dependency_type.context_json()
            )
            .execute(&mut **tx)
            .await
            .map_err(|e| DependencyError::DatabaseError { error: e.to_string() })?;
        }

        Ok(())
    }
}
