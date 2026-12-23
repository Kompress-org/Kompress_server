//! Planned dependency-graph feature.
//!
//! `script_dependencies` is active metadata used by script hydration and schema
//! operations. The analysis helpers in this module are intentionally not part of
//! script validation: tables may read each other as long as their rows settle,
//! and `tables_data::operations::live_results` refuses a save whose results
//! never do. This module keeps graph visualization, cycle inspection,
//! and processing-order tools available for an explicit future graph workflow.

use serde_json::{Value, json};
use sqlx::PgPool;
use std::collections::HashMap;

/// Get a visual representation of the dependency graph for a schema
pub async fn get_dependency_graph_visualization(
    db_pool: &PgPool,
    schema_id: i64,
) -> Result<Value, sqlx::Error> {
    let dependencies = sqlx::query!(
        r#"SELECT 
            st.table_name AS source_table,
            tt.table_name AS target_table,
            sd.dependency_type,
            sd.context_info,
            COUNT(*) AS "dependency_count!"
           FROM script_dependencies sd
           JOIN table_definitions st ON sd.source_table_id = st.id AND st.deleted = FALSE
           JOIN table_definitions tt ON sd.target_table_id = tt.id AND tt.deleted = FALSE
           WHERE st.schema_id = $1
           GROUP BY st.table_name, tt.table_name, sd.dependency_type, sd.context_info
           ORDER BY st.table_name, tt.table_name"#,
        schema_id,
    )
    .fetch_all(db_pool)
    .await?;

    let mut graph = HashMap::new();
    for row in dependencies {
        let source_table = row.source_table;
        let target_table = row.target_table;
        let dependency_type = row.dependency_type;
        let context_info = row.context_info;
        let dependency_count = row.dependency_count;
        let source_entry = graph.entry(source_table.clone()).or_insert_with(|| {
            json!({
                "table": source_table,
                "dependencies": []
            })
        });

        if let Some(deps_array) = source_entry.get_mut("dependencies") {
            if let Some(deps) = deps_array.as_array_mut() {
                deps.push(json!({
                    "target": target_table,
                    "type": dependency_type,
                    "context": context_info,
                    "count": dependency_count
                }));
            }
        }
    }

    Ok(json!({
        "schema_id": schema_id,
        "dependency_graph": graph.into_values().collect::<Vec<_>>()
    }))
}

/// Check if a schema has any circular dependencies
pub async fn check_schema_for_cycles(
    db_pool: &PgPool,
    schema_id: i64,
) -> Result<Vec<String>, String> {
    // This is a simplified cycle detection for monitoring purposes
    let dependencies = sqlx::query!(
        r#"SELECT sd.source_table_id, sd.target_table_id, st.table_name AS source_table, tt.table_name AS target_table
           FROM script_dependencies sd
           JOIN table_definitions st ON sd.source_table_id = st.id AND st.deleted = FALSE
           JOIN table_definitions tt ON sd.target_table_id = tt.id AND tt.deleted = FALSE
           WHERE st.schema_id = $1"#,
        schema_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| e.to_string())?;

    let mut graph: HashMap<i64, Vec<i64>> = HashMap::new();
    let mut table_names: HashMap<i64, String> = HashMap::new();

    for row in dependencies {
        let source_table_id = row.source_table_id;
        let target_table_id = row.target_table_id;
        let source_table = row.source_table;
        let target_table = row.target_table;
        graph
            .entry(source_table_id)
            .or_default()
            .push(target_table_id);
        table_names.insert(source_table_id, source_table);
        table_names.insert(target_table_id, target_table);
    }

    // Simple cycle detection using DFS
    let mut visited = std::collections::HashSet::new();
    let mut rec_stack = std::collections::HashSet::new();
    let mut cycles = Vec::new();

    for &node in graph.keys() {
        if !visited.contains(&node) {
            if let Some(cycle) =
                detect_cycle_dfs(node, &graph, &mut visited, &mut rec_stack, &table_names)?
            {
                cycles.push(cycle);
            }
        }
    }

    Ok(cycles)
}

fn detect_cycle_dfs(
    node: i64,
    graph: &HashMap<i64, Vec<i64>>,
    visited: &mut std::collections::HashSet<i64>,
    rec_stack: &mut std::collections::HashSet<i64>,
    table_names: &HashMap<i64, String>,
) -> Result<Option<String>, String> {
    visited.insert(node);
    rec_stack.insert(node);

    if let Some(neighbors) = graph.get(&node) {
        for &neighbor in neighbors {
            if !visited.contains(&neighbor) {
                if let Some(cycle) =
                    detect_cycle_dfs(neighbor, graph, visited, rec_stack, table_names)?
                {
                    return Ok(Some(cycle));
                }
            } else if rec_stack.contains(&neighbor) {
                // Found a cycle
                let node_name = table_names.get(&node).cloned().ok_or_else(|| {
                    crate::i18n::text_args(
                        "server-detail-44e8f5a9d41d",
                        &[("v0", format!("{}", node))],
                    )
                })?;
                let neighbor_name = table_names.get(&neighbor).cloned().ok_or_else(|| {
                    crate::i18n::text_args(
                        "server-detail-44e8f5a9d41d",
                        &[("v0", format!("{}", neighbor))],
                    )
                })?;
                return Ok(Some(format!("{} -> {}", node_name, neighbor_name)));
            }
        }
    }

    rec_stack.remove(&node);
    Ok(None)
}

/// Get processing order for tables based on dependencies
/// Tables with no dependencies come first, then tables that depend only on already-processed tables
pub async fn get_table_processing_order(
    db_pool: &PgPool,
    schema_id: i64,
) -> Result<Vec<String>, sqlx::Error> {
    let all_tables = crate::catalog::repo::tables::list_in_schema(db_pool, schema_id).await?;

    let dependencies = sqlx::query!(
        r#"SELECT source_table_id, target_table_id
           FROM script_dependencies sd
           JOIN table_definitions td ON sd.source_table_id = td.id AND td.deleted = FALSE
           WHERE td.schema_id = $1"#,
        schema_id,
    )
    .fetch_all(db_pool)
    .await?;

    // Build dependency graph
    let mut graph: HashMap<i64, Vec<i64>> = HashMap::new();
    let mut in_degree: HashMap<i64, usize> = HashMap::new();
    let mut table_names: HashMap<i64, String> = HashMap::new();

    // Initialize all tables
    for table in &all_tables {
        in_degree.insert(table.id, 0);
        table_names.insert(table.id, table.table_name.clone());
        graph.insert(table.id, Vec::new());
    }

    // Build graph and calculate in-degrees
    for row in dependencies {
        let source_table_id = row.source_table_id;
        let target_table_id = row.target_table_id;
        graph
            .entry(target_table_id)
            .or_default()
            .push(source_table_id);
        *in_degree.entry(source_table_id).or_insert(0) += 1;
    }

    // Topological sort using Kahn's algorithm
    let mut queue: Vec<i64> = in_degree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(id, _)| *id)
        .collect();

    let mut result = Vec::new();

    while let Some(node) = queue.pop() {
        result.push(table_names[&node].clone());

        if let Some(neighbors) = graph.get(&node) {
            for &neighbor in neighbors {
                if let Some(degree) = in_degree.get_mut(&neighbor) {
                    *degree -= 1;
                    if *degree == 0 {
                        queue.push(neighbor);
                    }
                }
            }
        }
    }

    // If result doesn't contain all tables, there are cycles
    if result.len() != all_tables.len() {
        return Err(sqlx::Error::Protocol(
            "Circular dependencies detected - cannot determine processing order".into(),
        ));
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifies_cycle_for_future_graph_analysis() {
        let graph = HashMap::from([(1, vec![2]), (2, vec![1])]);
        let table_names = HashMap::from([(1, "table_a".to_string()), (2, "table_b".to_string())]);
        let mut visited = std::collections::HashSet::new();
        let mut recursion_stack = std::collections::HashSet::new();

        let cycle = detect_cycle_dfs(1, &graph, &mut visited, &mut recursion_stack, &table_names)
            .expect("graph metadata should be internally consistent")
            .expect("cycle should be identified");

        assert!(cycle.contains("table_a"));
        assert!(cycle.contains("table_b"));
    }
}
