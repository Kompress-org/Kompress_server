// src/table_script/mod.rs

pub mod dependency_graph;
pub mod grpc;
pub(crate) mod operations;
mod repo;

pub use operations::{
    Dependency, DependencyAnalyzer, DependencyError, DependencyType, ScriptDependencyContext,
    hydrate_script_dependencies, post_table_script,
};
pub use repo::{
    ScriptDependencyRecord, TableScriptRecord, get_dependencies_for_script,
    get_scripts_for_table,
};
