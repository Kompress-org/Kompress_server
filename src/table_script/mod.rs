// src/table_script/mod.rs

pub(crate) mod dependencies;
pub(crate) mod derived;
pub mod dependency_graph;
pub mod grpc;
pub(crate) mod ledger_sources;
pub(crate) mod operations;
mod repo;
pub(crate) mod usage;
pub(crate) mod validation;

pub use dependencies::{
    Dependency, DependencyAnalyzer, DependencyError, DependencyType, ScriptDependencyContext,
};
pub use operations::{hydrate_script_dependencies, post_table_script};
pub use repo::{
    ScriptDependencyRecord, TableScriptRecord, get_dependencies_for_script, get_scripts_for_table,
};
