// src/table_script/handlers.rs
pub mod dependency_analyzer;
pub mod dependency_utils;
pub mod post_table_script;

pub use dependency_analyzer::{DependencyAnalyzer, DependencyError, Dependency, DependencyType};
pub use dependency_utils::*;
pub use post_table_script::*;
