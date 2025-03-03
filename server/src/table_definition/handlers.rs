// server/src/table_definition/handlers.rs
pub mod post_table_definition;
pub mod get_profile_tree;
pub mod delete_table;

pub use post_table_definition::post_table_definition;
pub use get_profile_tree::get_profile_tree;
pub use delete_table::delete_table;
