// server/src/table_definition/handlers.rs
pub mod delete_table;
pub mod get_profile_details;
pub mod get_profile_tree;
pub mod post_table_definition;

pub use delete_table::delete_table;
pub use get_profile_details::get_profile_details;
pub use get_profile_tree::get_profile_tree;
pub use post_table_definition::post_table_definition;
