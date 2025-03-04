// server/src/tables_data/handlers.rs
pub mod post_table_data;
pub mod put_table_data;
pub mod delete_table_data;

pub use post_table_data::post_table_data;
pub use put_table_data::put_table_data;
pub use delete_table_data::delete_table_data;
