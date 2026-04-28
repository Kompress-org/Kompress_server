// server/src/search_schema.rs

use std::fs::create_dir_all;
use std::path::Path;
use tantivy::Index;

pub use common::search::{create_search_schema, register_slovak_tokenizers, search_index_path};

/// Gets an existing index or creates a new one.
pub fn get_or_create_index(profile_name: &str, table_name: &str) -> tantivy::Result<Index> {
    let index_path = search_index_path(Path::new("./tantivy_indexes"), profile_name, table_name);
    create_dir_all(&index_path)?;

    let index = if index_path.join("meta.json").exists() {
        Index::open_in_dir(&index_path)?
    } else {
        let schema = create_search_schema();
        Index::create_in_dir(&index_path, schema)?
    };

    register_slovak_tokenizers(&index)?;
    Ok(index)
}
