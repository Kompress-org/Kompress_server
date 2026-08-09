// server/src/search/fulltext/schema.rs

use std::fs::create_dir_all;
use tantivy::Index;

pub use common::search::{
    SchemaFields, create_search_schema, register_tokenizers, search_index_path, search_row_key,
};

/// Gets an existing index or creates a new one.
pub fn get_or_create_index(profile_name: &str) -> tantivy::Result<Index> {
    let index_path = search_index_path(std::path::Path::new("./tantivy_indexes"), profile_name);
    create_dir_all(&index_path)?;

    let index = if index_path.join("meta.json").exists() {
        Index::open_in_dir(&index_path)?
    } else {
        let schema = create_search_schema();
        Index::create_in_dir(&index_path, schema)?
    };

    register_tokenizers(&index)?;
    Ok(index)
}
