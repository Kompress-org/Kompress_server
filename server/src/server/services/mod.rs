// src/server/services/mod.rs

pub mod adresar_service;
pub mod table_structure_service;
pub mod uctovnictvo_service;

pub use adresar_service::AdresarService;
pub use table_structure_service::TableStructureHandler;
pub use uctovnictvo_service::UctovnictvoService;

