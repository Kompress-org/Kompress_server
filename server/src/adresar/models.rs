// src/adresar/models.rs
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct Adresar {
    pub id: i64,
    pub deleted: bool,
    pub firma: String,
    pub kz: Option<String>,
    pub drc: Option<String>,
    pub ulica: Option<String>,
    pub psc: Option<String>,
    pub mesto: Option<String>,
    pub stat: Option<String>,
    pub banka: Option<String>,
    pub ucet: Option<String>,
    pub skladm: Option<String>,
    pub ico: Option<String>,
    pub kontakt: Option<String>,
    pub telefon: Option<String>,
    pub skladu: Option<String>,
    pub fax: Option<String>,
}
