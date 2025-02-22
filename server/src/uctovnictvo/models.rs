// src/uctovnictvo/models.rs
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};

#[derive(Debug, sqlx::FromRow, Serialize, Deserialize)]
pub struct Uctovnictvo {
    pub id: i64,
    pub deleted: bool,
    pub adresar_id: i64,
    pub c_dokladu: String,
    pub datum: NaiveDate,
    pub c_faktury: String,
    pub obsah: Option<String>,
    pub stredisko: Option<String>,
    pub c_uctu: Option<String>,
    pub md: Option<String>,
    pub identif: Option<String>,
    pub poznanka: Option<String>,
    pub firma: String,
}

