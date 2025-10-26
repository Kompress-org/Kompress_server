// src/table_validation/post/service.rs

use tonic::{Request, Response, Status};
use sqlx::PgPool;
use common::proto::komp_ac::table_validation::{
    UpdateFieldValidationRequest, UpdateFieldValidationResponse,
};
use crate::table_validation::post::repo;

pub struct TableValidationUpdateSvc {
    pub db: PgPool,
}

impl TableValidationUpdateSvc {
    pub fn new(db: PgPool) -> Self {
        Self { db }
    }
}
