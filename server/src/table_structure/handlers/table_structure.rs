// src/table_structure/handlers/table_structure.rs
use tonic::Status;
use sqlx::PgPool;
use common::proto::multieko2::{
    table_structure::{TableStructureResponse, TableColumn},
    common::Empty
};

pub async fn get_adresar_table_structure(
    _db_pool: &PgPool,
    _request: Empty,
) -> Result<TableStructureResponse, Status> {
    let columns = vec![
        TableColumn {
            name: "firma".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: false,
            is_primary_key: false,
        },
        TableColumn {
            name: "kz".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "drc".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "ulica".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "psc".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "mesto".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "stat".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "banka".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "ucet".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "skladm".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "ico".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "kontakt".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "telefon".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "skladu".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "fax".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
    ];
    Ok(TableStructureResponse { columns })
}

pub async fn get_uctovnictvo_table_structure(
    _db_pool: &PgPool,
    _request: Empty,
) -> Result<TableStructureResponse, Status> {
    let columns = vec![
        TableColumn {
            name: "adresar_id".to_string(),
            data_type: "BIGINT".to_string(),
            is_nullable: false,
            is_primary_key: false,
        },
        TableColumn {
            name: "c_dokladu".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: false,
            is_primary_key: false,
        },
        TableColumn {
            name: "datum".to_string(),
            data_type: "DATE".to_string(),
            is_nullable: false,
            is_primary_key: false,
        },
        TableColumn {
            name: "c_faktury".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: false,
            is_primary_key: false,
        },
        TableColumn {
            name: "obsah".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "stredisko".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "c_uctu".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "md".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "identif".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "poznanka".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: true,
            is_primary_key: false,
        },
        TableColumn {
            name: "firma".to_string(),
            data_type: "TEXT".to_string(),
            is_nullable: false,
            is_primary_key: false,
        },
    ];
    Ok(TableStructureResponse { columns })
}
