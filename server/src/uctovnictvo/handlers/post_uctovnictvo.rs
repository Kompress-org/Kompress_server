// src/uctovnictvo/handlers/post_uctovnictvo.rs
use tonic::Status;
use sqlx::PgPool;
use crate::uctovnictvo::models::Uctovnictvo;
use common::proto::multieko2::uctovnictvo::{PostUctovnictvoRequest, UctovnictvoResponse};
use crate::shared::date_utils::parse_date_with_multiple_formats; // Import from shared module

pub async fn post_uctovnictvo(
    db_pool: &PgPool,
    request: PostUctovnictvoRequest,
) -> Result<UctovnictvoResponse, Status> {
    let datum = parse_date_with_multiple_formats(&request.datum)
        .ok_or_else(|| Status::invalid_argument(format!("Invalid date format: {}", request.datum)))?;

    // Pass the NaiveDate value directly.
    let uctovnictvo = sqlx::query_as!(
        Uctovnictvo,
        r#"
        INSERT INTO uctovnictvo (
            adresar_id, c_dokladu, datum, c_faktury, obsah, stredisko,
            c_uctu, md, identif, poznanka, firma, deleted
        )
        VALUES (
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12
        )
        RETURNING
            id,
            deleted,
            adresar_id,
            c_dokladu,
            datum as "datum: chrono::NaiveDate",
            c_faktury,
            obsah,
            stredisko,
            c_uctu,
            md,
            identif,
            poznanka,
            firma
        "#,
        request.adresar_id,
        request.c_dokladu,
        datum as chrono::NaiveDate,
        request.c_faktury,
        request.obsah,
        request.stredisko,
        request.c_uctu,
        request.md,
        request.identif,
        request.poznanka,
        request.firma,
        false
    )
    .fetch_one(db_pool)
    .await
    .map_err(|e| Status::internal(e.to_string()))?;

    // Return the response with formatted date
    Ok(UctovnictvoResponse {
        id: uctovnictvo.id,
        adresar_id: uctovnictvo.adresar_id,
        c_dokladu: uctovnictvo.c_dokladu,
        datum: uctovnictvo.datum.format("%d.%m.%Y").to_string(), // Standard Slovak format
        c_faktury: uctovnictvo.c_faktury,
        obsah: uctovnictvo.obsah.unwrap_or_default(),
        stredisko: uctovnictvo.stredisko.unwrap_or_default(),
        c_uctu: uctovnictvo.c_uctu.unwrap_or_default(),
        md: uctovnictvo.md.unwrap_or_default(),
        identif: uctovnictvo.identif.unwrap_or_default(),
        poznanka: uctovnictvo.poznanka.unwrap_or_default(),
        firma: uctovnictvo.firma,
    })
}
