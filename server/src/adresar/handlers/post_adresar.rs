// src/adresar/handlers/post_adresar.rs
use tonic::Status;
use sqlx::PgPool;
use crate::adresar::models::Adresar;
use common::proto::multieko2::adresar::{PostAdresarRequest, AdresarResponse};

pub async fn post_adresar(
    db_pool: &PgPool,
    request: PostAdresarRequest,
) -> Result<AdresarResponse, Status> {
    if request.firma.is_empty() {
        return Err(Status::invalid_argument("Firma is required"));
    }
    let adresar = sqlx::query_as!(
        Adresar,
        r#"
        INSERT INTO adresar (
            firma, kz, drc, ulica, psc, mesto, stat, banka, ucet,
            skladm, ico, kontakt, telefon, skladu, fax, deleted
        )
        VALUES (
            $1, $2, $3, $4, $5, $6, $7, $8, $9,
            $10, $11, $12, $13, $14, $15, $16
        )
        RETURNING
            id, deleted, firma, kz, drc, ulica, psc, mesto, stat,
            banka, ucet, skladm, ico, kontakt, telefon, skladu, fax
        "#,
        request.firma,
        request.kz,
        request.drc,
        request.ulica,
        request.psc,
        request.mesto,
        request.stat,
        request.banka,
        request.ucet,
        request.skladm,
        request.ico,
        request.kontakt,
        request.telefon,
        request.skladu,
        request.fax,
        false  // Set deleted to false by default
    )
    .fetch_one(db_pool)
    .await
    .map_err(|e| Status::internal(e.to_string()))?;

    Ok(AdresarResponse {
        id: adresar.id,
        // Do not include `deleted` in the response since it's not
        // defined in the proto message.
        firma: adresar.firma,
        kz: adresar.kz.unwrap_or_default(),
        drc: adresar.drc.unwrap_or_default(),
        ulica: adresar.ulica.unwrap_or_default(),
        psc: adresar.psc.unwrap_or_default(),
        mesto: adresar.mesto.unwrap_or_default(),
        stat: adresar.stat.unwrap_or_default(),
        banka: adresar.banka.unwrap_or_default(),
        ucet: adresar.ucet.unwrap_or_default(),
        skladm: adresar.skladm.unwrap_or_default(),
        ico: adresar.ico.unwrap_or_default(),
        kontakt: adresar.kontakt.unwrap_or_default(),
        telefon: adresar.telefon.unwrap_or_default(),
        skladu: adresar.skladu.unwrap_or_default(),
        fax: adresar.fax.unwrap_or_default(),
    })
}

