use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tonic::Status;

use crate::column_types::money::{money_from_strings, parse_decimal_exact};

use super::{engine, model::*};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RevisionSnapshot {
    pub list_id: i64,
    pub revision: i64,
    pub currency: String,
    pub valid_from: Option<String>,
    pub valid_until: Option<String>,
    pub entries: Vec<EntrySnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EntrySnapshot {
    pub id: i64,
    pub item: RecordIdentity,
    pub customer: Option<RecordIdentity>,
    pub minimum_quantity: String,
    pub unit_price: String,
    pub valid_from: Option<String>,
    pub valid_until: Option<String>,
}

impl RevisionSnapshot {
    pub(super) fn capture(list: &PriceListRevision) -> Result<Self, Status> {
        engine::validate_revision(list)?;
        let mut entries = list
            .entries
            .iter()
            .map(|entry| EntrySnapshot {
                id: entry.id,
                item: entry.item,
                customer: entry.customer,
                minimum_quantity: entry.minimum_quantity.normalize().to_string(),
                unit_price: entry.unit_price.amount().normalize().to_string(),
                valid_from: entry.validity.from.map(|date| date.to_string()),
                valid_until: entry.validity.until.map(|date| date.to_string()),
            })
            .collect::<Vec<_>>();
        entries.sort_by_key(|entry| entry.id);
        Ok(Self {
            list_id: list.list_id,
            revision: list.revision,
            currency: list.currency.clone(),
            valid_from: list.validity.from.map(|date| date.to_string()),
            valid_until: list.validity.until.map(|date| date.to_string()),
            entries,
        })
    }

    pub(super) fn restore(&self) -> Result<PriceListRevision, Status> {
        let entries = self
            .entries
            .iter()
            .map(|entry| {
                Ok(PriceEntry {
                    id: entry.id,
                    item: entry.item,
                    customer: entry.customer,
                    minimum_quantity: parse_decimal_exact(&entry.minimum_quantity)
                        .map_err(Status::data_loss)?,
                    unit_price: money_from_strings(self.currency.clone(), entry.unit_price.clone())
                        .map_err(Status::data_loss)?,
                    validity: validity(&entry.valid_from, &entry.valid_until)?,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let list = PriceListRevision {
            list_id: self.list_id,
            revision: self.revision,
            publication: Publication::Published,
            currency: self.currency.clone(),
            validity: validity(&self.valid_from, &self.valid_until)?,
            entries,
        };
        engine::validate_revision(&list).map_err(|error| Status::data_loss(error.message()))?;
        Ok(list)
    }

    pub(super) fn encode(&self) -> Result<(serde_json::Value, String), Status> {
        let canonical = Self::capture(&self.restore()?)?;
        let value = serde_json::to_value(canonical).map_err(crate::error::internal)?;
        let bytes = serde_json::to_vec(&value).map_err(crate::error::internal)?;
        Ok((value, format!("{:x}", Sha256::digest(bytes))))
    }

    pub(super) fn decode(value: serde_json::Value, fingerprint: &str) -> Result<Self, Status> {
        let snapshot: Self = serde_json::from_value(value)
            .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-7d3f834ad5e9"))?;
        let (_, actual) = snapshot.encode()?;
        if actual != fingerprint {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-8220b946b1f9",
            ));
        }
        Ok(snapshot)
    }
}

fn validity(from: &Option<String>, until: &Option<String>) -> Result<Validity, Status> {
    let parse = |value: &str| {
        crate::column_types::temporal::parse_civil_date(value, "Date")
            .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-f183cf272894"))
    };
    let validity = Validity {
        from: from.as_deref().map(parse).transpose()?,
        until: until.as_deref().map(parse).transpose()?,
    };
    validity
        .validate()
        .map_err(|error| Status::data_loss(error.message()))?;
    Ok(validity)
}
