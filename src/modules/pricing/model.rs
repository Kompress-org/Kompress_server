use common::proto::kompress::table_definition::MoneyRounding;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::column_types::money::IsoMoney;

macro_rules! storage_enum {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[derive(strum::EnumString, strum::IntoStaticStr, strum::VariantNames)]
        pub(super) enum $name {
            $(#[serde(rename = $value)] #[strum(serialize = $value)] $variant),+
        }

        impl $name {
            pub(super) const VALUES: &'static [&'static str] = <Self as strum::VariantNames>::VARIANTS;

            pub(super) fn parse(value: &str) -> Result<Self, Status> {
                value.parse().map_err(|_| crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-90961c9deea7",
                    &[("label0", stringify!($name).to_owned())],
                ))
            }

            pub(super) fn as_str(self) -> &'static str {
                self.into()
            }
        }
    };
}

storage_enum!(Publication { Draft => "draft", Published => "published", Retired => "retired" });
storage_enum!(SelectionStrategy { CustomerThenQuantity => "customer_then_quantity" });
storage_enum!(MissingPricePolicy { AllowManual => "allow_manual", RequireMatch => "require_match" });
storage_enum!(ManualPricePolicy { Allowed => "allowed", Forbidden => "forbidden" });
storage_enum!(PriceOrigin { Rule => "rule", Manual => "manual", Retained => "retained" });

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RecordIdentity {
    pub table_id: i64,
    pub row_id: i64,
}

impl RecordIdentity {
    pub(super) fn new(table_id: i64, row_id: i64) -> Result<Self, Status> {
        if table_id <= 0 || row_id <= 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-983d00c28337",
            ));
        }
        Ok(Self { table_id, row_id })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Validity {
    pub from: Option<Date>,
    pub until: Option<Date>,
}

impl Validity {
    pub(super) fn validate(self) -> Result<(), Status> {
        if matches!((self.from, self.until), (Some(from), Some(until)) if from > until) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-c0971983f155",
            ));
        }
        Ok(())
    }

    pub(super) fn contains(self, date: Date) -> bool {
        self.from.is_none_or(|from| date >= from) && self.until.is_none_or(|until| date <= until)
    }

    pub(super) fn overlaps(self, other: Self) -> bool {
        !matches!((self.until, other.from), (Some(until), Some(from)) if until < from)
            && !matches!((other.until, self.from), (Some(until), Some(from)) if until < from)
    }

    pub(super) fn intersection(self, other: Self) -> Option<Self> {
        let result = Self {
            from: self.from.into_iter().chain(other.from).max(),
            until: self.until.into_iter().chain(other.until).min(),
        };
        result.validate().ok().map(|()| result)
    }
}

#[derive(Clone, Debug)]
pub(super) struct PriceEntry {
    pub id: i64,
    pub item: RecordIdentity,
    pub customer: Option<RecordIdentity>,
    pub minimum_quantity: Decimal,
    pub unit_price: IsoMoney,
    pub validity: Validity,
}

#[derive(Clone, Debug)]
pub(super) struct CustomerAssignment {
    pub id: i64,
    pub customer: RecordIdentity,
    pub list_id: i64,
    pub validity: Validity,
}

#[derive(Clone, Debug)]
pub(super) struct PriceListRevision {
    pub list_id: i64,
    pub revision: i64,
    pub publication: Publication,
    pub currency: String,
    pub validity: Validity,
    pub entries: Vec<PriceEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    pub selection: SelectionStrategy,
    pub missing: MissingPricePolicy,
    pub manual: ManualPricePolicy,
    pub require_manual_reason: bool,
    #[serde(with = "common::money::rounding_serde")]
    pub rounding: MoneyRounding,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PricingInput {
    pub item: RecordIdentity,
    pub customer: Option<RecordIdentity>,
    pub quantity: Decimal,
    pub date: Date,
}

impl PricingInput {
    pub(super) fn validate(self) -> Result<(), Status> {
        RecordIdentity::new(self.item.table_id, self.item.row_id)?;
        if let Some(customer) = self.customer {
            RecordIdentity::new(customer.table_id, customer.row_id)?;
        }
        if self.quantity <= Decimal::ZERO {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ca232aa8bb8c",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SelectedPrice {
    pub list_id: i64,
    pub list_revision: i64,
    pub entry_id: i64,
    pub customer_specific: bool,
    pub minimum_quantity: Decimal,
    pub unit_price: IsoMoney,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum PriceSelection {
    NoMatch,
    Matched(SelectedPrice),
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Acceptance<'a> {
    Suggested,
    Manual {
        unit_price: IsoMoney,
        reason: &'a str,
    },
    Retain {
        unit_price: IsoMoney,
        reason: &'a str,
    },
}

#[derive(Clone, Debug)]
pub(super) struct AcceptedPrice {
    pub origin: PriceOrigin,
    pub unit_price: IsoMoney,
    pub reason: Option<String>,
}
