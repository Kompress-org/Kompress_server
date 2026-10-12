use serde::{Deserialize, Serialize};
use tonic::Status;

macro_rules! choice {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        choice!(@visibility pub(super) $name { $($variant => $value),+ });
    };
    (@visibility $visibility:vis $name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        $visibility enum $name { $(#[serde(rename = $value)] $variant),+ }
        impl $name {
            pub const VALUES: &'static [&'static str] = &[$($value),+];
            pub fn storage(self) -> &'static str { match self { $(Self::$variant => $value,)+ } }
            pub fn parse(value: &str) -> Result<Self, Status> {
                match value { $($value => Ok(Self::$variant),)+
                    _ => Err(Status::invalid_argument(concat!("Invalid inventory ", stringify!($name)))) }
            }
        }
    };
}

choice!(CostingPolicy { Fifo => "fifo" });
choice!(TemporalPrecision { Date => "date", Instant => "instant" });
choice!(ProvisionalClosure { Block => "block", AllowWithDisclosure => "allow_with_disclosure" });
choice!(ClosedPeriodTreatment { RequireChoice => "require_choice", CurrentOpenPeriod => "current_open_period", AuthorizedReopen => "authorized_reopen" });
choice!(PostingTrigger { RowWrite => "row_write", BooleanTransition => "boolean_transition", QuantityContribution => "quantity_contribution" });
choice!(@visibility pub(crate) RecognitionTrigger { Immediate => "immediate", ExplicitRecognition => "explicit_recognition" });
choice!(AmountSemantics { UnitCost => "unit_cost", LineTotal => "line_total" });
choice!(Ownership { ProfileOwned => "profile_owned", RequireOwnedFlag => "require_owned_flag" });
choice!(BindingEffect {
    Opening => "opening", Receipt => "receipt", Delivery => "delivery", CustomerReturn => "customer_return",
    SupplierReturn => "supplier_return", Transfer => "transfer", Dispatch => "dispatch",
    Arrival => "arrival", StockCount => "stock_count", Scrap => "scrap",
    AcquisitionInvoice => "acquisition_invoice", SalesInvoice => "sales_invoice",
    SalesCredit => "sales_credit", NoInventoryEffect => "no_inventory_effect"
});

impl BindingEffect {
    pub fn requires_original(self) -> bool {
        matches!(
            self,
            Self::CustomerReturn | Self::SupplierReturn | Self::Arrival
        )
    }

    pub fn requires_amount(self) -> bool {
        matches!(
            self,
            Self::Opening
                | Self::Receipt
                | Self::StockCount
                | Self::AcquisitionInvoice
                | Self::SalesInvoice
                | Self::SalesCredit
        )
    }

    pub fn moves_quantity(self) -> bool {
        !matches!(
            self,
            Self::AcquisitionInvoice
                | Self::SalesInvoice
                | Self::SalesCredit
                | Self::NoInventoryEffect
        )
    }
}
