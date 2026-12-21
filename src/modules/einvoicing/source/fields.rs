//! The API's names for invoice fields and sections, and what the calculation
//! calls them.

use common::proto::kompress::einvoicing as api;
use invoice_calculation::{Field, Section};
use tonic::Status;

use super::invalid_source;

macro_rules! same_variants {
    ($api:ident, $own:ident, $to:ident, $from:ident: $($variant:ident,)*) => {
        pub(super) fn $to(value: $own) -> api::$api {
            match value { $($own::$variant => api::$api::$variant,)* }
        }

        pub(super) fn $from(value: i32) -> Result<$own, Status> {
            match api::$api::try_from(value) {
                $(Ok(api::$api::$variant) => Ok($own::$variant),)*
                Ok(api::$api::Unspecified) | Err(_) => {
                    Err(invalid_source(format!("unknown {} {value}", stringify!($own).to_lowercase())))
                }
            }
        }
    };
}

same_variants! {
    InvoiceSection, Section, section_to_proto, section_from_proto:
    Header, Seller, Buyer, Reference, Payment, Line, Adjustment, LineAdjustment,
}

same_variants! {
    InvoiceField, Field, field_to_proto, field_from_proto:
    Number, IssueDate, DueDate, PaymentTerms, TaxPointDate, DeliveryDate, CurrencyCode, BuyerReference,
    OrderReference, Note, PaidAmount, Rounding, VatTotalInEur, Name, RegistrationId, TaxId, VatId,
    LegalInformation, Street, City, PostalCode, Country, OriginalInvoiceNumber, OriginalIssueDate,
    PaymentMeans, Iban, PaymentProviderId, PaymentId, MandateReference, Item, Description, SellerItemId,
    Quantity, Unit, UnitPrice, BaseQuantity, GrossPrice, PriceDiscount, VatCategory, VatRate, Reason,
    Amount, ReasonCode, BaseAmount, Percentage,
}
