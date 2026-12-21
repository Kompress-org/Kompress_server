//! The fields an operator fills on an invoice, and what each one accepts.

use crate::CodeList;

/// The part of the invoice a field belongs to.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Section {
    Header,
    Seller,
    Buyer,
    Reference,
    Payment,
    Line,
    Adjustment,
    LineAdjustment,
}

macro_rules! fields {
    ($($variant:ident => $name:literal,)*) => {
        #[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub enum Field { $($variant,)* }

        impl Field {
            pub const ALL: &'static [Self] = &[$(Self::$variant,)*];

            /// The stable English name.
            pub fn name(self) -> &'static str {
                match self { $(Self::$variant => $name,)* }
            }

            pub fn parse(name: &str) -> Option<Self> {
                match name { $($name => Some(Self::$variant),)* _ => None }
            }
        }
    };
}

fields! {
    Number => "Number",
    IssueDate => "Issue date",
    DueDate => "Due date",
    PaymentTerms => "Payment terms",
    TaxPointDate => "Tax point date",
    DeliveryDate => "Delivery date",
    CurrencyCode => "Currency code",
    BuyerReference => "Buyer reference",
    OrderReference => "Order reference",
    Note => "Note",
    PaidAmount => "Paid amount",
    Rounding => "Rounding",
    VatTotalInEur => "VAT total in EUR",
    Name => "Name",
    RegistrationId => "Registration ID",
    TaxId => "Tax ID",
    VatId => "VAT ID",
    LegalInformation => "Legal information",
    Street => "Street",
    City => "City",
    PostalCode => "Postal code",
    Country => "Country",
    OriginalInvoiceNumber => "Original invoice number",
    OriginalIssueDate => "Original issue date",
    PaymentMeans => "Payment means",
    Iban => "IBAN",
    PaymentProviderId => "Payment provider ID",
    PaymentId => "Payment ID",
    MandateReference => "Mandate reference",
    Item => "Item",
    Description => "Description",
    SellerItemId => "Seller item ID",
    Quantity => "Quantity",
    Unit => "Unit",
    UnitPrice => "Unit price",
    BaseQuantity => "Base quantity",
    GrossPrice => "Gross price",
    PriceDiscount => "Price discount",
    VatCategory => "VAT category",
    VatRate => "VAT rate",
    Reason => "Reason",
    Amount => "Amount",
    ReasonCode => "Reason code",
    BaseAmount => "Base amount",
    Percentage => "Percentage",
}

impl Section {
    pub const ALL: &'static [Self] = &[
        Self::Header,
        Self::Seller,
        Self::Buyer,
        Self::Reference,
        Self::Payment,
        Self::Line,
        Self::Adjustment,
        Self::LineAdjustment,
    ];

    /// The stable English name.
    pub fn name(self) -> &'static str {
        match self {
            Self::Header => "header",
            Self::Seller => "seller",
            Self::Buyer => "buyer",
            Self::Reference => "reference",
            Self::Payment => "payment",
            Self::Line => "line",
            Self::Adjustment => "adjustment",
            Self::LineAdjustment => "line adjustment",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|section| section.name() == name)
    }

    pub fn fields(self) -> &'static [Field] {
        use Field::*;
        match self {
            Self::Header => &[
                Number, IssueDate, DueDate, PaymentTerms, TaxPointDate, DeliveryDate, CurrencyCode,
                BuyerReference, OrderReference, Note, PaidAmount, Rounding, VatTotalInEur,
            ],
            Self::Seller => &[
                Name, RegistrationId, TaxId, VatId, LegalInformation, Street, City, PostalCode, Country,
            ],
            Self::Buyer => &[Name, RegistrationId, TaxId, VatId, Street, City, PostalCode, Country],
            Self::Reference => &[OriginalInvoiceNumber, OriginalIssueDate],
            Self::Payment => &[Field::PaymentMeans, Iban, PaymentProviderId, PaymentId, MandateReference],
            Self::Line => &[
                Item, Description, SellerItemId, Quantity, Unit, UnitPrice, BaseQuantity, GrossPrice,
                PriceDiscount, Field::VatCategory, VatRate,
            ],
            Self::Adjustment => &[
                Reason, Amount, ReasonCode, BaseAmount, Percentage, Field::VatCategory, VatRate,
            ],
            Self::LineAdjustment => &[Reason, Amount, ReasonCode, BaseAmount, Percentage],
        }
    }

    /// Whether every entry of this section needs the field. The invoice may
    /// still leave out optional sections, such as payments, entirely.
    pub fn requires(self, field: Field) -> bool {
        use Field::*;
        match self {
            Self::Header => matches!(field, Number | IssueDate | CurrencyCode),
            Self::Seller | Self::Buyer => {
                matches!(field, Name | TaxId | Street | City | PostalCode | Country)
            }
            Self::Reference => field == OriginalInvoiceNumber,
            Self::Payment => field == Field::PaymentMeans,
            Self::Line => matches!(field, Item | Quantity | Unit | UnitPrice | Field::VatCategory),
            Self::Adjustment => matches!(field, Amount | Field::VatCategory),
            Self::LineAdjustment => field == Amount,
        }
    }
}

impl Field {
    pub fn is_date(self) -> bool {
        matches!(
            self,
            Self::IssueDate | Self::DueDate | Self::TaxPointDate | Self::DeliveryDate | Self::OriginalIssueDate
        )
    }

    pub fn is_money(self) -> bool {
        matches!(
            self,
            Self::UnitPrice
                | Self::GrossPrice
                | Self::PriceDiscount
                | Self::PaidAmount
                | Self::Rounding
                | Self::VatTotalInEur
                | Self::Amount
                | Self::BaseAmount
        )
    }

    /// The only codes the field accepts. A reason code depends on the kind of
    /// its adjustment instead.
    pub fn codes(self) -> Option<CodeList> {
        match self {
            Self::CurrencyCode => Some(CodeList::Currency),
            Self::Country => Some(CodeList::Country),
            Self::PaymentMeans => Some(CodeList::PaymentMeans),
            Self::Unit => Some(CodeList::Unit),
            _ => None,
        }
    }
}
