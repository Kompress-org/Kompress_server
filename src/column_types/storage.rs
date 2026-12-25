//! How a column holds its value. It is decided once from the column's type, and
//! row values are read, checked and bound by it, never by an SQL type name.

use common::field_type::FieldType;
use common::proto::kompress::common::CellKind;

use super::temporal::TemporalType;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Storage {
    Text,
    Boolean,
    Integer,
    BigInt,
    Decimal,
    /// A decimal in the column's currency.
    Money,
    /// The id of a row in the linked table.
    Link,
    Temporal(TemporalType),
}

impl Storage {
    /// The core type's storage, or the one the owning module's capability
    /// names. `None` is a compound type such as `accounting`, which expands
    /// into other columns and is never stored.
    pub fn of(field_type: &FieldType) -> Option<Self> {
        core(field_type).or_else(|| crate::capabilities::registry().storage_type(field_type))
    }

    /// The PostgreSQL type the column is created as.
    pub fn sql_type(self) -> String {
        match self {
            Self::Text => "TEXT".to_string(),
            Self::Boolean => "BOOLEAN".to_string(),
            Self::Integer => "INTEGER".to_string(),
            Self::BigInt | Self::Link => "BIGINT".to_string(),
            Self::Decimal | Self::Money => "NUMERIC".to_string(),
            Self::Temporal(temporal_type) => temporal_type.sql_type(),
        }
    }

    /// The kind of value a row write gives the column.
    pub fn cell_kind(self) -> CellKind {
        match self {
            Self::Text => CellKind::Text,
            Self::Boolean => CellKind::Boolean,
            Self::Integer | Self::BigInt => CellKind::Integer,
            Self::Decimal => CellKind::Decimal,
            Self::Money => CellKind::Money,
            Self::Link => CellKind::Link,
            Self::Temporal(_) => CellKind::Temporal,
        }
    }
}

/// `None` for a module's type, which its capability stores.
fn core(field_type: &FieldType) -> Option<Storage> {
    Some(match field_type {
        FieldType::Text
        | FieldType::Phone
        | FieldType::PhoneExtension
        | FieldType::PhoneType
        | FieldType::PhoneCountry
        | FieldType::Currency
        | FieldType::CompanySource
        | FieldType::Iban
        | FieldType::IbanCountry
        | FieldType::IbanBban
        | FieldType::IbanBankIdentifier
        | FieldType::IbanBranchIdentifier
        | FieldType::CreditCard
        | FieldType::EmailAddress
        | FieldType::Gtin8
        | FieldType::Gtin12
        | FieldType::Gtin13
        | FieldType::Gtin14
        | FieldType::EnumLedger(_) => Storage::Text,
        FieldType::Boolean => Storage::Boolean,
        FieldType::PhoneCallingCode | FieldType::Int => Storage::Integer,
        FieldType::BigInt => Storage::BigInt,
        FieldType::Link(_) => Storage::Link,
        FieldType::Numeric => Storage::Decimal,
        FieldType::Money => Storage::Money,
        FieldType::Date
        | FieldType::Period
        | FieldType::Instant(_)
        | FieldType::RawDateTime(_)
        | FieldType::Time(_)
        | FieldType::Duration(_) => Storage::Temporal(TemporalType::try_from(field_type).ok()?),
        FieldType::EinvoiceStatus
        | FieldType::Accounting(_)
        | FieldType::BankReconciliation(_)
        | FieldType::Eshop(_)
        | FieldType::ExchangeRates(_)
        | FieldType::Inventory(_)
        | FieldType::PostingTemplates(_)
        | FieldType::Pricing(_)
        | FieldType::Sales(_)
        | FieldType::ChildReference => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links_and_money_are_their_own_storage() {
        assert_eq!(core(&FieldType::Link("customers".into())), Some(Storage::Link));
        assert_eq!(core(&FieldType::BigInt), Some(Storage::BigInt));
        assert_eq!(core(&FieldType::Money), Some(Storage::Money));
        assert_eq!(core(&FieldType::Numeric), Some(Storage::Decimal));
        assert_eq!(Storage::Link.sql_type(), Storage::BigInt.sql_type());
        assert_eq!(Storage::Money.sql_type(), Storage::Decimal.sql_type());
        assert_eq!(Storage::Link.cell_kind(), CellKind::Link);
    }
}
