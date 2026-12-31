use common::field_type::FieldType;
use ui_guide::{protocol as g, types::*};

/// Only the type discriminant and temporal precision are projected, never link payloads.
pub(super) fn field_type(value: &FieldType) -> g::FieldType {
    g::FieldType {
        kind: value.name().to_string(),
        precision: value.precision().map(|p| u32::from(p.get())),
    }
}
pub(super) fn format_hint(value: &FieldType) -> FormatHint {
    match value {
        FieldType::Boolean => FormatHint::Boolean,
        FieldType::Int | FieldType::BigInt => FormatHint::Integer,
        FieldType::Numeric => FormatHint::Decimal,
        FieldType::Money => FormatHint::Money,
        FieldType::Date | FieldType::Period => FormatHint::Date,
        FieldType::Instant(_) | FieldType::RawDateTime(_) => FormatHint::Timestamp,
        FieldType::Time(_) => FormatHint::Time,
        FieldType::Duration(_) => FormatHint::Duration,
        FieldType::Link(_) => FormatHint::Identifier,
        FieldType::Text
        | FieldType::Phone
        | FieldType::PhoneExtension
        | FieldType::PhoneType
        | FieldType::PhoneCountry
        | FieldType::Currency
        | FieldType::PhoneCallingCode
        | FieldType::CompanySource
        | FieldType::EinvoiceStatus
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
        | FieldType::EnumLedger(_)
        | FieldType::Accounting(_)
        | FieldType::BankReconciliation(_)
        | FieldType::Eshop(_)
        | FieldType::ExchangeRates(_)
        | FieldType::Inventory(_)
        | FieldType::PostingTemplates(_)
        | FieldType::Pricing(_)
        | FieldType::Sales(_)
        | FieldType::ChildReference => FormatHint::Text,
    }
}
pub(super) fn validation(
    column: &str,
    value: &common::proto::kompress::table_validation::FieldValidation,
    locked: bool,
) -> Vec<g::ValidationRule> {
    let mut categories = Vec::new();
    if value.required {
        categories.push(ValidationCategory::Required);
    }
    if value.limits.is_some() {
        categories.push(ValidationCategory::Length);
    }
    if value.pattern.as_ref().is_some_and(|pattern| !pattern.rules.is_empty()) {
        categories.push(ValidationCategory::Pattern);
    }
    if value.allowed_values.is_some() {
        categories.push(ValidationCategory::Whitelist);
    }
    if value.mask.is_some() {
        categories.push(ValidationCategory::Pattern);
    }
    if value.external_validation_enabled {
        categories.push(ValidationCategory::Custom);
    }
    categories.sort_by_key(|c| c.as_str());
    categories.dedup();
    categories
        .into_iter()
        .map(|category| g::ValidationRule {
            column: UserText::new(column),
            category,
            assigned: true,
            required: value.required,
            locked: locked || value.locked,
        })
        .collect()
}

#[cfg(test)]
mod ui_guide_tests {
    use super::*;
    #[test]
    fn hidden_link_type_does_not_reveal_target() {
        let ty = FieldType::Link("HOSTILE_HIDDEN_TABLE".into());
        assert!(
            !serde_json::to_string(&field_type(&ty))
                .unwrap()
                .contains("HOSTILE")
        );
    }
    #[test]
    fn every_field_type_projects_valid_slug() {
        for name in FieldType::names() {
            assert!(is_slug(name), "bad slug: {name}");
        }
        for ty in [
            FieldType::Currency,
            FieldType::ChildReference,
            FieldType::ExchangeRates(common::field_type::ExchangeRatesField::ExchangeRate),
            FieldType::Money,
            FieldType::Text,
        ] {
            let projected = field_type(&ty);
            assert!(is_slug(&projected.kind), "bad slug: {}", projected.kind);
        }
    }
    #[test]
    fn validation_literals_never_escape() {
        let mut rule =
            crate::table_validation::config::empty_field_validation("HOSTILE_PHYSICAL".into());
        rule.allowed_values = Some(common::proto::kompress::table_validation::AllowedValues {
            values: vec!["HOSTILE_LITERAL".into()],
            allow_empty: false,
            case_insensitive: false,
        });
        let projected = validation("column", &rule, true);
        assert!(
            !serde_json::to_string(&projected)
                .unwrap()
                .contains("HOSTILE")
        );
        assert!(projected[0].locked);
    }
    #[test]
    fn a_guide_without_rules_is_no_pattern() {
        let mut rule = crate::table_validation::config::empty_field_validation("unit".into());
        rule.pattern = Some(common::proto::kompress::table_validation::PatternRules {
            rules: Vec::new(),
            description: Some("H87 je kus.".into()),
        });
        assert!(validation("column", &rule, false).is_empty());
    }
    #[test]
    fn field_names_are_bounded_untrusted_text() {
        let name = UserText::new(&format!("\0{}\n", "x".repeat(256)));
        assert_eq!(name.as_str().chars().count(), 128);
        assert!(!name.as_str().chars().any(char::is_control));
    }
}
