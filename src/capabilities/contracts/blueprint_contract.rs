use common::field_type::FieldType;
use common::money::MoneyRounding;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct TableContract {
    pub name: String,
    pub global: bool,
    pub create: bool,
    pub root_table: Option<String>,
    pub columns_json: Value,
    pub indexes_json: Value,
    pub row_display_columns: Vec<String>,
    pub default_currency: Option<String>,
    pub columns: Vec<ColumnContract>,
    pub links: Vec<LinkContract>,
    pub projections: Vec<ProjectionContract>,
    pub conversions: Vec<ConversionContract>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledger_postings: Vec<LedgerPostingContract>,
    pub validations: Vec<ValidationContract>,
    pub scripts: Vec<ScriptContract>,
    #[serde(flatten, deserialize_with = "deserialize_blueprint_settings")]
    pub settings: super::BlueprintSettings,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ColumnContract {
    pub ordinal: i32,
    pub physical_name: String,
    pub display_name: String,
    pub field_type: FieldType,
    #[serde(with = "common::money::rounding_serde")]
    pub rounding: MoneyRounding,
    pub currency: Option<String>,
    #[serde(default)]
    pub row_currency: crate::column_types::row_currency::RowCurrency,
    pub generated_from_physical_column: Option<String>,
    pub generated_role: Option<String>,
    pub hidden_from_forms: bool,
    pub invoice_template_managed: bool,
    pub quantity_ledger: bool,
    pub boolean_ledger: i32,
    pub option_aliases: Vec<OptionAliasContract>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OptionAliasContract {
    pub canonical_value: String,
    pub display_alias: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LinkContract {
    pub physical_column: String,
    pub target_global: bool,
    pub target_table: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectionContract {
    #[serde(default)]
    pub kind: common::proto::komp_ac::table_definition::LinkedValueKind,
    pub output_physical_column: String,
    pub link_physical_column: String,
    pub source_physical_column: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConversionContract {
    pub amount_physical_column: String,
    pub converted_physical_column: String,
    pub link_physical_column: String,
    pub date_physical_column: String,
}

/// A column posting into a ledger column of the table one of its links
/// points at. The target is named physically within that table.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LedgerPostingContract {
    pub source_physical_column: String,
    pub link_physical_column: String,
    pub target_physical_column: String,
    pub date_physical_column: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ValidationContract {
    pub data_key: String,
    pub config: Value,
    pub locked: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScriptContract {
    pub target_column: String,
    pub target_column_type: FieldType,
    pub script: String,
    pub description: Option<String>,
}

pub(crate) fn deserialize_blueprint_settings<'de, D>(
    deserializer: D,
) -> Result<super::BlueprintSettings, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct SettingsVisitor;
    impl<'de> serde::de::Visitor<'de> for SettingsVisitor {
        type Value = super::BlueprintSettings;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("unique blueprint setting fields")
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            let mut settings = super::BlueprintSettings::new();
            while let Some((key, value)) = map.next_entry::<String, Value>()? {
                if settings.insert(key.clone(), value).is_some() {
                    return Err(serde::de::Error::custom(crate::i18n::text_args(
                        "server-detail-6a3a984cb4f7",
                        &[("v0", format!("{}", key))],
                    )));
                }
            }
            Ok(settings)
        }
    }
    deserializer.deserialize_map(SettingsVisitor)
}


#[cfg(test)]
mod linked_value_kind_tests {
    use super::ProjectionContract;
    use common::proto::komp_ac::table_definition::LinkedValueKind;

    #[test]
    fn legacy_projections_are_copies_and_lookups_round_trip() {
        let mut value = serde_json::json!({
            "output_physical_column": "3", "link_physical_column": "2", "source_physical_column": "1",
        });
        let copied: ProjectionContract = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(copied.kind, LinkedValueKind::Copied);
        value["kind"] = serde_json::json!("Lookup");
        let lookup: ProjectionContract = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(lookup.kind, LinkedValueKind::Lookup);
        assert_eq!(serde_json::to_value(lookup).unwrap(), value);
        value["kind"] = serde_json::json!("Unknown");
        assert!(serde_json::from_value::<ProjectionContract>(value).is_err());
    }
}
