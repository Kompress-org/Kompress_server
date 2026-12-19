use common::blueprint::{BlueprintSettings, OptionAliasContract, ScriptEnforcement};
use common::field_type::FieldType;
use common::lifecycle_policy::TableLifecyclePolicy;
use common::money::MoneyRounding;
use common::proto::kompress::table_definition::LinkMode;
use common::qr_input_config::TableQrInputConfig;
use common::ui_helper::TableUiHelperConfig;
use common::row_currency::RowCurrency;
use serde::Serialize;
use serde_json::Value;

/// A table as the catalog stores it, physical names included. Export reads it
/// only to fold it back into a [`common::blueprint::TableDeclaration`], and
/// import compares the tables it made against it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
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
    pub ledger_postings: Vec<LedgerPostingContract>,
    pub validations: Vec<ValidationContract>,
    pub scripts: Vec<ScriptContract>,
    pub lifecycle_policy: TableLifecyclePolicy,
    pub qr_input_config: TableQrInputConfig,
    pub ui_helper: TableUiHelperConfig,
    /// What the selected modules keep about the table, by setting name.
    pub settings: BlueprintSettings,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct ColumnContract {
    pub ordinal: i32,
    pub physical_name: String,
    pub display_name: String,
    pub field_type: FieldType,
    pub rounding: MoneyRounding,
    pub currency: Option<String>,
    pub row_currency: RowCurrency,
    pub generated_from_physical_column: Option<String>,
    pub generated_role: Option<String>,
    pub hidden_from_forms: bool,
    pub invoice_template_managed: bool,
    pub quantity_ledger: bool,
    pub boolean_ledger: i32,
    pub option_aliases: Vec<OptionAliasContract>,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub(crate) struct LinkContract {
    pub mode: LinkMode,
    pub physical_column: String,
    pub target_global: bool,
    pub target_table: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub(crate) struct ProjectionContract {
    pub output_physical_column: String,
    pub link_physical_column: String,
    pub source_physical_column: String,
    pub mode: LinkMode,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub overridable: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub(crate) enum ConversionContract {
    Rate {
        rate_physical_column: String,
        source_currency: Option<String>,
        source_currency_column: Option<String>,
        source_currency_field: Option<String>,
        target_currency: String,
        date_physical_column: Option<String>,
        owner_rate_physical_column: Option<String>,
    },
    Amount {
        amount_physical_column: String,
        converted_physical_column: String,
        link_physical_column: String,
        rate_physical_column: String,
    },
}

/// A column posting into a ledger column of the table one of its links
/// points at, in display names; the target is named within that table.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub(crate) struct LedgerPostingContract {
    pub source_column: String,
    pub link_column: String,
    pub target_column: String,
    pub date_column: Option<String>,
    pub direction: common::blueprint::LedgerPostingDirection,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct ValidationContract {
    pub data_key: String,
    pub config: Value,
    pub locked: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct ScriptContract {
    pub target_column: String,
    pub target_column_type: FieldType,
    pub script: String,
    pub description: Option<String>,
    pub display_equation: Option<String>,
    pub enforcement: ScriptEnforcement,
}
