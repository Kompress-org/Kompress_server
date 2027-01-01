// src/table_definition/models.rs
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use std::collections::{HashMap, HashSet};
use tonic::Status;

use crate::column_types::storage::Storage;
use crate::table_definition::operations::post_table_definition::{
    validate_column_alias, validate_table_identifier,
};
use common::alias::canonical_alias;
use common::field_type::{FieldType, ParseFieldTypeError, ParseFieldTypeErrorKind};
use common::proto::kompress::table_definition::{
    AccountingDefinition, BooleanLedgerOperator, ColumnDefinition, ExchangeRateDefinition, GeneratedColumnAlias,
    LinkedValueDefinition, LedgerPostingDefinition, MoneyRounding,
    PostTableDefinitionRequest, RowCurrencyDefinition, LinkMode,
};

/// The PostgreSQL type a column of this type is created as. `None` is a
/// compound type such as `accounting`, which expands into other columns and is
/// never stored.
pub fn field_type_sql(kind: &FieldType) -> Option<String> {
    Storage::of(kind).map(Storage::sql_type)
}

/// Reads a column type a client sent: in a table definition, a column change
/// or a blueprint. A link must name a valid table identifier; whether that
/// table exists is settled where the profile is known, inside the writing
/// transaction.
pub fn parse_field_type(value: &str) -> Result<FieldType, Status> {
    let kind = FieldType::parse(value).map_err(|error| field_type_error(&error))?;
    if let Some(target) = kind.link_target() {
        validate_table_identifier(
            target,
            TableIdentifierKind::Reference {
                label: "Linked table name",
            },
        )?;
    }
    Ok(kind)
}

fn field_type_error(error: &ParseFieldTypeError) -> Status {
    let input = error.input.trim();
    let head = input.split('(').next().unwrap_or(input).trim();
    let argument = input
        .split_once('(')
        .map(|(_, rest)| rest.trim_end_matches(')').trim())
        .unwrap_or_default();
    let (key, value) = match error.kind {
        ParseFieldTypeErrorKind::Unknown if head.eq_ignore_ascii_case("user_datetime") => {
            return crate::i18n::status(tonic::Code::InvalidArgument, "server-final-9838648ba36d");
        }
        ParseFieldTypeErrorKind::InvalidPrecision => ("server-template-b6239c17f11a", input),
        ParseFieldTypeErrorKind::InvalidEnumOptions => ("server-enum-ledger-options", input),
        ParseFieldTypeErrorKind::PrecisionOutOfRange => ("server-template-4f9501dd38d0", argument),
        ParseFieldTypeErrorKind::UnexpectedArgument
            if head.eq_ignore_ascii_case("date") || head.eq_ignore_ascii_case("period") =>
        {
            ("server-template-2bb6553f3707", head)
        }
        ParseFieldTypeErrorKind::Unknown
        | ParseFieldTypeErrorKind::UnexpectedArgument
        | ParseFieldTypeErrorKind::MissingLinkTarget => ("server-template-4fea5ada3abe", input),
    };
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        key,
        &[("v0", value.to_string())],
    )
}

/// Reads a column type the server stored. A spelling that no longer parses is
/// corrupt metadata, not a client mistake.
pub fn decode_field_type(value: &str, name: &str) -> Result<FieldType, sqlx::Error> {
    FieldType::parse(value).map_err(|error| sqlx::Error::ColumnDecode {
        index: name.to_string(),
        source: Box::new(error),
    })
}

pub fn read_field_type(row: &sqlx::postgres::PgRow, name: &str) -> Result<FieldType, sqlx::Error> {
    use sqlx::Row;
    let value: String = row.try_get(name)?;
    decode_field_type(&value, name)
}

mod link_mode_serde {
    use common::proto::kompress::table_definition::LinkMode;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(mode: &LinkMode, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_i32(*mode as i32)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<LinkMode, D::Error> {
        LinkMode::try_from(i32::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

pub(crate) fn parse_link_mode(value: i16) -> Result<LinkMode, Status> {
    LinkMode::try_from(i32::from(value)).map_err(crate::error::internal)
}

pub(crate) fn read_link_mode(row: &sqlx::postgres::PgRow) -> Result<LinkMode, Status> {
    read_link_mode_at(row, "mode")
}

pub(crate) fn read_link_mode_at(row: &sqlx::postgres::PgRow, column: &str) -> Result<LinkMode, Status> {
    use sqlx::Row;
    let value: i16 = row.try_get(column).map_err(crate::error::internal)?;
    parse_link_mode(value)
}

/// A requested column whose type has been read. Everything after the request
/// boundary works on this; [`ColumnDefinition`] carries the type as the text a
/// client sent and is converted once, by [`ColumnDeclaration::from_request`].
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnDeclaration {
    pub name: String,
    pub field_type: FieldType,
    #[serde(with = "link_mode_serde")]
    pub link_mode: LinkMode,
    #[serde(skip)]
    pub link_conditions: Vec<common::proto::kompress::table_definition::LinkCondition>,
    pub rounding: i32,
    pub quantity_ledger: bool,
    pub currency: String,
    pub required: bool,
    /// No two active rows may hold the same value. Left out of a stored
    /// declaration when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unique: bool,
    pub boolean_ledger: i32,
    pub linked_value: Option<LinkedValueDefinition>,
    /// What a request asks for. A stored declaration leaves this out: the
    /// relationship lives on the column rows, by physical name.
    pub row_currency: Option<RowCurrencyDefinition>,
    /// What a request asks for. A stored declaration leaves this out: the
    /// postings live in `table_definition_ledger_postings`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledger_postings: Vec<LedgerPostingDefinition>,
    /// What a request asks for on an ACCOUNTING column. A stored declaration
    /// leaves this out: the bindings live in `table_accounting_definitions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<AccountingDefinition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_rate: Option<ExchangeRateDefinition>,
}

impl ColumnDeclaration {
    // The source profile owns the type of a live linked value.
    pub(crate) fn is_lookup_value(&self) -> bool {
        self.linked_value.as_ref().is_some_and(|link| link.mode == LinkMode::Lookup as i32 && !link.overridable)
    }

    /// A column the server declares itself, with no rounding, ledger,
    /// currency or linked value.
    pub fn new(name: impl Into<String>, field_type: impl Into<FieldType>) -> Self {
        Self {
            name: name.into(),
            field_type: field_type.into(),
            link_mode: LinkMode::Lookup,
            link_conditions: Vec::new(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            currency: String::new(),
            required: false,
            unique: false,
            boolean_ledger: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            accounting: None,
            exchange_rate: None,
        }
    }

    /// Whether this column's currency is kept per row rather than fixed.
    pub(crate) fn has_row_currency(&self) -> bool {
        self.field_type.is_money() && self.row_currency.is_some()
    }

    pub fn from_request(column: ColumnDefinition) -> Result<Self, Status> {
        if column.child_reference.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-298337a3acd9",
            ));
        }
        let field_type = parse_field_type(&column.field_type)?;
        if (field_type == crate::column_types::exchange_rate::KIND) != column.exchange_rate.is_some() {
            return Err(crate::column_types::exchange_rate::invalid_definition());
        }
        let link_mode = LinkMode::try_from(column.link_mode)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-6444157fb23a"))?;
        if !matches!(field_type, FieldType::Link(_)) && link_mode != LinkMode::Lookup {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-c876df4bbf38"));
        }
        Ok(Self {
            field_type,
            link_mode,
            link_conditions: column.link_conditions,
            name: column.name,
            rounding: column.rounding,
            quantity_ledger: column.quantity_ledger,
            currency: column.currency,
            required: column.required,
            unique: column.unique,
            boolean_ledger: column.boolean_ledger,
            linked_value: column.linked_value,
            row_currency: column.row_currency,
            ledger_postings: column.ledger_postings,
            accounting: column.accounting,
            exchange_rate: column.exchange_rate,
        })
    }

    /// The column as a client sees it, with the type in its canonical spelling.
    pub fn to_request(&self) -> ColumnDefinition {
        ColumnDefinition {
            name: self.name.clone(),
            field_type: self.field_type.to_string(),
            link_mode: self.link_mode as i32,
            link_conditions: self.link_conditions.clone(),
            rounding: self.rounding,
            quantity_ledger: self.quantity_ledger,
            currency: self.currency.clone(),
            required: self.required,
            unique: self.unique,
            boolean_ledger: self.boolean_ledger,
            linked_value: self.linked_value.clone(),
            row_currency: self.row_currency.clone(),
            ledger_postings: self.ledger_postings.clone(),
            child_reference: None,
            accounting: self.accounting.clone(),
            exchange_rate: self.exchange_rate.clone(),
        }
    }
}

/// [`PostTableDefinitionRequest`] with its column types read. Built once at
/// the request boundary by `try_from`; modules and the definition pipeline
/// work on this.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableDefinitionRequest {
    pub table_name: String,
    pub columns: Vec<ColumnDeclaration>,
    pub indexes: Vec<String>,
    pub unique_groups: Vec<common::proto::kompress::table_definition::UniqueGroup>,
    pub profile_name: String,
    pub row_display_columns: Vec<String>,
    pub accounting_currency: String,
    pub rate_source_id: String,
    pub foreign_currencies: Vec<String>,
    pub global: bool,
    pub generated_aliases: Vec<GeneratedColumnAlias>,
}

impl TryFrom<PostTableDefinitionRequest> for TableDefinitionRequest {
    type Error = Status;

    fn try_from(request: PostTableDefinitionRequest) -> Result<Self, Status> {
        Ok(Self {
            columns: request
                .columns
                .into_iter()
                .map(ColumnDeclaration::from_request)
                .collect::<Result<_, _>>()?,
            table_name: request.table_name,
            indexes: request.indexes,
            unique_groups: request.unique_groups,
            profile_name: request.profile_name,
            row_display_columns: request.row_display_columns,
            accounting_currency: request.accounting_currency,
            rate_source_id: request.rate_source_id,
            foreign_currencies: request.foreign_currencies,
            global: request.global,
            generated_aliases: request.generated_aliases,
        })
    }
}

pub fn validate_ledger_configuration(column: &ColumnDeclaration) -> Result<(), Status> {
    let field_type = &column.field_type;
    let boolean_ledger = BooleanLedgerOperator::try_from(column.boolean_ledger).map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-2e94e74ca35c",
            &[("v0", format!("{}", column.name))],
        )
    })?;
    let has_boolean_ledger = matches!(
        boolean_ledger,
        BooleanLedgerOperator::Any | BooleanLedgerOperator::All
    );

    if column.quantity_ledger && has_boolean_ledger {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-7b6810d2be50",
            &[("v0", format!("{}", column.name))],
        ));
    }
    if column.quantity_ledger && !field_type.is_numeric() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-95b7688f7437",
            &[("v0", format!("{}", column.name))],
        ));
    }
    if has_boolean_ledger && *field_type != FieldType::Boolean {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-f7727d9bd994",
            &[("v0", format!("{}", column.name))],
        ));
    }
    Ok(())
}

/// Rejects `unique` on a column whose values do not identify a row, or whose
/// values the server writes itself: ledger columns and linked values. A unique
/// link makes the relation one to one: each target row is linked at most once.
pub fn validate_unique_configuration(column: &ColumnDeclaration) -> Result<(), Status> {
    if !column.unique {
        return Ok(());
    }
    validate_unique_member(column)
}

pub fn validate_unique_member(column: &ColumnDeclaration) -> Result<(), Status> {
    let identifies_rows = matches!(
        column.field_type,
        FieldType::Text
            | FieldType::Phone
            | FieldType::Iban
            | FieldType::EmailAddress
            | FieldType::Int
            | FieldType::BigInt
            | FieldType::Date
            | FieldType::Gtin8
            | FieldType::Gtin12
            | FieldType::Gtin13
            | FieldType::Gtin14
            | FieldType::Link(_)
    );
    if !identifies_rows
        || column.quantity_ledger
        || has_boolean_ledger(column)
        || column.linked_value.is_some()
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-unique-not-allowed",
            &[("v0", column.name.clone())],
        ));
    }
    Ok(())
}

pub fn has_boolean_ledger(column: &ColumnDeclaration) -> bool {
    matches!(
        BooleanLedgerOperator::try_from(column.boolean_ledger),
        Ok(BooleanLedgerOperator::Any | BooleanLedgerOperator::All)
    )
}

pub fn is_ledger_backed(column: &ColumnDeclaration) -> bool {
    column.quantity_ledger
        || has_boolean_ledger(column)
        || column.field_type.enum_ledger_options().is_some()
}

/// What a ledger-backed column holds before anything is pushed to it, as
/// the clause that follows its type when it is created.
pub(crate) fn ledger_default_clause(
    field_type: &FieldType,
    quantity_ledger: bool,
    boolean_ledger: i32,
) -> String {
    if quantity_ledger {
        " NOT NULL DEFAULT 0".to_string()
    } else if boolean_ledger != 0 {
        " NOT NULL DEFAULT FALSE".to_string()
    } else if let Some(option) = field_type
        .enum_ledger_options()
        .and_then(|options| options.default_option())
    {
        format!(" NOT NULL DEFAULT '{}'", option.replace('\'', "''"))
    } else {
        String::new()
    }
}

/// How a client should treat one column, independent of its stored identity.
///
/// `generated_from` is the column this one was generated from, which the caller
/// reads from what the table recorded. It is passed in rather than worked out
/// here: a companion's name no longer has to contain its parent's, so there is
/// nothing in the name to work it out from.
pub struct ColumnSemantics {
    pub generated: bool,
    pub read_only: bool,
    pub renameable: bool,
    pub generated_from: String,
}

pub fn column_semantics(field_type: &FieldType, generated_from: Option<&str>) -> ColumnSemantics {
    let generated = field_type.is_generated_phone() || field_type.is_generated_iban()
        || matches!(field_type, FieldType::CompanySource | FieldType::ChildReference);
    // A phone extension is typed by the user; every other companion is
    // derived from its parent's value.
    let read_only = *field_type == FieldType::EinvoiceStatus || generated && !matches!(field_type, FieldType::PhoneExtension | FieldType::CompanySource);
    ColumnSemantics {
        generated,
        read_only,
        renameable: true,
        generated_from: generated_from.unwrap_or_default().to_string(),
    }
}

/// What a companion *is* to the column that generated it.
///
/// A companion's name is the user's to choose, so the name cannot say which
/// companion it is; the role does, and it is stored next to the column.
/// Everything that has to find a companion asks for a role, never for a name.
pub mod companion_role {
    pub const SOURCE: &str = "source";
    pub const EXTENSION: &str = "extension";
    pub const TYPE: &str = "type";
    pub const COUNTRY: &str = "country";
    pub const CALLING_CODE: &str = "calling_code";
    pub const BBAN: &str = "bban";
    pub const BANK_IDENTIFIER: &str = "bank_identifier";
    pub const BRANCH_IDENTIFIER: &str = "branch_identifier";
    /// The link to a pricing conversion.
    pub const CONVERSION: &str = "conversion";
    pub const EXCHANGE_RATE: &str = "exchange_rate";
    pub const EXCHANGE_RATE_DATE: &str = "exchange_rate_date";
}

/// The companions a PHONE column brings: the name each one takes by default,
/// its type, and the role it plays for its parent.
///
/// The default name is still built from the parent's, because a default has to
/// be called something and that is the name these columns have always had. It
/// is only a default now: the role is what identifies the column afterwards.
pub fn phone_companion_fields(phone_name: &str) -> [(String, FieldType, &'static str); 4] {
    [
        (
            format!("{}_ext", phone_name),
            FieldType::PhoneExtension,
            companion_role::EXTENSION,
        ),
        (
            format!("{}_type", phone_name),
            FieldType::PhoneType,
            companion_role::TYPE,
        ),
        (
            format!("{}_country", phone_name),
            FieldType::PhoneCountry,
            companion_role::COUNTRY,
        ),
        (
            format!("{}_calling_code", phone_name),
            FieldType::PhoneCallingCode,
            companion_role::CALLING_CODE,
        ),
    ]
}

pub fn iban_companion_fields(iban_name: &str) -> [(String, FieldType, &'static str); 4] {
    [
        (
            format!("{}_country", iban_name),
            FieldType::IbanCountry,
            companion_role::COUNTRY,
        ),
        (
            format!("{}_bban", iban_name),
            FieldType::IbanBban,
            companion_role::BBAN,
        ),
        (
            format!("{}_bank_identifier", iban_name),
            FieldType::IbanBankIdentifier,
            companion_role::BANK_IDENTIFIER,
        ),
        (
            format!("{}_branch_identifier", iban_name),
            FieldType::IbanBranchIdentifier,
            companion_role::BRANCH_IDENTIFIER,
        ),
    ]
}

/// The names a request asks the generated columns to be known by.
///
/// A generated column's name is a display name over a physical column, the same
/// as any other column's, so it can be chosen freely. What it cannot be is
/// chosen in the column list: the definition row must be named after its own
/// type, and what it expands into is decided here. This is the way to say
/// "call the debit column `md`" while the table is being created, instead of
/// creating it and renaming it afterwards.
///
/// Every alias is resolved through here, so nothing downstream has to know
/// whether a generated column kept its default name.
///
/// # Which generated columns may be renamed
///
/// Every one whose relationship to what generated it is recorded. ACCOUNTING
/// has always had `table_accounting_definitions`, naming its columns by
/// physical column; the PHONE and IBAN companions now carry
/// `generated_from_physical_column` and `generated_role` on the column itself,
/// so the write path asks for "this phone's country" rather than for a name it
/// assembled.
#[derive(Debug, Default)]
pub struct GeneratedAliases {
    by_generated_name: HashMap<String, String>,
}

impl GeneratedAliases {
    /// Validates the aliases a request carries, as names.
    ///
    /// Whether each one names a column the request actually generates is not
    /// known yet -- that is the expansion's answer, and
    /// [`expand_generated_columns`] gives it.
    pub fn new(aliases: &[GeneratedColumnAlias]) -> Result<Self, Status> {
        let mut by_generated_name = HashMap::new();
        for alias in aliases {
            let generated_name = alias.generated_name.trim();
            if generated_name.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-6f80a3e41fd2",
                ));
            }
            // The display spelling is broad Unicode; its canonical lookup key
            // still may not claim a system column.
            let name = validate_column_alias(&alias.alias)?;
            if by_generated_name
                .insert(generated_name.to_string(), name)
                .is_some()
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-ae856d83944b",
                    &[("v0", format!("{}", generated_name))],
                ));
            }
        }
        Ok(Self { by_generated_name })
    }

    /// The name a generated column will be known by: its alias if it was given
    /// one, otherwise the name the backend gives it.
    pub fn of<'a>(&'a self, generated_name: &'a str) -> &'a str {
        self.by_generated_name
            .get(generated_name)
            .map(String::as_str)
            .unwrap_or(generated_name)
    }

    pub(crate) fn is_aliased(&self, generated_name: &str) -> bool {
        self.by_generated_name.contains_key(generated_name)
    }

    /// Rejects an alias for a column this request never generates, so a typo
    /// fails loudly instead of being dropped.
    fn reject_unclaimed(&self, claimed: &HashSet<String>) -> Result<(), Status> {
        for generated_name in self.by_generated_name.keys() {
            if !claimed.contains(generated_name) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-659ab5f0a7a1",
                    &[("v0", format!("{}", generated_name))],
                ));
            }
        }
        Ok(())
    }
}

/// One column the expansion produces, and where it came from.
///
/// A column the user declared carries no provenance. A generated one carries
/// the name of the column that generated it and the role it plays for it --
/// the relationship stored with the generated column.
#[derive(Debug, Clone)]
pub struct ExpandedColumn {
    pub definition: ColumnDeclaration,
    /// Display name of the column this was generated from.
    pub generated_from: Option<String>,
    /// Which companion of that column this is. See [`companion_role`].
    pub generated_role: Option<&'static str>,
}

impl ExpandedColumn {
    pub(crate) fn declared(definition: ColumnDeclaration) -> Self {
        Self {
            definition,
            generated_from: None,
            generated_role: None,
        }
    }
}

pub fn expand_generated_columns(
    columns: Vec<ColumnDeclaration>,
    aliases: &GeneratedAliases,
) -> Result<Vec<ExpandedColumn>, Status> {
    expand_generated_columns_with_modules(columns, aliases, &crate::capabilities::registry())
}

pub(crate) fn expand_generated_columns_with_modules(
    columns: Vec<ColumnDeclaration>,
    aliases: &GeneratedAliases,
    modules: &crate::capabilities::CapabilityRegistry,
) -> Result<Vec<ExpandedColumn>, Status> {
    modules.validate_declarations(&columns)?;
    let selected_modules = modules.ids();
    let requested_names = columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    let mut generated_names = HashSet::new();
    let mut expanded = Vec::with_capacity(columns.len());
    let column_types = crate::column_types::registry::column_type_catalog();
    // The generated columns this request really produces, under the names the
    // backend gives them. An alias for anything not in here is a mistake.
    let mut claimed = HashSet::new();

    for column in columns {
        if (column_semantics(&column.field_type, None).generated
            || column_types
                .iter()
                .any(|spec| !spec.declarable && spec.describes(&column.field_type)))
            && column.linked_value.is_none()
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-5f965e72e3bf",
                &[("v0", format!("{}", column.field_type))],
            ));
        }
        let mut column = column;
        if crate::modules::company_directory::is_company_link(&column.field_type) {
            column.link_mode = LinkMode::Copied;
        }
        let field_type = column.field_type.clone();
        let source_name = column.name.clone();
        if let Some(domain_columns) = modules.expand_column(
            &column,
            &mut crate::capabilities::ExpansionContext {
                selected_modules: &selected_modules,
                aliases,
                requested_names: &requested_names,
                generated_names: &mut generated_names,
                claimed_aliases: &mut claimed,
            },
        )? {
            expanded.extend(domain_columns);
            continue;
        }
        expanded.push(ExpandedColumn::declared(column));
        let companions = companion_fields(&field_type, &source_name);
        for (generated_name, companion_type, role) in companions {
            claimed.insert(generated_name.clone());
            // The default name is only a default: what this column is to its
            // parent is the role, which travels with it into storage.
            let name = aliases.of(&generated_name).to_string();
            if requested_names.contains(&canonical_alias(&name))
                || !generated_names.insert(canonical_alias(&name))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-4f552b12e18c",
                    &[
                        ("v0", format!("{}", name)),
                        ("v1", field_type.to_string().to_ascii_uppercase()),
                        ("v2", format!("{}", source_name)),
                    ],
                ));
            }
            let mut definition = ColumnDeclaration::new(name, companion_type);
            if matches!(definition.field_type, FieldType::Link(_)) {
                definition.link_mode = LinkMode::Copied;
            }
            expanded.push(ExpandedColumn {
                definition,
                generated_from: Some(source_name.clone()),
                generated_role: Some(role),
            });
        }
    }

    expand_row_currencies(
        &mut expanded,
        aliases,
        &requested_names,
        &mut generated_names,
        &mut claimed,
    )?;
    aliases.reject_unclaimed(&claimed)?;
    Ok(expanded)
}

pub(crate) fn companion_fields(field_type: &FieldType, source_name: &str) -> Vec<(String, FieldType, &'static str)> {
    match field_type {
        FieldType::Phone => phone_companion_fields(source_name).to_vec(),
        FieldType::Iban => iban_companion_fields(source_name).to_vec(),
        _ if crate::modules::company_directory::is_company_link(field_type) => {
            vec![(format!("{source_name} source"), FieldType::CompanySource, companion_role::SOURCE)]
        }
        _ => Vec::new(),
    }
}

/// The name a currency column takes when a money column does not choose one.
pub const DEFAULT_CURRENCY_COLUMN: &str = "currency";

/// Generates the currency column of each per-row money column. Money columns
/// naming the same column share it, so they must agree on who fills it.
fn expand_row_currencies(
    expanded: &mut Vec<ExpandedColumn>,
    aliases: &GeneratedAliases,
    requested_names: &HashSet<String>,
    generated_names: &mut HashSet<String>,
    claimed: &mut HashSet<String>,
) -> Result<(), Status> {
    let mut currency_columns: Vec<(RowCurrencyDefinition, Option<String>)> = Vec::new();
    for column in expanded.iter_mut() {
        let declaration = &mut column.definition;
        let label = declaration.name.clone();
        let Some(definition) = declaration.row_currency.as_mut() else {
            continue;
        };
        if !declaration.field_type.is_money() || !declaration.currency.is_empty() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-row-currency-or-fixed",
                &[("v0", label)],
            ));
        }
        let generated_name = match definition.column.trim() {
            "" => DEFAULT_CURRENCY_COLUMN,
            chosen => chosen,
        }
        .to_string();
        claimed.insert(generated_name.clone());
        definition.column = aliases.of(&generated_name).to_string();
        match currency_columns
            .iter()
            .find(|(existing, _)| canonical_alias(&existing.column) == canonical_alias(&definition.column))
        {
            Some((existing, _)) if existing != definition => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-row-currency-shared",
                    &[("v0", definition.column.clone())],
                ));
            }
            Some(_) => {}
            None => {
                let canonical = canonical_alias(&definition.column);
                if requested_names.contains(&canonical) || !generated_names.insert(canonical) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-34c320955266",
                        &[("v0", definition.column.clone())],
                    ));
                }
                currency_columns.push((definition.clone(), declaration.linked_value.as_ref().map(|_| label)));
            }
        }
    }
    for (definition, parent) in currency_columns {
        // A currency always taken from a source is read through the link. The
        // name stays reserved for the read-only field clients see, and no
        // column is created for it.
        if definition.fill == common::proto::kompress::common::CurrencyFill::LockedToSource as i32 {
            continue;
        }
        let mut declaration =
            ColumnDeclaration::new(definition.column.clone(), FieldType::Currency);
        declaration.row_currency = Some(definition);
        expanded.push(ExpandedColumn {
            definition: declaration,
            generated_role: parent.as_ref().map(|_| "currency"),
            generated_from: parent,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_CURRENCY_COLUMN, ExpandedColumn, GeneratedAliases, column_semantics, companion_role,
        ColumnDeclaration, expand_generated_columns, field_type_sql, validate_ledger_configuration,
    };
    use crate::modules::accounting::schema::*;
    use common::proto::kompress::table_definition::{
        AccountingDefinition, BooleanLedgerOperator, GeneratedColumnAlias, MoneyRounding, RowCurrencyDefinition,
    };
    use common::system_column::ACCOUNT_API_COLUMN;

    use common::field_type::{AccountingField, FieldType};

    fn column(name: &str, field_type: FieldType) -> ColumnDeclaration {
        ColumnDeclaration::new(name, field_type)
    }

    #[test]
    fn request_boundary_preserves_link_targets_and_rejects_unknown_types() {
        let column = ColumnDeclaration::from_request(
            common::proto::kompress::table_definition::ColumnDefinition {
                name: "Buyer".into(),
                field_type: "LINK(Customers)".into(),
                ..Default::default()
            },
        ).unwrap();
        assert_eq!(column.field_type, FieldType::Link("Customers".into()));
        assert_eq!(column.to_request().field_type, "link(Customers)");
        assert!(super::parse_field_type("unknown_future_type").is_err());
    }

    #[test]
    fn stored_declarations_reject_unknown_types_and_missing_fields() {
        let value = serde_json::json!({
            "name": "Total",
            "field_type": "NUMERIC",
            "link_mode": 0,
            "rounding": 0,
            "quantity_ledger": false,
            "currency": "",
            "required": false,
            "boolean_ledger": 0,
            "linked_value": null,
        });
        let column: ColumnDeclaration = serde_json::from_value(value).unwrap();
        assert_eq!(column.field_type, FieldType::Numeric);
        assert!(!column.quantity_ledger);
        assert_eq!(column.boolean_ledger, 0);
        assert_eq!(serde_json::to_value(&column).unwrap()["field_type"], "numeric");
        for field in [
            "link_mode",
            "rounding",
            "quantity_ledger",
            "currency",
            "required",
            "boolean_ledger",
        ] {
            let mut missing = serde_json::to_value(&column).unwrap();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                serde_json::from_value::<ColumnDeclaration>(missing).is_err(),
                "missing {field} should be rejected"
            );
        }
        let mut unknown = serde_json::to_value(&column).unwrap();
        unknown["field_type"] = "unknown_future_type".into();
        assert!(serde_json::from_value::<ColumnDeclaration>(unknown).is_err());
        let mut extra = serde_json::to_value(&column).unwrap();
        extra["unknown_field"] = true.into();
        assert!(serde_json::from_value::<ColumnDeclaration>(extra).is_err());
    }

    /// `table_definitions.columns` is written from a declaration and read in
    /// many places as the contract's definition, which takes a missing key for
    /// an unset one. Every key is set here, so a renamed field fails instead of
    /// reading as empty. Give the stored columns their own reader before that.
    #[test]
    fn stored_columns_have_the_keys_the_contract_reads() {
        use common::proto::kompress::table_definition::{ColumnDefinition, UniqueGroup};
        for stored in [
            serde_json::json!({
                "name": "Price", "field_type": "link(items)", "link_mode": 1, "rounding": 1, "quantity_ledger": true,
                "currency": "EUR", "required": true, "unique": true, "boolean_ledger": 1,
                "linked_value": {"link_column": "Item", "source_column": "Price", "mode": 1, "overridable": true},
                "row_currency": {"column": "Currency", "fill": 1, "source_link_column": "Item", "source_column": "Currency"}
            }),
            serde_json::json!({
                "name": "Rate", "field_type": "numeric", "link_mode": 0, "rounding": 1, "quantity_ledger": true,
                "currency": "EUR", "required": true, "boolean_ledger": 1, "linked_value": null, "row_currency": null,
                "exchange_rate": {"currency_column": "Currency", "basis_date_column": "Day"}
            }),
        ] {
            let column: ColumnDeclaration = serde_json::from_value(stored.clone()).unwrap();
            assert_eq!(serde_json::to_value(&column).unwrap(), stored);
            assert_eq!(serde_json::from_value::<ColumnDefinition>(stored).unwrap(), column.to_request());
        }
        let group = serde_json::json!({"columns": ["Number", "Year"]});
        let read: UniqueGroup = serde_json::from_value(group.clone()).unwrap();
        assert_eq!(serde_json::to_value(read).unwrap(), group);
    }

    fn alias(generated_name: &str, alias: &str) -> GeneratedColumnAlias {
        GeneratedColumnAlias {
            generated_name: generated_name.to_string(),
            alias: alias.to_string(),
        }
    }

    #[test]
    fn account_expands_to_an_editable_currency_companion() {
        let expanded = expand_generated_columns(
            vec![column("C.Uctu", AccountingField::Account.into())],
            &GeneratedAliases::default(),
        )
        .unwrap();
        assert_eq!(expanded.len(), 2);
        assert_eq!(expanded[0].definition.name, "C.Uctu");
        assert_eq!(expanded[1].definition.name, "Account currency");
        assert_eq!(
            expanded[1].definition.field_type,
            FieldType::Accounting(AccountingField::AccountCurrency)
        );
        assert!(!expanded[1].definition.required);
        assert!(expanded[1].generated_from.is_none());
        assert!(expanded[1].generated_role.is_none());
    }

    #[test]
    fn account_currency_companion_supports_aliases_and_rejects_collisions() {
        let aliases = GeneratedAliases::new(&[alias("Account currency", "Mena")]).unwrap();
        let expanded = expand_generated_columns(
            vec![column("C.Uctu", AccountingField::Account.into())],
            &aliases,
        ).unwrap();
        assert_eq!(expanded[1].definition.name, "Mena");
        assert!(
            expand_generated_columns(
                vec![column("C.Uctu", AccountingField::Account.into()), column("Mena", FieldType::Text)],
                &aliases
            )
            .is_err()
        );
        assert!(
            expand_generated_columns(
                vec![
                    column("C.Uctu", AccountingField::Account.into()),
                    column("Other currency", AccountingField::AccountCurrency.into())
                ],
                &GeneratedAliases::default()
            )
            .is_err()
        );
    }

    fn aliases(list: &[GeneratedColumnAlias]) -> GeneratedAliases {
        GeneratedAliases::new(list).expect("aliases should be valid")
    }

    fn names(columns: &[ExpandedColumn]) -> Vec<&str> {
        columns
            .iter()
            .map(|column| column.definition.name.as_str())
            .collect()
    }

    /// A generated column is created under the name the request asked for. The
    /// same expansion, the same columns -- only the names differ.
    #[test]
    fn accounting_generates_its_columns_under_the_names_the_request_asked_for() {
        let expanded = expand_generated_columns(
            vec![column("accounting", AccountingField::Accounting.into())],
            &aliases(&[
                alias(ACCOUNTING_DEBIT_COLUMN, "md"),
                alias(ACCOUNTING_CREDIT_COLUMN, "dal"),
                alias(ACCOUNT_API_COLUMN, "ucet"),
            ]),
        )
        .unwrap();

        assert_eq!(
            names(&expanded),
            [
                "name",
                "tax_point_date",
                "md",
                "dal",
                "ucet",
            ]
        );
        // What a column *is* does not move with its name: the account link is
        // still the link, and is still the one companion a row must have.
        let account = &expanded
            .iter()
            .find(|column| column.definition.name == "ucet")
            .unwrap()
            .definition;
        assert_eq!(account.field_type, FieldType::Link("ledger_accounts".into()));
        assert!(account.required, "the account link stays required");
        assert!(
            !expanded[0].definition.required,
            "renaming nothing here should not make a column required"
        );
    }

    /// The money companions keep the definition row's currency and rounding
    /// under any name.
    #[test]
    fn an_aliased_money_companion_keeps_its_currency() {
        let mut definition_row = column("accounting", AccountingField::Accounting.into());
        definition_row.currency = "EUR".to_string();
        definition_row.rounding = MoneyRounding::HalfUp.into();

        let expanded = expand_generated_columns(
            vec![definition_row],
            &aliases(&[alias(ACCOUNTING_DEBIT_COLUMN, "md")]),
        )
        .unwrap();

        let debit = &expanded
            .iter()
            .find(|column| column.definition.name == "md")
            .expect("the debit column is created under its alias")
            .definition;
        assert!(debit.currency.is_empty());
        assert_eq!(debit.rounding, i32::from(MoneyRounding::HalfUp));
        assert_eq!(
            debit.row_currency.as_ref().map(|row| row.column.as_str()),
            Some(DEFAULT_CURRENCY_COLUMN)
        );
    }

    fn per_row(column_name: &str) -> RowCurrencyDefinition {
        RowCurrencyDefinition {
            column: column_name.into(),
            fill: common::proto::kompress::common::CurrencyFill::Manual as i32,
            ..Default::default()
        }
    }

    fn money_per_row(name: &str, currency_column: &str) -> ColumnDeclaration {
        let mut declaration = column(name, FieldType::Money);
        declaration.row_currency = Some(per_row(currency_column));
        declaration
    }

    /// Debit and credit are in the account's currency: no currency column is
    /// created, and its alias names the read-only field a row shows it under.
    #[test]
    fn accounting_amounts_take_the_currency_of_the_account() {
        let mut definition_row = column("accounting", AccountingField::Accounting.into());
        definition_row.currency = "EUR".to_string();
        let expanded = expand_generated_columns(
            vec![definition_row],
            &aliases(&[alias(DEFAULT_CURRENCY_COLUMN, "Mena")]),
        )
        .unwrap();
        assert!(
            expanded
                .iter()
                .all(|column| column.definition.field_type != FieldType::Currency)
        );
        let amounts = expanded
            .iter()
            .filter(|column| column.definition.field_type.is_money())
            .collect::<Vec<_>>();
        assert_eq!(amounts.len(), 2);
        for amount in amounts {
            let currency = amount.definition.row_currency.as_ref().unwrap();
            assert_eq!(currency.column, "Mena");
            assert_eq!(
                currency.fill,
                common::proto::kompress::common::CurrencyFill::LockedToSource as i32
            );
            assert_eq!(currency.source_link_column, ACCOUNT_API_COLUMN);
            assert_eq!(currency.source_column, "denomination_currency");
        }
    }

    #[test]
    fn money_columns_share_a_currency_column_by_default() {
        let expanded = expand_generated_columns(
            vec![money_per_row("Cena", ""), money_per_row("Zlava", "")],
            &GeneratedAliases::default(),
        )
        .unwrap();
        let generated = expanded
            .iter()
            .filter(|column| column.definition.field_type == FieldType::Currency)
            .map(|column| column.definition.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(generated, [DEFAULT_CURRENCY_COLUMN]);
    }

    #[test]
    fn a_money_column_can_ask_for_its_own_currency_column() {
        let expanded = expand_generated_columns(
            vec![money_per_row("Cena", ""), money_per_row("Zlava", "Zlava mena")],
            &GeneratedAliases::default(),
        )
        .unwrap();
        let generated = expanded
            .iter()
            .filter(|column| column.definition.field_type == FieldType::Currency)
            .count();
        assert_eq!(generated, 2);
    }

    #[test]
    fn sharers_must_agree_and_names_must_not_collide() {
        let mut other = money_per_row("Zlava", "");
        other.row_currency.as_mut().unwrap().fill =
            common::proto::kompress::common::CurrencyFill::DefaultFromSource as i32;
        assert!(expand_generated_columns(
            vec![money_per_row("Cena", ""), other],
            &GeneratedAliases::default(),
        )
        .is_err());
        assert!(expand_generated_columns(
            vec![
                money_per_row("Cena", "Popis"),
                column("Popis", FieldType::Text),
            ],
            &GeneratedAliases::default(),
        )
        .is_err());
    }

    #[test]
    fn a_column_cannot_have_a_fixed_and_a_per_row_currency() {
        let mut declaration = money_per_row("Cena", "");
        declaration.currency = "EUR".into();
        assert!(expand_generated_columns(vec![declaration], &GeneratedAliases::default()).is_err());
    }

    /// A companion may be named by the request, and carries the role it plays
    /// for its parent -- which is how the write path finds it afterwards,
    /// whatever it ended up being called.
    #[test]
    fn a_companion_can_be_named_and_remembers_what_it_is() {
        let expanded = expand_generated_columns(
            vec![column("work_phone", FieldType::Phone)],
            &aliases(&[
                alias("work_phone_country", "krajina"),
                alias("work_phone_ext", "klapka"),
            ]),
        )
        .unwrap();

        assert_eq!(
            names(&expanded),
            [
                "work_phone",
                "klapka",
                "work_phone_type",
                "krajina",
                "work_phone_calling_code",
            ]
        );

        let country = expanded
            .iter()
            .find(|column| column.definition.name == "krajina")
            .expect("the country companion is created under its alias");
        assert_eq!(country.generated_from.as_deref(), Some("work_phone"));
        assert_eq!(country.generated_role, Some(companion_role::COUNTRY));

        // The parent is nobody's companion.
        let parent = &expanded[0];
        assert!(parent.generated_from.is_none());
        assert!(parent.generated_role.is_none());
    }

    /// IBAN records the same way.
    #[test]
    fn an_iban_companion_records_its_role_too() {
        let expanded = expand_generated_columns(
            vec![column("bank_account", FieldType::Iban)],
            &aliases(&[alias("bank_account_bban", "cislo_uctu")]),
        )
        .unwrap();

        let bban = expanded
            .iter()
            .find(|column| column.definition.name == "cislo_uctu")
            .expect("the BBAN companion is created under its alias");
        assert_eq!(bban.generated_from.as_deref(), Some("bank_account"));
        assert_eq!(bban.generated_role, Some(companion_role::BBAN));
    }

    /// The companions are still created, under the names the write path
    /// expects. Refusing the alias must not disturb the expansion itself.
    #[test]
    fn refusing_a_companion_alias_leaves_the_expansion_alone() {
        let expanded = expand_generated_columns(
            vec![column("work_phone", FieldType::Phone)],
            &GeneratedAliases::default(),
        )
        .unwrap();

        assert_eq!(
            names(&expanded),
            [
                "work_phone",
                "work_phone_ext",
                "work_phone_type",
                "work_phone_country",
                "work_phone_calling_code",
            ]
        );
    }

    /// An alias for a column the request never generates is a mistake -- most
    /// likely a typo -- and is refused rather than dropped.
    #[test]
    fn an_alias_must_name_a_column_the_request_generates() {
        let error = expand_generated_columns(
            vec![column("accounting", AccountingField::Accounting.into())],
            &aliases(&[alias("dbit", "md")]),
        )
        .unwrap_err();

        assert!(
            error.message().contains("No column named 'dbit'"),
            "{}",
            error.message()
        );
    }

    /// The alias is the name the column really takes, so it is what the
    /// conflict checks are run against.
    #[test]
    fn an_alias_cannot_collide_with_another_column() {
        let error = expand_generated_columns(
            vec![column("accounting", AccountingField::Accounting.into()), column("md", FieldType::Text)],
            &aliases(&[alias(ACCOUNTING_DEBIT_COLUMN, "md")]),
        )
        .unwrap_err();

        assert!(
            error
                .message()
                .contains("conflicts with a column generated"),
            "{}",
            error.message()
        );

        let error = expand_generated_columns(
            vec![column("accounting", AccountingField::Accounting.into())],
            &aliases(&[
                alias(ACCOUNTING_DEBIT_COLUMN, "amount"),
                alias(ACCOUNTING_CREDIT_COLUMN, "amount"),
            ]),
        )
        .unwrap_err();

        assert!(
            error
                .message()
                .contains("conflicts with a column generated"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn an_alias_is_readable_unicode_but_still_has_safe_boundaries() {
        for bad in ["id", "ID🙂", "", "🙂", " md", "md\n"] {
            assert!(
                GeneratedAliases::new(&[alias(ACCOUNTING_DEBIT_COLUMN, bad)]).is_err(),
                "`{bad}` should not be a legal alias"
            );
        }

        for good in ["Md", "1 md", "Číslo (€)", "amount🙂"] {
            assert!(
                GeneratedAliases::new(&[alias(ACCOUNTING_DEBIT_COLUMN, good)]).is_ok(),
                "`{good}` should be a legal alias"
            );
        }

        assert!(GeneratedAliases::new(&[alias("", "md")]).is_err());
        assert!(
            GeneratedAliases::new(&[
                alias(ACCOUNTING_DEBIT_COLUMN, "md"),
                alias(ACCOUNTING_DEBIT_COLUMN, "dal"),
            ])
            .is_err(),
            "one generated column cannot be given two names"
        );
    }

    #[test]
    fn quantity_ledger_columns_require_supported_numeric_types() {
        for field_type in [
            FieldType::Int, FieldType::BigInt, FieldType::Numeric, FieldType::Money,
        ] {
            let mut column = column("balance", field_type);
            column.quantity_ledger = true;
            assert!(validate_ledger_configuration(&column).is_ok());
        }

        let mut column = column("balance", FieldType::Text);
        column.quantity_ledger = true;
        assert!(validate_ledger_configuration(&column).is_err());
    }

    #[test]
    fn boolean_ledger_is_enabled_independently_from_quantity_ledger() {
        for operator in [BooleanLedgerOperator::Any, BooleanLedgerOperator::All] {
            let mut column = column("approved", FieldType::Boolean);
            column.boolean_ledger = operator.into();
            assert!(validate_ledger_configuration(&column).is_ok());
            assert!(!column.quantity_ledger);
        }

        let mut numeric = column("balance", FieldType::Numeric);
        numeric.boolean_ledger = BooleanLedgerOperator::Any.into();
        assert!(validate_ledger_configuration(&numeric).is_err());

        let mut both = column("approved", FieldType::Boolean);
        both.quantity_ledger = true;
        both.boolean_ledger = BooleanLedgerOperator::Any.into();
        assert!(validate_ledger_configuration(&both).is_err());
    }

    #[test]
    fn accounting_expands_to_posting_columns_and_an_account_link() {
        let expanded = expand_generated_columns(
            vec![column("accounting", AccountingField::Accounting.into())],
            &GeneratedAliases::default(),
        )
        .unwrap();
        let fields = expanded
            .iter()
            .map(|column| {
                (
                    column.definition.name.as_str(),
                    &column.definition.field_type,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            fields,
            vec![
                ("name", &FieldType::Text),
                ("tax_point_date", &FieldType::Date),
                ("debit", &FieldType::Money),
                ("credit", &FieldType::Money),
                ("account", &FieldType::Link("ledger_accounts".into())),
            ]
        );
    }

    #[test]
    fn accounting_rejects_conflicting_generated_columns() {
        assert!(
            expand_generated_columns(
                vec![column("accounting", AccountingField::Accounting.into()), column("name", FieldType::Text),],
                &GeneratedAliases::default()
            )
            .is_err()
        );
    }

    #[test]
    fn credit_card_maps_to_text() {
        assert_eq!(field_type_sql(&FieldType::CreditCard).unwrap(), "TEXT");
    }

    #[test]
    fn email_address_maps_to_text() {
        assert_eq!(field_type_sql(&FieldType::EmailAddress).unwrap(), "TEXT");
    }

    #[test]
    fn numeric_maps_to_unconstrained_numeric() {
        assert_eq!(field_type_sql(&FieldType::Numeric).unwrap(), "NUMERIC");
        assert_eq!(field_type_sql(&FieldType::Numeric).unwrap(), "NUMERIC");
    }

    #[test]
    fn gtin_formats_map_to_text() {
        for field_type in [
            FieldType::Gtin8, FieldType::Gtin12, FieldType::Gtin13, FieldType::Gtin14,
        ] {
            assert_eq!(field_type_sql(&field_type).unwrap(), "TEXT");
        }
    }

    #[test]
    fn account_grouping_types_map_to_text() {
        for field_type in [
            FieldType::Accounting(AccountingField::AccountGroup),
            FieldType::Accounting(AccountingField::BalanceSide),
            FieldType::Accounting(AccountingField::StatementClass),
        ] {
            assert_eq!(field_type_sql(&field_type).unwrap(), "TEXT");
        }
    }

    #[test]
    fn phone_column_expands_to_separate_companions() {
        let columns = expand_generated_columns(
            vec![column("work_phone", FieldType::Phone)],
            &GeneratedAliases::default(),
        )
        .unwrap();
        let fields = columns
            .iter()
            .map(|column| {
                (
                    column.definition.name.as_str(),
                    &column.definition.field_type,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            fields,
            vec![
                ("work_phone", &FieldType::Phone),
                ("work_phone_ext", &FieldType::PhoneExtension),
                ("work_phone_type", &FieldType::PhoneType),
                ("work_phone_country", &FieldType::PhoneCountry),
                ("work_phone_calling_code", &FieldType::PhoneCallingCode),
            ]
        );
    }

    #[test]
    fn iban_column_expands_to_read_only_companions() {
        let columns = expand_generated_columns(
            vec![column("bank_account", FieldType::Iban)],
            &GeneratedAliases::default(),
        )
        .unwrap();
        let fields = columns
            .iter()
            .map(|column| {
                (
                    column.definition.name.as_str(),
                    &column.definition.field_type,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            fields,
            vec![
                ("bank_account", &FieldType::Iban),
                ("bank_account_country", &FieldType::IbanCountry),
                ("bank_account_bban", &FieldType::IbanBban),
                ("bank_account_bank_identifier", &FieldType::IbanBankIdentifier),
                ("bank_account_branch_identifier", &FieldType::IbanBranchIdentifier),
            ]
        );

        for (_, field_type) in fields.into_iter().skip(1) {
            let behavior = column_semantics(field_type, Some("bank_account"));
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert!(behavior.renameable, "a companion may be renamed");
            assert_eq!(behavior.generated_from, "bank_account");
        }
    }

    #[test]
    fn phone_column_behaviors_identify_editable_and_detected_values() {
        let phone = column_semantics(&FieldType::Phone, None);
        assert!(!phone.generated);
        assert!(!phone.read_only);
        assert!(phone.renameable);
        assert_eq!(phone.generated_from, "");

        let extension = column_semantics(&FieldType::PhoneExtension, Some("work_phone"));
        assert!(extension.generated);
        assert!(!extension.read_only);
        assert!(extension.renameable);
        assert_eq!(extension.generated_from, "work_phone");

        for field_type in [
            FieldType::PhoneType, FieldType::PhoneCountry, FieldType::PhoneCallingCode,
        ] {
            let behavior = column_semantics(&field_type, Some("work_phone"));
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert_eq!(behavior.generated_from, "work_phone");
        }
    }

    /// The recorded parent is the answer, even when the column's name says
    /// nothing about it -- which is the whole point of recording it.
    #[test]
    fn a_renamed_companion_still_reports_what_it_came_from() {
        let behavior = column_semantics(&FieldType::PhoneCountry, Some("mobil"));

        assert!(behavior.generated);
        assert!(behavior.renameable);
        assert_eq!(behavior.generated_from, "mobil");
    }

    #[test]
    fn phone_companion_name_collision_is_rejected() {
        assert!(
            expand_generated_columns(
                vec![
                    column("work_phone", FieldType::Phone),
                    column("work_phone_type", FieldType::Text),
                ],
                &GeneratedAliases::default()
            )
            .is_err()
        );
    }

    #[test]
    fn iban_companion_name_collision_is_rejected() {
        assert!(
            expand_generated_columns(
                vec![
                    column("bank_account", FieldType::Iban),
                    column("bank_account_bban", FieldType::Text),
                ],
                &GeneratedAliases::default()
            )
            .is_err()
        );
    }

    #[test]
    fn accounting_bindings_skip_generating_bound_name_and_tax_point_date() {
        let mut accounting = column("accounting", AccountingField::Accounting.into());
        accounting.accounting = Some(AccountingDefinition {
            name_column: "C.dokladu".into(),
            tax_point_date_column: "Datum".into(),
            ..Default::default()
        });
        let columns = vec![
            column("C.dokladu", FieldType::Link("Doklady".into())),
            column("Datum", FieldType::Date),
            accounting,
        ];
        let expand = |selected: &[String]| {
            let modules = crate::capabilities::registry().selected(selected).unwrap();
            super::expand_generated_columns_with_modules(
                columns.clone(),
                &GeneratedAliases::default(),
                &modules,
            )
            .unwrap()
        };
        let without_rates = expand(&["accounting".into()]);
        assert_eq!(names(&without_rates), ["C.dokladu", "Datum", "debit", "credit", "account"]);
        let with_rates = expand(&["accounting".into(), "exchange_rates".into()]);
        assert_eq!(names(&with_rates), names(&without_rates));
    }
}
