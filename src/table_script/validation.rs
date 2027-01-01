use common::field_type::FieldType;
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use steel_decimal::FunctionRegistryBuilder;

use crate::table_script::dependencies::{AggregateOperation, LedgerEffectOperation};
use crate::table_definition::models::ColumnDeclaration;
use serde_json::Value;
use sqlx::PgConnection;
use steel::parser::ast::{ExprKind, List};
use tonic::Status;

use crate::column_types::money::require_iso_currency_code;
use crate::script_support::database_calls::{DatabaseCallMatch, match_database_call};
use crate::script_support::link_resolution::LinkResolver;
use crate::table_definition::models::{has_boolean_ledger, is_ledger_backed};
use crate::table_script::dependencies::{ColumnAccessOrigin, Dependency, DependencyType};

pub(crate) const SYSTEM_COLUMNS: &[&str] = &["id", "deleted", "created_at", "row_revision"];

// Define prohibited data types for Steel script targets (boolean is explicitly allowed)
const PROHIBITED_TARGET_TYPES: &[&str] = &[
    "BIGINT",
    "CURRENCY",
    "ACCOUNT_CURRENCY",
    "PHONE",
    "PHONE_EXTENSION",
    "PHONE_TYPE",
    "PHONE_COUNTRY",
    "PHONE_CALLING_CODE",
    "IBAN",
    "IBAN_COUNTRY",
    "IBAN_BBAN",
    "IBAN_BANK_IDENTIFIER",
    "IBAN_BRANCH_IDENTIFIER",
    "CREDIT_CARD",
    "DATE",
    "TIME",
    "INSTANT",
    "USER_DATETIME",
    "RAW_DATETIME",
    "DURATION",
    "PERIOD",
    "TIMESTAMPTZ",
    "TIMESTAMP",
];
const PROHIBITED_REFERENCE_TYPES: &[&str] = &["BIGINT"];
const MATH_PROHIBITED_TYPES: &[&str] = &[
    "BIGINT",
    "TEXT",
    "PHONE",
    "PHONE_EXTENSION",
    "PHONE_TYPE",
    "PHONE_COUNTRY",
    "PHONE_CALLING_CODE",
    "IBAN",
    "IBAN_COUNTRY",
    "IBAN_BBAN",
    "IBAN_BANK_IDENTIFIER",
    "IBAN_BRANCH_IDENTIFIER",
    "CREDIT_CARD",
    "BOOLEAN",
    "DATE",
    "TIME",
    "INSTANT",
    "USER_DATETIME",
    "RAW_DATETIME",
    "DURATION",
    "PERIOD",
    "TIMESTAMPTZ",
    "TIMESTAMP",
];

pub(crate) trait ScriptFieldTypePolicy {
    fn prohibits_script_reference(&self) -> bool;
    fn prohibits_script_target(&self) -> bool;
    fn prohibits_script_math(&self) -> bool;
}

impl ScriptFieldTypePolicy for FieldType {
    fn prohibits_script_reference(&self) -> bool {
        matches!(self, FieldType::BigInt)
    }

    fn prohibits_script_target(&self) -> bool {
        matches!(
            self,
            FieldType::BigInt
                | FieldType::Phone
                | FieldType::PhoneExtension
                | FieldType::PhoneType
                | FieldType::PhoneCountry
                | FieldType::PhoneCallingCode
                | FieldType::Iban
                | FieldType::IbanCountry
                | FieldType::IbanBban
                | FieldType::IbanBankIdentifier
                | FieldType::IbanBranchIdentifier
                | FieldType::CreditCard
                | FieldType::Date
                | FieldType::Time(_)
                | FieldType::Instant(_)
                | FieldType::RawDateTime(_)
                | FieldType::Duration(_)
                | FieldType::Period
                | FieldType::Currency
                | FieldType::Accounting(common::field_type::AccountingField::AccountCurrency)
        )
    }

    fn prohibits_script_math(&self) -> bool {
        self.prohibits_script_target() || matches!(self, FieldType::Text | FieldType::Boolean)
    }
}

pub(crate) fn read_columns(value: Value) -> Result<Vec<ColumnDeclaration>, Status> {
    serde_json::from_value::<Vec<common::proto::kompress::table_definition::ColumnDefinition>>(value)
        .map_err(crate::error::internal)?
        .into_iter()
        .map(crate::table_definition::models::ColumnDeclaration::from_request)
        .collect()
}

/// The decimal functions in the groups `select` turns on, as steel-decimal
/// registers them. `decimal` and `decimal?`, which every group set
/// registers, are left out.
fn decimal_functions(
    select: fn(FunctionRegistryBuilder) -> FunctionRegistryBuilder,
) -> Vec<&'static str> {
    let none = || {
        FunctionRegistryBuilder::new()
            .basic_arithmetic(false)
            .precision_control(false)
            .advanced_math(false)
            .trigonometric(false)
            .comparison(false)
            .utility(false)
            .constants(false)
            .financial(false)
    };
    let conversion = none().function_names();
    select(none())
        .function_names()
        .into_iter()
        .filter(|name| !conversion.contains(name))
        .collect()
}

/// The decimal functions, the only arithmetic a script has: Steel's own
/// `+`, `>` and the like are not callable.
static MATH_OPERATIONS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    decimal_functions(|functions| {
        functions
            .basic_arithmetic(true)
            .advanced_math(true)
            .trigonometric(true)
            .comparison(true)
            .utility(true)
            .financial(true)
    })
});

/// The decimal functions answering yes or no.
static DECIMAL_COMPARISONS: LazyLock<Vec<&'static str>> =
    LazyLock::new(|| decimal_functions(|functions| functions.comparison(true)));

/// The decimal functions taking nothing and giving a fixed decimal.
static DECIMAL_CONSTANTS: LazyLock<Vec<&'static str>> =
    LazyLock::new(|| decimal_functions(|functions| functions.constants(true)));

/// Checks a script is a non-empty S-expression before anything tries to read
/// it. Whether the parentheses actually balance is Steel's parser's business.
pub(crate) fn validate_script_basic_syntax(script: &str) -> Result<(), Status> {
    let trimmed = script.trim();

    if trimmed.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-1a81b9827071",
        ));
    }

    if !trimmed.starts_with('(') {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-fa6f5bf40efd",
        ));
    }

    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum MathColumnRef {
    Own(String),
    Link(String, String),
}

/// The column references a script reads from inside an arithmetic expression,
/// which are the ones whose type has to allow arithmetic.
///
/// Walked over Steel's own syntax tree: a comment or a quoted string that
/// spells out a call is not a call, and never becomes a reference.
fn collect_math_column_references(
    expression: &ExprKind,
    in_math: bool,
    found: &mut Vec<MathColumnRef>,
) -> Result<(), String> {
    match expression {
        ExprKind::Atom(_) => Ok(()),
        ExprKind::List(list) => {
            let function = list
                .first_ident()
                .map(|identifier| identifier.resolve().to_string());
            let is_math = function
                .as_deref()
                .is_some_and(|function| MATH_OPERATIONS.contains(&function));

            if in_math && function.as_deref() == Some("steel_get_column") {
                match list.args.len() {
                    2 => {
                        if let Some(column) = list.args.get(1).and_then(ExprKind::to_string_literal)
                        {
                            found.push(MathColumnRef::Own(column));
                        }
                    }
                    3 => {
                        if let (Some(link), Some(column)) = (
                            list.args.get(1).and_then(ExprKind::to_string_literal),
                            list.args.get(2).and_then(ExprKind::to_string_literal),
                        ) {
                            found.push(MathColumnRef::Link(link, column));
                        }
                    }
                    _ => {}
                }
            }

            for argument in list.args.iter().skip(1) {
                collect_math_column_references(argument, in_math || is_math, found)?;
            }
            Ok(())
        }
        // Neither a branch nor a block is arithmetic, so whatever context they
        // sit in carries through to what they hold.
        ExprKind::If(node) => {
            for part in [&node.test_expr, &node.then_expr, &node.else_expr] {
                collect_math_column_references(part, in_math, found)?;
            }
            Ok(())
        }
        ExprKind::Begin(node) => {
            for part in &node.exprs {
                collect_math_column_references(part, in_math, found)?;
            }
            Ok(())
        }
        ExprKind::Let(node) => {
            for (binding, value) in &node.bindings {
                collect_math_column_references(binding, in_math, found)?;
                collect_math_column_references(value, in_math, found)?;
            }
            collect_math_column_references(&node.body_expr, in_math, found)
        }
        ExprKind::LambdaFunction(node) => {
            collect_math_column_references(&node.body, in_math, found)
        }
        ExprKind::Vector(node) => {
            for part in &node.args {
                collect_math_column_references(part, in_math, found)?;
            }
            Ok(())
        }
        // Quoted text is data whatever it spells.
        ExprKind::Quote(_) => Ok(()),
        // SAFETY: every remaining Steel form is rejected earlier by
        // `validate_script_before_storage`. If the whitelist ever permits one
        // of those forms, its executable children must be walked here too.
        _ => Ok(()),
    }
}

fn math_column_references(expressions: &[ExprKind]) -> Result<Vec<MathColumnRef>, String> {
    let mut found = Vec::new();
    for expression in expressions {
        collect_math_column_references(expression, false, &mut found)?;
    }
    Ok(found)
}

pub(crate) async fn physical_validation_columns(
    connection: &mut PgConnection,
    table_id: i64,
    columns: Value,
) -> Result<Vec<ColumnDeclaration>, Status> {
    let mappings = sqlx::query!(
        "SELECT display_name, physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        table_id,
    ).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    for row in mappings {
        names.insert(&row.display_name, &row.physical_name)?;
    }
    let mut columns: Vec<ColumnDeclaration> =
        read_columns(columns)?;
    for column in &mut columns {
        column.name = names.physical(&column.name)?.to_owned();
    }
    Ok(columns)
}

pub(crate) fn validate_no_target_column_self_reference(
    dependencies: &[Dependency],
    resolver: &LinkResolver,
    target_column: &str,
) -> Result<(), Status> {
    for dependency in dependencies {
        let DependencyType::ColumnAccess {
            column,
            origin: ColumnAccessOrigin::OwnRow | ColumnAccessOrigin::Presence,
        } = &dependency.dependency_type
        else {
            continue;
        };
        if column == target_column {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-e24bd9257cd1",
                &[
                    ("v0", format!("{}", target_column)),
                    ("v1", format!("{}", resolver.source_table())),
                ],
            ));
        }
    }

    Ok(())
}

/// Validate that mathematical operations don't use TEXT or BOOLEAN columns
pub(crate) async fn validate_math_operations_column_types(
    connection: &mut PgConnection,
    schema_id: i64,
    resolver: &LinkResolver,
    expressions: &[ExprKind],
) -> Result<(), Status> {
    let column_refs = math_column_references(expressions).map_err(|e| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4522195289f1",
            &[("detail0", format!("{}", e))],
        )
    })?;
    // Columns live on the table a name resolves to, never on the name as
    // written: an alias such as `odberatel` is not the name of any table.
    let column_refs = column_refs
        .into_iter()
        .map(|reference| match reference {
            MathColumnRef::Own(column) => (resolver.source_table().to_string(), column),
            MathColumnRef::Link(name, column) => (resolved_table_name(resolver, &name), column),
        })
        .collect::<Vec<_>>();

    if column_refs.is_empty() {
        return Ok(()); // No column references in math operations
    }

    // Get all unique table names referenced in math operations
    let table_names = column_refs
        .iter()
        .map(|(table, _)| common::alias::canonical_table_name(table))
        .collect::<HashSet<_>>();

    // Fetch table definitions for all referenced tables
    let table_names = table_names.into_iter().collect::<Vec<_>>();
    let table_definitions = sqlx::query!(
        r#"SELECT id, table_name, columns FROM table_definitions
           WHERE schema_id = $1 AND deleted = FALSE AND canonical_table_name = ANY($2)"#,
        schema_id,
        table_names.as_slice(),
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|e| crate::error::internal_with("Failed to fetch table definitions", e))?;

    // Build a map of table_name -> column_name -> column_type
    let mut table_column_types: HashMap<String, HashMap<String, FieldType>> = HashMap::new();

    for table_def in table_definitions {
        let columns = physical_validation_columns(
            &mut *connection, table_def.id, table_def.columns,
        )
        .await
        .map_err(|e| {
            if crate::tables_data::retry::is_passing_failure(&e) {
                return e;
            }
            crate::error::internal(crate::i18n::text_args(
                "server-detail-e8f7264dcd03",
                &[
                    ("v0", format!("{}", table_def.table_name)),
                    ("detail1", format!("{}", e)),
                ],
            ))
        })?;

        let mut column_types = HashMap::new();
        for col_def in columns {
            column_types.insert(col_def.name.clone(), col_def.field_type.clone());
        }
        table_column_types.insert(
            common::alias::canonical_table_name(&table_def.table_name),
            column_types,
        );
    }

    // Check each column reference in mathematical operations
    for (table_name, column_name) in column_refs {
        if let Some(table_columns) =
            table_column_types.get(&common::alias::canonical_table_name(&table_name))
        {
            if let Some(column_type) = table_columns.get(&column_name) {
                let field_type = column_type;

                // Check if this type is prohibited in math operations
                if field_type.prohibits_script_math() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-642549a3f733",
                        &[
                            ("v0", format!("{}", column_name)),
                            ("v1", format!("{}", column_type)),
                            ("v2", format!("{}", table_name)),
                            ("v3", format!("{}", MATH_PROHIBITED_TYPES.join(", "))),
                        ],
                    ));
                }
            } else {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-3c6c94f795e7",
                    &[
                        ("v0", format!("{}", column_name)),
                        ("v1", format!("{}", table_name)),
                    ],
                ));
            }
        } else {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-6284139cb278",
                &[("v0", format!("{}", table_name))],
            ));
        }
    }

    Ok(())
}

/// Validates the target column and ensures it is not a system column or prohibited type.
pub(crate) fn validate_target_column(
    table_name: &str,
    target: &str,
    table_columns: &[ColumnDeclaration],
) -> Result<FieldType, String> {
    if SYSTEM_COLUMNS.contains(&target) {
        return Err(crate::i18n::text_args(
            "server-template-59c0b0d9cc0f",
            &[("v0", format!("{}", target))],
        ));
    }

    let columns = table_columns;

    let column = columns.iter().find(|c| c.name == target).ok_or_else(|| {
        crate::i18n::text_args(
            "server-detail-d20a639e534a",
            &[
                ("v0", format!("{}", target)),
                ("v1", format!("{}", table_name)),
            ],
        )
    })?;
    let column_type = column.field_type.clone();
    if column_type == FieldType::EinvoiceStatus {
        return Err(crate::i18n::text("server-invoice-status-target"));
    }
    if is_ledger_backed(column) {
        return Err(crate::i18n::text_args(
            "server-template-bd40a155c449",
            &[("v0", format!("{}", target))],
        ));
    }

    // Check if the target column type is prohibited
    refuse_prohibited_target(target, &column_type)?;

    // Add helpful info for boolean columns
    if column_type == FieldType::Boolean {
        tracing::info!(
            "Target column '{}' is boolean type. Values will be converted to Steel format (#true/#false)",
            target
        );
    }

    Ok(column_type)
}

/// Refuses a script writing to a column it may not write to.
pub(crate) fn refuse_prohibited_target(target: &str, column_type: &FieldType) -> Result<(), String> {
    if is_prohibited_target_type(column_type) {
        return Err(crate::i18n::text_args(
            "server-template-dabf3ca2762c",
            &[
                ("v0", format!("{}", target)),
                ("v1", format!("{}", column_type)),
                ("v2", format!("{}", PROHIBITED_TARGET_TYPES.join(", "))),
            ],
        ));
    }
    Ok(())
}

/// Check if a data type is prohibited as a Steel script target
/// Note: BOOLEAN/BOOL is explicitly allowed and handled with special conversion
fn is_prohibited_target_type(data_type: &FieldType) -> bool {
    data_type.prohibits_script_target()
}

pub(crate) fn is_prohibited_reference_type(data_type: &FieldType) -> bool {
    data_type.prohibits_script_reference()
}

/// The table a name written in a script refers to.
///
/// An unresolvable name is handed back unchanged so the validator that owns the
/// clearer message -- "table does not exist", or the link resolution error
/// raised when dependencies are resolved -- is the one that reports it.
fn resolved_table_name(resolver: &LinkResolver, name_in_script: &str) -> String {
    resolver
        .resolve_stored(name_in_script)
        .map(|resolved| resolved.target_table)
        .unwrap_or_else(|_| name_in_script.to_string())
}

fn resolve_column_access(
    resolver: &LinkResolver,
    name_in_script: &str,
    origin: ColumnAccessOrigin,
) -> Result<crate::script_support::link_resolution::ResolvedLink, Status> {
    match origin {
        ColumnAccessOrigin::OwnRow | ColumnAccessOrigin::Presence => Ok(resolver.own_table()),
        ColumnAccessOrigin::Link => resolver
            .resolve_stored(name_in_script)
            .map_err(Status::from),
    }
}

/// Validate that script doesn't reference prohibited column types by checking actual DB schema
pub(crate) async fn validate_script_column_references(
    connection: &mut PgConnection,
    schema_id: i64,
    resolver: &LinkResolver,
    dependencies: &[Dependency],
) -> Result<(), Status> {
    let mut references = Vec::new();
    for dependency in dependencies {
        let DependencyType::ColumnAccess { column, origin } = &dependency.dependency_type else {
            continue;
        };
        let resolved = resolve_column_access(resolver, &dependency.name_in_script, *origin)?;
        references.push((resolved.target_table.clone(), column.clone()));
        if let Some(link) = resolved.link {
            crate::table_definition::operations::link_column_projection::reject_direct_ledger_input(
                connection, link.column_id, column,
            ).await?;
        }
    }

    if references.is_empty() {
        return Ok(()); // No column references to validate
    }

    // Get all unique table names referenced in the script
    let table_names: HashSet<String> = references.iter().map(|(table, _)| table.clone()).collect();

    // Fetch table definitions for all referenced tables
    for table_name in table_names {
        // Query the actual table definition from the database
        let table_def = sqlx::query!(
            r#"SELECT id, table_name, columns FROM table_definitions
               WHERE schema_id = $1 AND deleted = FALSE AND canonical_table_name = $2"#,
            schema_id,
            common::alias::canonical_table_name(&table_name),
        )
        .fetch_optional(&mut *connection)
        .await
        .map_err(|e| {
            crate::error::internal_with(
                format!("Failed to fetch table definition for '{}'", table_name),
                e,
            )
        })?;

        if let Some(table_def) = table_def {
            let columns =
                physical_validation_columns(&mut *connection, table_def.id, table_def.columns).await?;
            // Check each column reference for this table
            for (ref_table, ref_column) in &references {
                if common::alias::canonical_table_name(ref_table)
                    == common::alias::canonical_table_name(&table_name)
                {
                    // Validate this specific column reference
                    validate_referenced_column_type(&table_name, ref_column, &columns)?;
                }
            }
        } else {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f912feac72d6",
                &[("v0", format!("{}", table_name))],
            ));
        }
    }

    Ok(())
}

pub(crate) async fn validate_related_aggregates(
    connection: &mut PgConnection,
    schema_id: i64,
    dependencies: &[Dependency],
) -> Result<(), Status> {
    for dependency in dependencies {
        let DependencyType::RelatedAggregate {
            operation,
            column: Some(column),
            ..
        } = &dependency.dependency_type
        else {
            continue;
        };
        let table = &dependency.name_in_script;
        if !matches!(
            *operation,
            AggregateOperation::Sum
                | AggregateOperation::Min
                | AggregateOperation::Max
                | AggregateOperation::Count
                | AggregateOperation::CountDistinct
                | AggregateOperation::Any
                | AggregateOperation::All
        ) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-81cc0cd970c1",
                &[("v0", format!("{}", operation))],
            ));
        }

        let table_def = sqlx::query!(
            "SELECT id, columns FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE AND canonical_table_name = $2",
            schema_id,
            common::alias::canonical_table_name(table),
        )
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| crate::error::internal_with("Failed to load aggregate column", error))?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::InvalidArgument, "server-template-1a0df6ce9207", &[("v0", format!("{}", table))]))?;
        let columns = physical_validation_columns(&mut *connection, table_def.id, table_def.columns).await
        .map_err(|error| crate::error::internal_with("Invalid column metadata", error))?;
        let field_type = columns
            .iter()
            .find(|definition| definition.name == column.as_str())
            .map(|definition| &definition.field_type)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-28196db56695",
                    &[("v0", format!("{}", table)), ("v1", format!("{}", column))],
                )
            })?;

        if *field_type == FieldType::EinvoiceStatus {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-formula"));
        }
        if matches!(
            *operation,
            AggregateOperation::Sum | AggregateOperation::Min | AggregateOperation::Max
        ) && !matches!(field_type, FieldType::Int | FieldType::Money | FieldType::Numeric)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-91887bcf6080",
                &[
                    ("v0", format!("{}", operation)),
                    ("v1", format!("{}", field_type)),
                    ("v2", format!("{}", table)),
                    ("v3", format!("{}", column)),
                ],
            ));
        }
        if matches!(
            *operation,
            AggregateOperation::Any | AggregateOperation::All
        ) && *field_type != FieldType::Boolean
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-03609f36ea4b",
                &[
                    ("v0", format!("{}", operation)),
                    ("v1", format!("{}", field_type)),
                    ("v2", format!("{}", table)),
                    ("v3", format!("{}", column)),
                ],
            ));
        }
    }
    Ok(())
}

/// Validate that a referenced column doesn't have a prohibited type
fn validate_referenced_column_type(
    table_name: &str,
    column_name: &str,
    table_columns: &[ColumnDeclaration],
) -> Result<(), Status> {
    let columns = table_columns;

    if let Some(col_def) = columns.iter().find(|c| c.name == column_name) {
        if col_def.field_type == FieldType::EinvoiceStatus {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-formula"));
        }
        if is_prohibited_reference_type(&col_def.field_type) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-778e2516e63c",
                &[
                    ("v0", format!("{}", column_name)),
                    ("v1", format!("{}", table_name)),
                    ("v2", format!("{}", col_def.field_type)),
                    ("v3", format!("{}", PROHIBITED_REFERENCE_TYPES.join(", "))),
                ],
            ));
        }

        if col_def.field_type == FieldType::Boolean {
            tracing::info!(
                "Script references boolean column '{}' in table '{}'. Values will be converted to Steel format (#true/#false)",
                column_name,
                table_name
            );
        }
    } else {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3c6c94f795e7",
            &[
                ("v0", format!("{}", column_name)),
                ("v1", format!("{}", table_name)),
            ],
        ));
    }

    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScriptValueType {
    Money(Option<String>),
    /// A final conditional result. It cannot be used as an operand.
    OptionalMoney(Option<String>),
    Decimal,
    Boolean,
    Other,
    /// What only changes a setting and gives no value, like `set-precision`
    Nothing,
    Unknown,
}

fn is_generic_arithmetic(function: &str) -> bool {
    MATH_OPERATIONS.contains(&function)
}

#[derive(Default)]
struct ScriptColumnTypes {
    own: HashMap<String, ScriptValueType>,
    linked: HashMap<(String, String), ScriptValueType>,
    by_table: HashMap<(String, String), ScriptValueType>,
}

pub(crate) fn validate_event_condition<'a>(
    condition: &ExprKind,
    fields: impl Iterator<Item = (&'a str, &'a crate::catalog::shared::column_mapping::TableColumnMapping)>,
) -> Result<(), Status> {
    let mut columns = ScriptColumnTypes::default();
    for (name, field) in fields {
        let kind = if field.field_type.is_money() {
            ScriptValueType::Money(field.currency.clone())
        } else if field.field_type.is_numeric() {
            ScriptValueType::Decimal
        } else if field.field_type == FieldType::Boolean {
            ScriptValueType::Boolean
        } else {
            ScriptValueType::Other
        };
        columns.own.insert(name.to_owned(), kind);
    }
    let kind = operand_type(condition, &columns).map_err(Status::invalid_argument)?;
    check_result_type(&FieldType::Boolean, None, kind)
}

fn operand_type(
    expression: &ExprKind,
    columns: &ScriptColumnTypes,
) -> Result<ScriptValueType, String> {
    match infer_money_expression_type(expression, columns)? {
        ScriptValueType::OptionalMoney(_) => Err("An optional amount can only be the final formula result".into()),
        value => Ok(value),
    }
}

/// The type an expression produces, so that money never silently becomes a
/// plain number or lands in a column of another currency.
fn infer_money_expression_type(
    expression: &ExprKind,
    column_types: &ScriptColumnTypes,
) -> Result<ScriptValueType, String> {
    match expression {
        ExprKind::Atom(atom) => {
            if expression.to_string_literal().is_some() {
                return Ok(ScriptValueType::Other);
            }
            let text = atom.to_string();
            if matches!(text.as_str(), "#true" | "#t" | "#false" | "#f") {
                return Ok(ScriptValueType::Boolean);
            }
            if matches!(&atom.syn.ty, steel::parser::tokens::TokenType::Number(_)) {
                return Ok(ScriptValueType::Decimal);
            }
            Ok(ScriptValueType::Unknown)
        }
        ExprKind::If(node) => {
            operand_type(&node.test_expr, column_types)?;
            let yes = infer_money_expression_type(&node.then_expr, column_types)?;
            let no = infer_money_expression_type(&node.else_expr, column_types)?;
            if yes == no {
                return Ok(yes);
            }
            use ScriptValueType::{Money, OptionalMoney};
            let empty = |expr: &ExprKind| expr.atom_identifier().is_some_and(|id| id.resolve() == "void");
            match (yes, no) {
                (Money(currency) | OptionalMoney(currency), _) if empty(&node.else_expr) => Ok(OptionalMoney(currency)),
                (_, Money(currency) | OptionalMoney(currency)) if empty(&node.then_expr) => Ok(OptionalMoney(currency)),
                (Money(_), Money(None)) | (Money(None), Money(_)) => Ok(Money(None)),
                (OptionalMoney(a), Money(b) | OptionalMoney(b)) | (Money(a), OptionalMoney(b))
                    if a == b || a.is_none() || b.is_none() => Ok(OptionalMoney(a.or(b))),
                (Money(_) | OptionalMoney(_), _) | (_, Money(_) | OptionalMoney(_)) => {
                    Err("All branches returning money must return the same currency".to_string())
                }
                _ => Ok(ScriptValueType::Unknown),
            }
        }
        ExprKind::List(list) => infer_call_type(list, column_types),
        // Anything else is a form money may not be handed to. Its parts are
        // still inspected so a money value cannot be smuggled through one.
        other => {
            for part in child_expressions(other) {
                if matches!(
                    infer_money_expression_type(part, column_types)?,
                    ScriptValueType::Money(_) | ScriptValueType::OptionalMoney(_)
                ) {
                    return Err(
                        "Money may only be passed to an explicit money-* function".to_string()
                    );
                }
            }
            Ok(ScriptValueType::Unknown)
        }
    }
}
/// The parts of a form that are themselves expressions.
fn child_expressions(expression: &ExprKind) -> Vec<&ExprKind> {
    match expression {
        ExprKind::Begin(node) => node.exprs.iter().collect(),
        ExprKind::Let(node) => node
            .bindings
            .iter()
            .flat_map(|(binding, value)| [binding, value])
            .chain(std::iter::once(&node.body_expr))
            .collect(),
        ExprKind::LambdaFunction(node) => vec![&node.body],
        ExprKind::Vector(node) => node.args.iter().collect(),
        _ => Vec::new(),
    }
}

fn infer_call_type(
    list: &List,
    column_types: &ScriptColumnTypes,
) -> Result<ScriptValueType, String> {
    if list.args.is_empty() {
        return Ok(ScriptValueType::Other);
    }
    let Some(function) = list
        .first_ident()
        .map(|identifier| identifier.resolve().to_string())
    else {
        return Err("Money values may only be passed to direct function calls".to_string());
    };

    let literal = |index: usize| -> Result<String, String> {
        list.args
            .get(index)
            .and_then(ExprKind::to_string_literal)
            .ok_or_else(|| {
                crate::i18n::text_args(
                    "server-detail-3edb93968428",
                    &[
                        ("v0", format!("{}", function)),
                        ("v1", format!("{}", index)),
                    ],
                )
            })
    };

    if let DatabaseCallMatch::InvalidArity(error) =
        match_database_call(&function, list.args.len().saturating_sub(1))
    {
        return Err(error);
    }

    match function.as_str() {
        "changed?" | "changed-to?" => {
            let field = column_types.own.get(&literal(1)?)
                .ok_or_else(|| "Referenced column metadata is unavailable".to_string())?;
            if function == "changed-to?" {
                let expected = list.args.get(2).ok_or_else(|| "Expected a new value".to_string())?;
                let value = operand_type(expected, column_types)?;
                use ScriptValueType::{Money, Unknown};
                if &value != field && !matches!((field, value),
                    (Money(None), Money(_)) | (Money(_), Money(None)) | (_, Unknown))
                {
                    return Err("The new value must match the column type and currency".to_string());
                }
            }
            return Ok(ScriptValueType::Boolean);
        }
        "steel_get_column" if list.args.len() == 2 => {
            return column_types
                .own
                .get(&literal(1)?)
                .cloned()
                .ok_or_else(|| "Referenced column metadata is unavailable".to_string());
        }
        "steel_get_column" => {
            return column_types
                .linked
                .get(&(literal(1)?, literal(2)?))
                .cloned()
                .ok_or_else(|| "Referenced column metadata is unavailable".to_string());
        }
        "steel_related_aggregate" => {
            let operation = literal(1)?
                .parse::<AggregateOperation>()
                .map_err(|error| error.to_string())?;
            if matches!(
                operation,
                AggregateOperation::Count | AggregateOperation::CountDistinct
            ) {
                return Ok(ScriptValueType::Decimal);
            }
            if matches!(operation, AggregateOperation::Any | AggregateOperation::All) {
                return Ok(ScriptValueType::Boolean);
            }
            return column_types
                .by_table
                .get(&(literal(2)?, literal(3)?))
                .cloned()
                .ok_or_else(|| "Aggregate column metadata is unavailable".to_string());
        }
        "steel_related_count_rows" => return Ok(ScriptValueType::Decimal),
        "steel_related_exists" => return Ok(ScriptValueType::Boolean),
        "quantity-add" | "quantity-subtract" => {
            return operand_type(&list.args[3], column_types);
        }
        "boolean-contribute" => return Ok(ScriptValueType::Boolean),
        "enum-push" => return Ok(ScriptValueType::Other),
        _ => {}
    }

    let argument_types = list.args[1..]
        .iter()
        .map(|argument| operand_type(argument, column_types))
        .collect::<Result<Vec<_>, _>>()?;

    let require_money = |index: usize| -> Result<Option<String>, String> {
        match argument_types.get(index) {
            Some(ScriptValueType::Money(currency)) => Ok(currency.clone()),
            _ => Err(crate::i18n::text_args(
                "server-template-6b34ff925249",
                &[
                    ("v0", format!("{}", function)),
                    ("v1", format!("{}", index + 1)),
                ],
            )),
        }
    };
    let require_same_money = || -> Result<Option<String>, String> {
        let left = require_money(0)?;
        let right = require_money(1)?;
        if let (Some(left), Some(right)) = (&left, &right) {
            if left != right {
                return Err(crate::i18n::text_args(
                    "server-template-2bf7b52e9f4d",
                    &[
                        ("v0", format!("{}", function)),
                        ("v1", format!("{}", left)),
                        ("v2", format!("{}", right)),
                    ],
                ));
            }
        }
        Ok(left.or(right))
    };

    match function.as_str() {
        "decimal" => {
            let value = literal(1)?;
            steel_decimal::ScriptDecimal::parse(&value).map_err(|error| error.to_string())?;
            Ok(ScriptValueType::Decimal)
        }
        function if DECIMAL_CONSTANTS.contains(&function) => Ok(ScriptValueType::Decimal),
        "decimal?" | "money?" => Ok(ScriptValueType::Boolean),
        // The precision setting: setting or clearing it gives no value, and
        // reading it gives its places, or #f when it is not set.
        "set-precision" | "clear-precision" => Ok(ScriptValueType::Nothing),
        "get-precision" => Ok(ScriptValueType::Unknown),
        "money-new" => {
            if list.args.len() != 3 {
                return Err("money-new requires a currency and decimal amount".to_string());
            }
            let currency = literal(1)?;
            require_iso_currency_code(&currency)?;
            if !matches!(argument_types.get(1), Some(ScriptValueType::Decimal | ScriptValueType::Unknown)) {
                return Err("money-new amount must be a non-money decimal".to_string());
            }
            Ok(ScriptValueType::Money(Some(currency)))
        }
        "money-add" | "money-sub" => Ok(ScriptValueType::Money(require_same_money()?)),
        "money-mul" | "money-div" => {
            let currency = require_money(0)?;
            if !matches!(argument_types.get(1), Some(ScriptValueType::Decimal | ScriptValueType::Unknown)) {
                return Err(crate::i18n::text_args(
                    "server-template-fbb069d30e3b",
                    &[("v0", format!("{}", function))],
                ));
            }
            Ok(ScriptValueType::Money(currency))
        }
        "money-abs" => Ok(ScriptValueType::Money(require_money(0)?)),
        "money-amount" => {
            if list.args.len() != 3 {
                return Err("money-amount requires a money value and expected currency".to_string());
            }
            let actual_currency = require_money(0)?;
            let expected_currency = literal(2)?;
            require_iso_currency_code(&expected_currency)?;
            if actual_currency
                .as_ref()
                .is_some_and(|actual| actual != &expected_currency)
            {
                return Err(crate::i18n::text_args(
                    "server-template-d52e36b77f02",
                    &[
                        ("v0", format!("{}", expected_currency)),
                        ("v1", format!("{}", actual_currency.unwrap_or_default())),
                    ],
                ));
            }
            Ok(ScriptValueType::Decimal)
        }
        "money-eq" | "money-gt" | "money-gte" | "money-lt" | "money-lte" => {
            require_same_money()?;
            Ok(ScriptValueType::Boolean)
        }
        function if is_generic_arithmetic(function) => {
            if argument_types
                .iter()
                .any(|value| matches!(value, ScriptValueType::Money(_)))
            {
                return Err(crate::i18n::text_args(
                    "server-template-a2cec5a9025d",
                    &[("v0", format!("{}", function))],
                ));
            }
            if let Some(position) = argument_types.iter().position(|value| matches!(value, ScriptValueType::Other | ScriptValueType::Nothing | ScriptValueType::Boolean)) {
                return Err(format!("{function} requires decimal arguments; argument {} is not a decimal", position + 1));
            }
            if DECIMAL_COMPARISONS.contains(&function) {
                Ok(ScriptValueType::Boolean)
            } else {
                Ok(ScriptValueType::Decimal)
            }
        }
        _ => {
            if argument_types
                .iter()
                .any(|value| matches!(value, ScriptValueType::Money(_)))
            {
                Err(crate::i18n::text_args(
                    "server-template-4238da122cf5",
                    &[("v0", format!("{}", function))],
                ))
            } else {
                Ok(ScriptValueType::Unknown)
            }
        }
    }
}

pub(crate) async fn validate_ledger_effect_targets(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    resolver: &LinkResolver,
    dependencies: &[Dependency],
) -> Result<(), Status> {
    for dependency in dependencies {
        let DependencyType::LedgerEffect {
            operation,
            column: target_column,
        } = &dependency.dependency_type
        else {
            continue;
        };
        let name_in_script = &dependency.name_in_script;
        // A ledger effect always crosses a link: it projects onto another
        // table's row, so the name has to resolve to one.
        let resolved = resolver
            .resolve_stored(name_in_script)
            .map_err(Status::from)?;
        if resolved.link.is_none() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-3526bc4e64a4",
                &[("v0", format!("{}", name_in_script))],
            ));
        }
        let target_table = resolved.target_table;
        let columns = crate::catalog::repo::tables::columns_by_id(&mut **tx, resolved.target_table_id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(|error| {
                crate::error::internal_with("Failed to validate ledger effect target", error)
            })?;
        let columns = physical_validation_columns(
            &mut **tx, resolved.target_table_id, columns,
        )
        .await
        .map_err(|error| {
            crate::error::internal_with("Failed to parse ledger effect target metadata", error)
        })?;
        let column = columns
            .iter()
            .find(|column| column.name == target_column.as_str())
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b08f7033e7c7",
                    &[
                        ("v0", format!("{}", target_table)),
                        ("v1", format!("{}", target_column)),
                    ],
                )
            })?;
        let valid_target = match operation {
            LedgerEffectOperation::Boolean => {
                has_boolean_ledger(column)
                    && !column.quantity_ledger
                    && column.field_type == FieldType::Boolean
            }
            LedgerEffectOperation::Enum => column.field_type.enum_ledger_options().is_some(),
            LedgerEffectOperation::Add | LedgerEffectOperation::Subtract => {
                column.quantity_ledger && !has_boolean_ledger(column)
            }
        };
        if !valid_target {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-91965e146ec1",
                &[
                    (
                        "v0",
                        format!(
                            "{}",
                            match operation {
                                LedgerEffectOperation::Boolean => "Boolean ledger",
                                LedgerEffectOperation::Enum => "Enum ledger",
                                LedgerEffectOperation::Add | LedgerEffectOperation::Subtract => {
                                    "Quantity ledger"
                                }
                            }
                        ),
                    ),
                    ("v1", format!("{}", target_table)),
                    ("v2", format!("{}", target_column)),
                ],
            ));
        }
    }
    Ok(())
}

pub(crate) async fn validate_money_expression(
    connection: &mut PgConnection,
    schema_id: i64,
    resolver: &LinkResolver,
    expressions: &[ExprKind],
    target_type: &FieldType,
    target_currency: Option<&str>,
) -> Result<(), Status> {
    let table_rows = sqlx::query!(
        "SELECT id, table_name, columns FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE",
        schema_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| crate::error::internal_with("Failed to load money metadata", error))?;
    let mut column_types = ScriptColumnTypes::default();
    for row in table_rows {
        let table: String = row.table_name;
        let columns: Value = row.columns;
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut *connection,
            row.id,
            &[],
        ).await.map_err(crate::error::internal)?;
        for column in physical_validation_columns(
            &mut *connection,
            row.id,
            columns,
        )
        .await
        .map_err(|error| crate::error::internal_with("Invalid column metadata", error))?
        {
            let value_type = if mappings.iter().any(|mapping| mapping.physical_name == column.name
                && mapping.row_currency.is_row_money()) {
                ScriptValueType::Money(None)
            } else if column.field_type.is_money() {
                ScriptValueType::Money(Some(
                    (!column.currency.is_empty())
                        .then_some(column.currency.clone())
                        .ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-template-b85e3d81cda2",
                                &[
                                    ("v0", format!("{}", table)),
                                    ("v1", format!("{}", column.name)),
                                ],
                            )
                        })?,
                ))
            } else if column.field_type.is_numeric() {
                ScriptValueType::Decimal
            } else if column.field_type == FieldType::Boolean {
                ScriptValueType::Boolean
            } else {
                ScriptValueType::Other
            };
            if table == resolver.source_table() {
                column_types.own.insert(column.name.clone(), value_type.clone());
            }
            column_types.by_table.insert((table.clone(), column.name), value_type);
        }
    }
    // Stored link names carry the column types of their target table, kept
    // separate from own-row columns so a link never shadows the table itself.
    for (physical_link, target_table) in resolver.physical_links() {
        let aliased = column_types
            .by_table
            .iter()
            .filter(|((table, _), _)| table == target_table)
            .map(|((_, column), value_type)| {
                ((physical_link.to_string(), column.clone()), value_type.clone())
            })
            .collect::<Vec<_>>();
        column_types.linked.extend(aliased);
    }

    let result_type = expressions
        .last()
        .map(|expression| infer_money_expression_type(expression, &column_types))
        .transpose()
        .map_err(Status::invalid_argument)?
        .unwrap_or(ScriptValueType::Unknown);

    check_result_type(target_type, target_currency, result_type)
}

/// Whether a script's result fits its target column. A result whose type
/// cannot be told from the script is left to the row write.
fn check_result_type(
    target_type: &FieldType,
    target_currency: Option<&str>,
    result_type: ScriptValueType,
) -> Result<(), Status> {
    let result_type = match result_type {
        ScriptValueType::OptionalMoney(currency) => ScriptValueType::Money(currency),
        other => other,
    };
    if result_type == ScriptValueType::Nothing {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-script-no-value",
        ));
    }
    if target_type.is_money() {
        match (target_currency, result_type) {
            (None, ScriptValueType::Money(_)) | (_, ScriptValueType::Money(None)) => Ok(()),
            (Some(expected), ScriptValueType::Money(Some(currency))) if currency == expected => Ok(()),
            (Some(expected_currency), ScriptValueType::Money(Some(currency))) => Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c27753e8cc8e",
                &[
                    ("v0", format!("{}", expected_currency)),
                    ("v1", format!("{}", currency)),
                ],
            )),
            _ => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-690affce408e",
            )),
        }
    } else if matches!(result_type, ScriptValueType::Money(_)) {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-58b70d15fc48",
        ))
    } else if target_type.is_numeric()
        && matches!(result_type, ScriptValueType::Boolean | ScriptValueType::Other)
    {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-script-number-target",
        ))
    } else if *target_type == FieldType::Boolean
        && matches!(result_type, ScriptValueType::Decimal | ScriptValueType::Other)
    {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-script-boolean-target",
        ))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::script_support::link_resolution::LinkResolver;
    use crate::table_script::dependencies::{Dependency, DependencyAnalyzer};
    use steel::parser::parser::Parser as SteelParser;

    fn dependencies(script: &str) -> Vec<Dependency> {
        DependencyAnalyzer::new(1)
            .analyze_script_dependencies(script)
            .expect("the test script should parse")
    }

    fn own_types(own: HashMap<String, ScriptValueType>) -> ScriptColumnTypes {
        ScriptColumnTypes {
            own,
            linked: HashMap::new(),
            by_table: HashMap::new(),
        }
    }

    #[test]
    fn rejects_explicit_self_reference_via_steel_get_column() {
        let dependencies = dependencies(
            r#"(decimal-add (steel_get_column "amount") (steel_get_column "total"))"#,
        );
        let result = validate_no_target_column_self_reference(
            &dependencies,
            &LinkResolver::from_links("orders", &[]),
            "total",
        );

        assert!(result.is_err());
        assert!(result.unwrap_err().message().contains("Self-reference"));
    }

    #[test]
    fn allows_same_table_reference_to_other_columns() {
        let dependencies = dependencies(
            r#"(decimal-add (steel_get_column "amount") (steel_get_column "tax"))"#,
        );
        let result = validate_no_target_column_self_reference(
            &dependencies,
            &LinkResolver::from_links("orders", &[]),
            "total",
        );

        assert!(result.is_ok());
    }

    #[test]
    fn rejects_self_reference_via_one_arg_steel_get_column_even_when_link_shadows_table() {
        let dependencies = dependencies(r#"(steel_get_column "total")"#);
        let result = validate_no_target_column_self_reference(
            &dependencies,
            &LinkResolver::from_links("orders", &[("orders", "archived_orders", 2)]),
            "total",
        );

        assert!(result.is_err());
        assert!(result.unwrap_err().message().contains("Self-reference"));
    }

    /// A link may be aliased with the name of the table that declares it. When
    /// accessed as a 2-arg link read, reading the target's column of the same
    /// name is not a self-reference.
    #[test]
    fn an_alias_spelled_like_the_table_is_not_a_self_reference() {
        let dependencies = dependencies(r#"(steel_get_column "1" "total")"#);
        let result = validate_no_target_column_self_reference(
            &dependencies,
            &LinkResolver::from_links("orders", &[("orders", "archived_orders", 2)]),
            "total",
        );

        assert!(result.is_ok());
    }

    #[test]
    fn target_column_uses_its_table_definition_type() {
        let columns = serde_json::json!([{
            "name": "total",
            "field_type": "numeric",
            "rounding": 0,
            "quantity_ledger": false
        }]);

        let columns = read_columns(columns).unwrap();
        let column_type = validate_target_column("invoice", "total", &columns).unwrap();

        assert_eq!(column_type, FieldType::Numeric);
    }

    #[test]
    fn temporal_columns_can_be_referenced_but_not_targeted() {
        for field_type in [
            FieldType::Instant(common::field_type::FieldPrecision::ZERO),
            FieldType::Instant(common::field_type::FieldPrecision::new(6).unwrap()),
            FieldType::RawDateTime(common::field_type::FieldPrecision::new(3).unwrap()),
            FieldType::Date,
            FieldType::Time(common::field_type::FieldPrecision::new(6).unwrap()),
            FieldType::Duration(common::field_type::FieldPrecision::new(6).unwrap()),
            FieldType::Period,
            FieldType::Currency,
            FieldType::Accounting(common::field_type::AccountingField::AccountCurrency),
        ] {
            assert!(!is_prohibited_reference_type(&field_type));
            assert!(is_prohibited_target_type(&field_type));
        }
    }

    #[test]
    fn money_type_inference_accepts_scalar_math_before_money_mul() {
        let expressions =
            SteelParser::parse(r#"(money-mul (steel_get_column "price") (decimal-add 1 (decimal "1.5")))"#)
                .unwrap();
        let columns = own_types(HashMap::from([(
            "price".to_string(),
            ScriptValueType::Money(Some("EUR".to_string())),
        )]));

        assert_eq!(
            infer_money_expression_type(&expressions[0], &columns).unwrap(),
            ScriptValueType::Money(Some("EUR".to_string()))
        );
    }

    #[test]
    fn money_type_inference_rejects_generic_decimal_arithmetic() {
        let expressions =
            SteelParser::parse(r#"(decimal-add (steel_get_column "price") 1)"#)
                .unwrap();
        let columns = own_types(HashMap::from([(
            "price".to_string(),
            ScriptValueType::Money(Some("EUR".to_string())),
        )]));

        let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
        assert!(error.contains("explicit money-*"));
    }

    #[test]
    fn money_type_inference_allows_decimal_arithmetic_after_amount_extraction() {
        let expressions = SteelParser::parse(
            r#"(decimal-add (money-amount (steel_get_column "price") "EUR") 1)"#,
        )
        .unwrap();
        let columns = own_types(HashMap::from([(
            "price".to_string(),
            ScriptValueType::Money(Some("EUR".to_string())),
        )]));

        assert_eq!(
            infer_money_expression_type(&expressions[0], &columns).unwrap(),
            ScriptValueType::Decimal
        );
    }

    #[test]
    fn money_type_inference_rejects_amount_currency_mismatch() {
        let expressions =
            SteelParser::parse(r#"(money-amount (steel_get_column "price") "USD")"#)
                .unwrap();
        let columns = own_types(HashMap::from([(
            "price".to_string(),
            ScriptValueType::Money(Some("EUR".to_string())),
        )]));

        let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
        assert!(error.contains("expected USD, got EUR"));
    }

    #[test]
    fn money_type_inference_rejects_non_canonical_currency_literals() {
        let columns = own_types(HashMap::from([(
            "price".to_string(),
            ScriptValueType::Money(Some("EUR".to_string())),
        )]));

        for script in [
            r#"(money-new "eur" 10)"#,
            r#"(money-amount (steel_get_column "price") "eur")"#,
        ] {
            let expressions = SteelParser::parse(script).unwrap();
            let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
            assert_eq!(error, "Unknown ISO-4217 currency: eur");
        }
    }

    /// Arithmetic type checking reads the same syntax tree everything else
    /// does, so a comment or a quoted string spelling out a call is not one.
    #[test]
    fn only_real_calls_inside_arithmetic_are_type_checked() {
        let written = r#"; (steel_get_column "duch" "nic")
(if #true
    (decimal-mul (steel_get_column "amount") (steel_get_column "odberatel" "zlava"))
    "(steel_get_column \"tiez\" \"nie\")")"#;

        let references =
            math_column_references(&SteelParser::parse(written).expect("the script parses"))
                .expect("the tree is readable");

        assert_eq!(
            references,
            vec![
                MathColumnRef::Own("amount".to_string()),
                MathColumnRef::Link("odberatel".to_string(), "zlava".to_string()),
            ],
            "only the real calls may be found, preserving their origin and arguments"
        );
    }
    #[test]
    fn transfer_money_type_inference_keeps_dynamic_currency_tagged() {
        let columns = own_types(HashMap::from([(
            "13".to_string(),
            ScriptValueType::Money(None),
        )]));
        let safe =
            SteelParser::parse(r#"(money-mul (steel_get_column "13") 2)"#).unwrap();
        assert_eq!(
            infer_money_expression_type(&safe[0], &columns).unwrap(),
            ScriptValueType::Money(None)
        );
        let unsafe_math =
            SteelParser::parse(r#"(decimal-add (steel_get_column "13") 2)"#).unwrap();
        assert!(infer_money_expression_type(&unsafe_math[0], &columns).is_err());
    }

    fn result_type(script: &str, columns: &ScriptColumnTypes) -> ScriptValueType {
        let expressions = SteelParser::parse(script).unwrap();
        infer_money_expression_type(&expressions[0], columns).unwrap()
    }

    #[test]
    fn only_a_final_money_result_can_have_an_empty_branch() {
        let columns = own_types(HashMap::from([
            ("total".into(), ScriptValueType::Money(Some("EUR".into()))),
            ("other".into(), ScriptValueType::Money(Some("USD".into()))),
        ]));
        let infer = |script: &str| infer_money_expression_type(&SteelParser::parse(script).unwrap()[0], &columns);
        let optional = r#"(if a (steel_get_column "total") void)"#;
        let result = infer(&format!(r#"(if b void {optional})"#)).unwrap();
        assert_eq!(result, ScriptValueType::OptionalMoney(Some("EUR".into())));
        assert!(check_result_type(&FieldType::Money, Some("EUR"), result.clone()).is_ok());
        assert!(check_result_type(&FieldType::Money, Some("USD"), result).is_err());
        assert!(infer(&format!(r#"(if b {optional} (steel_get_column "other"))"#)).is_err());
        assert!(infer(&format!(r#"(money-add {optional} (steel_get_column "total"))"#)).is_err());
        assert!(infer(&format!("(+ {optional} 1)")).is_err());
        assert!(infer(r#"(if a (steel_get_column "total") (void))"#).is_err());
    }

    #[test]
    fn numeric_columns_take_part_in_ordinary_arithmetic() {
        let columns = own_types(HashMap::from([(
            "price".to_string(),
            ScriptValueType::Decimal,
        )]));

        let doubled = result_type(r#"(decimal-mul (steel_get_column "price") 2)"#, &columns);
        assert_eq!(doubled, ScriptValueType::Decimal);
        assert!(check_result_type(&FieldType::Numeric, None, doubled).is_ok());
    }

    #[test]
    fn own_and_linked_money_types_stay_separate_during_type_inference() {
        let columns = ScriptColumnTypes {
            own: HashMap::from([("1".to_string(), ScriptValueType::Money(Some("EUR".to_string())))]),
            linked: HashMap::from([(
                ("1".to_string(), "1".to_string()),
                ScriptValueType::Decimal,
            )]),
            by_table: HashMap::new(),
        };
        let multiplied = result_type(
            r#"(money-mul (steel_get_column "1") (steel_get_column "1" "1"))"#,
            &columns,
        );
        assert_eq!(multiplied, ScriptValueType::Money(Some("EUR".to_string())));
    }

    #[test]
    fn number_targets_accept_plain_arithmetic() {
        let sum = result_type("(decimal-add 1 2)", &ScriptColumnTypes::default());
        assert!(check_result_type(&FieldType::Numeric, None, sum.clone()).is_ok());
        assert!(check_result_type(&FieldType::Int, None, sum).is_ok());
    }

    #[test]
    fn only_decimal_format_of_the_precision_functions_gives_a_decimal() {
        let none = ScriptColumnTypes::default();
        assert_eq!(result_type("(set-precision 2)", &none), ScriptValueType::Nothing);
        assert_eq!(result_type("(clear-precision)", &none), ScriptValueType::Nothing);
        for target in [FieldType::Text, FieldType::Numeric, FieldType::Boolean] {
            assert!(check_result_type(&target, None, result_type("(set-precision 2)", &none)).is_err());
        }
        assert_eq!(
            result_type("(begin (set-precision 2) (decimal-div 10 3))", &none),
            ScriptValueType::Unknown
        );
        assert_eq!(result_type("(get-precision)", &none), ScriptValueType::Unknown);
        assert!(check_result_type(&FieldType::Boolean, None, result_type("(get-precision)", &none)).is_ok());
        assert_eq!(
            result_type(r#"(decimal-format (decimal "1.234") 2)"#, &none),
            ScriptValueType::Decimal
        );
    }

    #[test]
    fn arithmetic_names_the_argument_that_is_not_a_decimal() {
        let none = ScriptColumnTypes::default();
        let error = |script: &str| {
            infer_money_expression_type(&SteelParser::parse(script).unwrap()[0], &none).unwrap_err()
        };
        assert_eq!(
            error("(decimal-add 1 (set-precision 2))"),
            "decimal-add requires decimal arguments; argument 2 is not a decimal"
        );
        assert_eq!(
            error(r#"(decimal-mul "1.5" 2)"#),
            "decimal-mul requires decimal arguments; argument 1 is not a decimal"
        );
    }

    #[test]
    fn money_targets_check_the_currency() {
        let usd = ScriptValueType::Money(Some("USD".to_string()));
        assert!(check_result_type(&FieldType::Money, None, usd.clone()).is_ok());
        assert!(check_result_type(&FieldType::Money, None, ScriptValueType::Money(None)).is_ok());
        assert!(check_result_type(&FieldType::Money, Some("EUR"), usd).is_err());
        let eur = ScriptValueType::Money(Some("EUR".to_string()));
        assert!(check_result_type(&FieldType::Money, Some("EUR"), eur).is_ok());
    }

    #[test]
    fn number_targets_reject_text_and_yes_no_results() {
        let columns = own_types(HashMap::from([(
            "note".to_string(),
            ScriptValueType::Other,
        )]));

        for script in [r#""hello""#, "#true", r#"(steel_get_column "note")"#] {
            let result = result_type(script, &columns);
            assert!(check_result_type(&FieldType::Numeric, None, result).is_err(), "{script}");
        }
    }

    #[test]
    fn yes_no_targets_reject_numbers_and_text() {
        let none = ScriptColumnTypes::default();
        for script in ["(decimal-add 1 2)", r#""hello""#] {
            let result = result_type(script, &none);
            assert!(check_result_type(&FieldType::Boolean, None, result).is_err(), "{script}");
        }
        let yes = result_type("#true", &none);
        assert!(check_result_type(&FieldType::Boolean, None, yes).is_ok());
    }

    #[test]
    fn string_literals_are_always_text() {
        let columns = ScriptColumnTypes::default();
        assert_eq!(result_type(r#""1.5""#, &columns), ScriptValueType::Other);
        assert_eq!(result_type(r#""hello""#, &columns), ScriptValueType::Other);
        assert_eq!(result_type(r#""""#, &columns), ScriptValueType::Other);
        assert!(check_result_type(&FieldType::Numeric, None, ScriptValueType::Unknown).is_ok());
    }
    #[test]
    fn arithmetic_rejects_text_and_boolean_arguments() {
        let none = ScriptColumnTypes::default();
        for script in [r#"(decimal-add "1" 2)"#, r#"(decimal-gt 2 "1")"#, "(decimal-mul #t 2)"] {
            let expressions = SteelParser::parse(script).unwrap();
            let error = infer_money_expression_type(&expressions[0], &none).unwrap_err();
            assert!(error.contains("requires decimal arguments"), "{script}: {error}");
        }
    }

    #[test]
    fn money_numeric_arguments_require_decimals() {
        let none = ScriptColumnTypes::default();
        for script in [
            r#"(money-new "EUR" "10")"#,
            r#"(money-new "EUR" #t)"#,
            r#"(money-mul (money-new "EUR" 10) "2")"#,
            r#"(money-div (money-new "EUR" 10) #f)"#,
        ] {
            let expressions = SteelParser::parse(script).unwrap();
            assert!(infer_money_expression_type(&expressions[0], &none).is_err(), "{script}");
        }
        assert_eq!(result_type(r#"(money-new "EUR" (decimal-add 1 2))"#, &none), ScriptValueType::Money(Some("EUR".to_string())));
    }

}
