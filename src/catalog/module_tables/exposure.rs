use common::field_type::FieldType;
use sqlx::PgConnection;
use tonic::Status;

use super::reservation::Reservation;
use super::table_spec::{
    ColumnDefaults, ColumnSpec, ColumnType, DeletionPolicy, RevisionPolicy, NavigationPolicy,
    RowScope, StorageSpec, TableDefaults, TableSpec,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum StorageSchema {
    Profile,
    Control,
    Named(String),
}

/// Which catalogs list a table. It says nothing about where the table is stored
/// or whose rows it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Listing {
    /// The profiles that use the module.
    Profiles,
    /// The same, and the global catalog when the module is on there. The rows
    /// seen there belong to the global area.
    ProfilesAndGlobal,
    /// Only the global catalog. It is registered once, whoever uses the module.
    Global,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CreatedAt {
    Auto,
    Column(String),
    None,
}

/// What a table's rows are to the profile holding them, which decides whether
/// they stop the profile from being deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProfileRows {
    /// Entered or produced by work in the profile. A profile holding any
    /// cannot be deleted.
    Records,
    /// Configuration, removed together with the profile.
    Setup,
}

/// Describes the public exposure of storage owned by a module's SQL migrations.
/// SQL types and nullability are discovered when the module is activated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExposedTable {
    name: String,
    profile_rows: ProfileRows,
    required_modules: Vec<String>,
    relation: String,
    schema: StorageSchema,
    columns: Option<Vec<String>>,
    aliases: Vec<(String, String)>,
    readable_names: Option<Vec<String>>,
    logical_types: Vec<(String, FieldType)>,
    display_columns: Vec<String>,
    hidden_from_forms: Vec<String>,
    row_scope: RowScope,
    listing: Listing,
    reservation: Reservation,
    row_writes: super::table_spec::RowWritePolicy,
    links: Vec<super::table_spec::LinkSpec>,
    projections: Vec<(super::table_spec::ProjectionSpec, ColumnType)>,
    deletion: Option<DeletionPolicy>,
    revision_policy: RevisionPolicy,
    navigation: NavigationPolicy,
    created_at: CreatedAt,
    lifecycle_policy: Option<crate::table_definition::lifecycle_policy::TableLifecyclePolicy>,
}

impl ExposedTable {
    /// Exposes all ordinary columns of a table in the owning profile's schema.
    pub fn profile(name: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            relation: name.clone(),
            name,
            profile_rows: ProfileRows::Records,
            required_modules: Vec::new(),
            schema: StorageSchema::Profile,
            columns: None,
            aliases: Vec::new(),
            readable_names: None,
            logical_types: Vec::new(),
            display_columns: Vec::new(),
            hidden_from_forms: Vec::new(),
            row_scope: RowScope::All,
            listing: Listing::Profiles,
            reservation: Reservation::Reserved,
            row_writes: super::table_spec::RowWritePolicy::Module,
            links: Vec::new(),
            projections: Vec::new(),
            deletion: None,
            revision_policy: RevisionPolicy::Constant,
            navigation: NavigationPolicy::Direct,
            created_at: CreatedAt::Auto,
            lifecycle_policy: None,
        }
    }

    /// The rows are configuration: they do not stop the profile from being
    /// deleted and must go away with it.
    pub fn setup(mut self) -> Self {
        self.profile_rows = ProfileRows::Setup;
        self
    }

    pub(crate) fn profile_rows(&self) -> ProfileRows {
        self.profile_rows
    }

    /// Shared control-schema storage is filtered by its schema_id column.
    pub fn shared(name: impl Into<String>) -> Self {
        let mut table = Self::profile(name);
        table.schema = StorageSchema::Control;
        table.row_scope = RowScope::Profile {
            column: "schema_id".into(),
        };
        table
    }

    /// Exposes the shared control-schema library without a profile ownership filter.
    pub fn global(name: impl Into<String>) -> Self {
        let mut table = Self::profile(name);
        table.schema = StorageSchema::Control;
        table.global_only()
    }

    pub fn in_schema(schema: impl Into<String>, relation: impl Into<String>) -> Self {
        let mut table = Self::profile(relation);
        table.schema = StorageSchema::Named(schema.into());
        table
    }

    /// Also registers this profile-scoped table when the module is enabled
    /// for the global scope, whose rows then belong to the global schema.
    pub fn in_global_scope(mut self) -> Self {
        self.listing = Listing::ProfilesAndGlobal;
        self
    }

    /// Registers the table once in the global catalog and with no profile.
    pub fn global_only(mut self) -> Self {
        self.listing = Listing::Global;
        self
    }

    pub(crate) fn listing(&self) -> Listing {
        self.listing
    }

    pub(crate) fn registers_in_global_scope(&self) -> bool {
        self.listing == Listing::ProfilesAndGlobal
    }

    /// Who keeps the name, when it is not the server.
    pub(crate) fn reservation(mut self, reservation: Reservation) -> Self {
        self.reservation = reservation;
        self
    }

    pub(crate) fn declared_reservation(&self) -> Reservation {
        self.reservation
    }

    pub(crate) fn stored_as(&self) -> (StorageSchema, &str) {
        (self.schema.clone(), &self.relation)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn requires_module(mut self, module_id: impl Into<String>) -> Self {
        self.required_modules.push(module_id.into());
        self
    }

    pub(crate) fn required_modules(&self) -> impl Iterator<Item = &str> {
        self.required_modules.iter().map(String::as_str)
    }

    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Explicit selections and alias targets always use physical storage names.
    pub fn columns(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.columns = Some(names.into_iter().map(Into::into).collect());
        self
    }

    pub fn alias(mut self, physical: impl Into<String>, display: impl Into<String>) -> Self {
        self.aliases.push((physical.into(), display.into()));
        self
    }

    /// Shows each column without an [`alias`](Self::alias) by its stored name
    /// as a sentence, with the given words in capitals: `buyer_vat_id` with
    /// `vat` and `id` is shown as "Buyer VAT ID". Users rename them like any
    /// alias.
    pub fn readable_names(mut self, capitals: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.readable_names = Some(capitals.into_iter().map(Into::into).collect());
        self
    }

    /// Declares a registered logical field type without changing its physical SQL type.
    pub fn logical_type(
        mut self,
        physical: impl Into<String>,
        field_type: impl Into<FieldType>,
    ) -> Self {
        self.logical_types.push((
            physical.into(),
            field_type.into(),
        ));
        self
    }

    /// Selects a physical column for row labels, independently of its public alias.
    pub fn display_by(self, physical: impl Into<String>) -> Self {
        self.display_columns([physical])
    }

    pub fn display_columns(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.display_columns = names.into_iter().map(Into::into).collect();
        self
    }

    pub fn hidden_from_forms(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.hidden_from_forms = names.into_iter().map(Into::into).collect();
        self
    }

    pub fn scope_by_profile(mut self, column: impl Into<String>) -> Self {
        self.row_scope = RowScope::Profile {
            column: column.into(),
        };
        self
    }

    /// Enables the shared soft-delete API and provisions its lifecycle storage.
    pub fn soft_delete(mut self) -> Self {
        self.deletion = Some(DeletionPolicy::ManagedSoftDelete);
        self
    }

    /// Provisions revision tracking and a creation timestamp for each row.
    pub fn managed_revisions(mut self) -> Self {
        self.revision_policy = RevisionPolicy::Managed;
        self.created_at = CreatedAt::Column("created_at".into());
        self
    }

    /// Enables catalog row writes and profile-specific processing on migrated storage.
    pub fn catalog_managed(mut self) -> Self {
        self.row_writes = super::table_spec::RowWritePolicy::Catalog;
        self.soft_delete().managed_revisions()
    }

    /// Declares a link using physical source and version columns already in storage.
    pub fn link(
        mut self,
        column: impl Into<String>,
        target_table: impl Into<String>,
        version_column: impl Into<String>,
    ) -> Self {
        self.links.push(super::table_spec::LinkSpec {
            column: column.into(),
            target_table: target_table.into(),
            version_column: version_column.into(),
        });
        self
    }

    /// Exposes a virtual value read through a link. It has no physical
    /// column, so the module declares its type here.
    pub fn projection(
        mut self,
        output_column: impl Into<String>,
        link_column: impl Into<String>,
        source_column: impl Into<String>,
        column_type: ColumnType,
    ) -> Self {
        self.projections.push((
            super::table_spec::ProjectionSpec {
                output_column: output_column.into(),
                link_column: link_column.into(),
                source_column: source_column.into(),
            },
            column_type,
        ));
        self
    }

    pub fn deletion(mut self, policy: DeletionPolicy) -> Self {
        self.deletion = Some(policy);
        self
    }

    pub fn revision_policy(mut self, policy: RevisionPolicy) -> Self {
        self.revision_policy = policy;
        self
    }

    pub fn navigation(mut self, policy: NavigationPolicy) -> Self {
        self.navigation = policy;
        self
    }

    pub fn created_at(mut self, column: impl Into<String>) -> Self {
        self.created_at = CreatedAt::Column(column.into());
        self
    }

    pub fn without_created_at(mut self) -> Self {
        self.created_at = CreatedAt::None;
        self
    }

    /// The table's lifecycle policy, stored on registration while the table
    /// still has the default one. Its owner link is a physical name.
    pub fn lifecycle_policy(
        mut self,
        policy: crate::table_definition::lifecycle_policy::TableLifecyclePolicy,
    ) -> Self {
        self.lifecycle_policy = Some(policy);
        self
    }

    pub(crate) fn declared_lifecycle_policy(
        &self,
    ) -> Option<&crate::table_definition::lifecycle_policy::TableLifecyclePolicy> {
        self.lifecycle_policy.as_ref()
    }

    pub async fn resolve(
        &self,
        connection: &mut PgConnection,
        profile_schema: &str,
        control_schema: &str,
    ) -> Result<TableSpec, Status> {
        let schema = match &self.schema {
            StorageSchema::Profile => profile_schema,
            StorageSchema::Control => control_schema,
            StorageSchema::Named(schema) => schema,
        };
        let stored =
            super::storage_contract::load_columns(connection, schema, &self.relation).await?;
        self.resolve_columns(schema, &stored)
    }

    fn resolve_columns(
        &self,
        schema: &str,
        stored: &[super::storage_contract::StorageColumn],
    ) -> Result<TableSpec, Status> {
        let mut stored = stored.to_vec();
        for (projection, column_type) in &self.projections {
            if stored.iter().any(|column| column.name == projection.output_column) {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-1175e060ef6e"));
            }
            stored.push(super::storage_contract::StorageColumn {
                name: projection.output_column.clone(),
                kind: column_type.postgres_type().into(),
                required: false,
            });
        }
        let names = match &self.columns {
            Some(names) => names.iter().map(String::as_str).collect::<Vec<_>>(),
            None => stored.iter().filter(|column| {
                !common::system_column::system_column_names().any(|name| name == column.name)
                    && !self.links.iter().any(|link| link.version_column == column.name)
                    && !matches!(&self.row_scope, RowScope::Profile { column: owner } if owner == &column.name)
            }).map(|column| column.name.as_str()).collect(),
        };
        let mut columns = Vec::with_capacity(names.len());
        for name in names {
            let column = stored
                .iter()
                .find(|column| column.name == name)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-8ec5833ab904",
                        &[
                            ("v0", format!("{}", schema)),
                            ("v1", format!("{}", self.relation)),
                            ("v2", format!("{}", name)),
                        ],
                    )
                })?;
            let column_type = ColumnType::from_postgres_type(&column.kind).ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-02486cb30313",
                    &[
                        ("v0", format!("{}", schema)),
                        ("v1", format!("{}", self.relation)),
                        ("v2", format!("{}", name)),
                        ("v3", format!("{}", column.kind)),
                    ],
                )
            })?;
            columns.push(ColumnSpec {
                physical_name: name.into(),
                column_type,
                not_null: column.required,
            });
        }
        if self.hidden_from_forms.iter().any(|name| !columns.iter().any(|column| &column.physical_name == name)) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-8f2a20961545"));
        }
        let mut defaults = columns
            .iter()
            .map(|column| ColumnDefaults {
                physical_name: column.physical_name.clone(),
                display_name: match &self.readable_names {
                    Some(capitals) => readable_name(&column.physical_name, capitals),
                    None => column.physical_name.clone(),
                },
                required: column.not_null,
                hidden_from_forms: self.hidden_from_forms.contains(&column.physical_name),
                logical_type: None,
            })
            .collect::<Vec<_>>();
        for (physical, field_type) in &self.logical_types {
            let column = defaults
                .iter_mut()
                .find(|column| &column.physical_name == physical)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-8064500568f3",
                        &[("v0", format!("{}", physical))],
                    )
                })?;
            if column.logical_type.replace(field_type.clone()).is_some() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-7c075cea7b9c",
                    &[("v0", format!("{}", physical))],
                ));
            }
        }
        let mut aliased = std::collections::HashSet::new();
        for (physical, display) in &self.aliases {
            if !aliased.insert(physical) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-7c47ad602ea9",
                ));
            }
            let column = defaults
                .iter_mut()
                .find(|column| &column.physical_name == physical)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-5ad49bb3d631",
                        &[("v0", format!("{}", physical))],
                    )
                })?;
            column.display_name = display.clone();
        }
        let row_display_columns = self
            .display_columns
            .iter()
            .map(|physical| {
                if physical == "id" {
                    return Ok(physical.clone());
                }
                columns
                    .iter()
                    .find(|column| &column.physical_name == physical)
                    .map(|column| column.physical_name.clone())
                    .ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-241706dc38d7",
                            &[("v0", format!("{}", physical))],
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let created_at = match &self.created_at {
            CreatedAt::Auto => (self.revision_policy == RevisionPolicy::Managed
                || stored.iter().any(|column| column.name == "created_at"))
            .then(|| "created_at".into()),
            CreatedAt::Column(column) => Some(column.clone()),
            CreatedAt::None => None,
        };
        let deletion = self.deletion.unwrap_or_else(|| {
            if self.revision_policy == RevisionPolicy::Managed
                || stored.iter().any(|column| column.name == "deleted")
            {
                DeletionPolicy::SoftDelete
            } else {
                DeletionPolicy::None
            }
        });
        let spec = TableSpec {
            name: self.name.clone(),
            storage: StorageSpec {
                schema: schema.into(),
                relation: self.relation.clone(),
                columns,
                row_scope: self.row_scope.clone(),
                row_writes: self.row_writes,
                links: self.links.clone(),
                projections: self.projections.iter().map(|(projection, _)| projection.clone()).collect(),
                deletion,
                revision_policy: self.revision_policy,
                navigation: self.navigation,
                created_at,
            },
            defaults: TableDefaults {
                columns: defaults,
                row_display_columns,
            },
        };
        spec.validate()?;
        Ok(spec)
    }
}

fn readable_name(physical: &str, capitals: &[String]) -> String {
    let words = physical
        .split('_')
        .filter(|word| !word.is_empty())
        .enumerate()
        .map(|(index, word)| {
            if capitals.iter().any(|capital| capital == word) {
                word.to_ascii_uppercase()
            } else if index == 0 {
                let mut letters = word.chars();
                letters
                    .next()
                    .map(|first| first.to_uppercase().chain(letters).collect())
                    .unwrap_or_default()
            } else {
                word.to_string()
            }
        })
        .collect::<Vec<_>>();
    words.join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::field_type::AccountingField;
    use crate::catalog::module_tables::storage_contract::StorageColumn;
    use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
    use std::collections::HashMap;

    fn stored(columns: &[(&str, &str, bool)]) -> Vec<StorageColumn> {
        columns
            .iter()
            .map(|(name, kind, required)| StorageColumn {
                name: (*name).into(),
                kind: (*kind).into(),
                required: *required,
            })
            .collect()
    }

    #[test]
    fn hidden_form_defaults_preserve_exposure_and_reject_required_or_unknown_columns() {
        let columns = stored(&[
            ("id", "int8", true),
            ("name", "text", true),
            ("source", "int4", false),
        ]);
        let table = ExposedTable::profile("directory").hidden_from_forms(["source"]);
        let spec = table.resolve_columns("billing", &columns).unwrap();
        assert_eq!(spec.storage.columns.len(), 2);
        assert!(spec.defaults.columns[1].hidden_from_forms);
        assert!(!spec.defaults.columns[1].required);
        assert!(ExposedTable::profile("directory").hidden_from_forms(["name"])
            .resolve_columns("billing", &columns).is_err());
        assert!(ExposedTable::profile("directory").hidden_from_forms(["missing"])
            .resolve_columns("billing", &columns).is_err());
        assert!(table.display_by("source").resolve_columns("billing", &columns).is_err());
    }

    #[test]
    fn full_exposure_discovers_types_nullability_and_system_policies() {
        let columns = stored(&[
            ("id", "int8", true),
            ("title", "text", true),
            ("number", "int4", false),
            ("owner", "uuid", false),
            ("payload", "jsonb", true),
            ("enabled", "bool", true),
            ("total", "int8", false),
            ("updated_at", "timestamptz", true),
            ("deleted", "bool", true),
            ("created_at", "timestamptz", true),
            ("row_revision", "int8", true),
            ("closed_by_user_id", "uuid", false),
        ]);
        let spec = ExposedTable::profile("reports")
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(spec.storage.schema, "billing");
        assert_eq!(
            spec.storage
                .columns
                .iter()
                .map(|column| {
                    (
                        column.physical_name.as_str(),
                        column.column_type,
                        column.not_null,
                    )
                })
                .collect::<Vec<_>>(),
            vec![
                ("title", ColumnType::Text, true),
                ("number", ColumnType::Integer, false),
                ("owner", ColumnType::Uuid, false),
                ("payload", ColumnType::Json, true),
                ("enabled", ColumnType::Boolean, true),
                ("total", ColumnType::BigInt, false),
                ("updated_at", ColumnType::Timestamp, true),
            ]
        );
        assert_eq!(spec.storage.created_at.as_deref(), Some("created_at"));
        assert_eq!(spec.storage.deletion, DeletionPolicy::SoftDelete);
        assert_eq!(spec.storage.revision_policy, RevisionPolicy::Constant);
        assert_eq!(spec.storage.navigation, NavigationPolicy::Direct);
        assert!(spec.defaults.row_display_columns.is_empty());
    }

    #[test]
    fn readable_names_are_defaults_an_alias_overrides() {
        let columns = stored(&[
            ("id", "int8", true),
            ("buyer_vat_id", "text", false),
            ("address_line_3", "text", false),
            ("note", "text", false),
        ]);
        let spec = ExposedTable::profile("received")
            .readable_names(["vat", "id"])
            .alias("note", "Remark")
            .resolve_columns("billing", &columns)
            .unwrap();
        let names = spec
            .defaults
            .columns
            .iter()
            .map(|column| column.display_name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, ["Buyer VAT ID", "Address line 3", "Remark"]);
    }

    #[test]
    fn account_storage_column_is_exposed_with_explicit_and_discovered_columns() {
        let columns = stored(&[("id", "int8", true), ("account", "int8", true)]);
        for declaration in [
            ExposedTable::profile("rules"),
            ExposedTable::profile("rules").columns(["account"]),
        ] {
            let spec = declaration.resolve_columns("billing", &columns).unwrap();
            assert_eq!(spec.storage.columns.len(), 1);
            assert_eq!(spec.storage.columns[0].physical_name, "account");
            assert_eq!(spec.defaults.columns[0].display_name, "account");
        }
    }

    #[test]
    fn accounting_revaluation_declaration_accepts_its_account_link() {
        let columns = stored(&[
            ("account", "int8", true),
            ("mode", "text", true),
            ("reason", "text", false),
            ("adjustment_account", "int8", false),
            ("gain_account", "int8", false),
            ("loss_account", "int8", false),
            ("policy", "text", false),
            ("rate_source", "text", false),
            ("period", "text", false),
        ]);
        let declaration = crate::capabilities::contracts::Capability::tables(
            &crate::modules::accounting::capability::AccountingCapability,
        )
        .into_iter()
        .find(|table| table.name == "fx_rules")
        .unwrap();
        let spec = declaration.resolve_columns("public", &columns).unwrap();
        assert!(spec.storage.catalog_managed());
        assert!(
            spec.storage
                .links
                .iter()
                .any(|link| link.column == "account" && link.target_table == "ledger_accounts")
        );
    }

    #[test]
    fn physical_system_columns_and_duplicate_columns_remain_rejected() {
        for name in common::system_column::system_column_names() {
            let columns = stored(&[(name, "int8", true)]);
            let error = ExposedTable::profile("rules")
                .columns([name])
                .resolve_columns("billing", &columns)
                .unwrap_err();
            assert_eq!(error.message(), "Duplicate or reserved declared column");
        }
        let columns = stored(&[("account", "int8", true)]);
        let error = ExposedTable::profile("rules")
            .columns(["account", "account"])
            .resolve_columns("billing", &columns)
            .unwrap_err();
        assert_eq!(error.message(), "Duplicate or reserved declared column");
    }

    #[test]
    fn accounting_storage_types_preserve_precision_and_profile_scope() {
        let columns = stored(&[
            ("id", "int8", true),
            ("schema_id", "int8", true),
            ("balance", "numeric", true),
            ("period_start", "date", true),
            ("account_number", "text", true),
        ]);
        let spec = ExposedTable::shared("balances")
            .resolve_columns("public", &columns)
            .unwrap();
        assert_eq!(
            spec.storage.row_scope,
            RowScope::Profile {
                column: "schema_id".into()
            }
        );
        assert_eq!(
            spec.storage
                .columns
                .iter()
                .map(|column| {
                    (
                        column.physical_name.as_str(),
                        column.column_type,
                        super::super::table_spec::storage_field_type(column.column_type).ok(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![
                ("balance", ColumnType::Numeric, Some(FieldType::Numeric)),
                ("period_start", ColumnType::Date, Some(FieldType::Date)),
                ("account_number", ColumnType::Text, Some(FieldType::Text)),
            ]
        );
        assert!(!spec.storage.columns[2].column_type.text_representation());
    }

    #[test]
    fn smallint_storage_is_preserved_and_projected_as_an_integer() {
        let columns = stored(&[
            ("id", "int8", true),
            ("schema_id", "int8", true),
            ("quantity_type", "int2", true),
            ("optional_count", "int2", false),
        ]);
        let spec = ExposedTable::shared("quantity_targets")
            .alias("quantity_type", "Quantity type")
            .resolve_columns("public", &columns)
            .unwrap();
        spec.validate().unwrap();
        for column in &spec.storage.columns {
            assert_eq!(column.column_type, ColumnType::SmallInt);
            assert_eq!(column.column_type.postgres_type(), "int2");
            assert_eq!(
                super::super::table_spec::storage_field_type(column.column_type).ok(), Some(FieldType::Int),
            );
        }
        assert!(spec.storage.columns[0].not_null);
        assert!(!spec.storage.columns[1].not_null);
        assert_eq!(spec.defaults.columns[0].display_name, "Quantity type");
        let stored = serde_json::to_value(&spec.storage).unwrap();
        assert_eq!(stored["columns"][0]["column_type"], "small_int");
        let restored: StorageSpec = serde_json::from_value(stored).unwrap();
        assert_eq!(restored, spec.storage);
        let sql = restored.read_sql(42);
        assert!(sql.contains("\"quantity_type\"::INTEGER AS \"quantity_type\""));
        assert!(sql.contains("\"optional_count\"::INTEGER AS \"optional_count\""));
        assert!(sql.contains("WHERE \"schema_id\" = 42"));
    }

    #[test]
    fn explicit_selection_preserves_order_and_can_omit_unsupported_storage() {
        let columns = stored(&[
            ("id", "int8", true),
            ("title", "text", true),
            ("number", "int4", false),
            ("output", "bytea", true),
        ]);
        let error = ExposedTable::profile("reports")
            .resolve_columns("billing", &columns)
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("output"));
        assert!(error.message().contains("bytea"));
        let spec = ExposedTable::profile("reports")
            .columns(["number", "title"])
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(
            spec.storage
                .columns
                .iter()
                .map(|column| column.physical_name.as_str())
                .collect::<Vec<_>>(),
            ["number", "title"]
        );
        assert_eq!(spec.storage.created_at, None);
        assert_eq!(spec.storage.deletion, DeletionPolicy::None);
    }

    #[test]
    fn lifecycle_features_are_explicit_and_can_be_enabled_independently() {
        let columns = stored(&[("id", "int8", true), ("title", "text", true)]);
        let plain = ExposedTable::profile("reports")
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(plain.storage.deletion, DeletionPolicy::None);
        assert_eq!(plain.storage.revision_policy, RevisionPolicy::Constant);
        let deleted = ExposedTable::profile("reports")
            .soft_delete()
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(deleted.storage.deletion, DeletionPolicy::ManagedSoftDelete);
        assert_eq!(deleted.storage.revision_policy, RevisionPolicy::Constant);
        let managed = ExposedTable::profile("reports")
            .managed_revisions()
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(managed.storage.revision_policy, RevisionPolicy::Managed);
        assert_eq!(managed.storage.deletion, DeletionPolicy::SoftDelete);
        assert_eq!(managed.storage.created_at.as_deref(), Some("created_at"));
        for table in [
            ExposedTable::profile("reports").soft_delete().managed_revisions(),
            ExposedTable::profile("reports").managed_revisions().soft_delete(),
        ] {
            let spec = table.resolve_columns("billing", &columns).unwrap();
            assert_eq!(spec.storage.revision_policy, RevisionPolicy::Managed);
            assert_eq!(spec.storage.deletion, DeletionPolicy::ManagedSoftDelete);
            assert_eq!(spec.storage.columns.len(), 1);
        }
    }

    #[test]
    fn shared_storage_keeps_ownership_separate_from_exposed_columns() {
        let columns = stored(&[
            ("id", "int8", true),
            ("tenant", "int8", true),
            ("title", "text", true),
            ("finalized_at", "timestamptz", true),
        ]);
        let spec = ExposedTable::shared("archive")
            .scope_by_profile("tenant")
            .created_at("finalized_at")
            .resolve_columns("control", &columns)
            .unwrap();
        assert_eq!(
            spec.storage.row_scope,
            RowScope::Profile {
                column: "tenant".into()
            }
        );
        assert_eq!(
            spec.storage
                .columns
                .iter()
                .map(|column| column.physical_name.as_str())
                .collect::<Vec<_>>(),
            ["title", "finalized_at"]
        );
        assert_eq!(spec.storage.created_at.as_deref(), Some("finalized_at"));
        assert!(
            ExposedTable::shared("archive")
                .navigation(NavigationPolicy::Tracked)
                .resolve_columns("control", &columns)
                .is_err()
        );
    }

    #[test]
    fn logical_types_preserve_storage_and_follow_physical_names_after_aliasing() {
        let columns = stored(&[
            ("id", "int8", true),
            ("mode", "text", true),
            ("policy", "text", false),
        ]);
        let spec = ExposedTable::profile("rules")
            .alias("mode", "Renamed mode")
            .alias("policy", "mode")
            .logical_type("mode", AccountingField::RevaluationMode)
            .logical_type("policy", AccountingField::RevaluationPolicy)
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(spec.storage.columns[0].column_type, ColumnType::Text);
        assert_eq!(spec.storage.columns[1].column_type, ColumnType::Text);
        assert_eq!(spec.defaults.columns[0].display_name, "Renamed mode");
        assert_eq!(spec.defaults.columns[1].display_name, "mode");
        assert_eq!(
            super::super::processing::field_type(&spec, &spec.storage.columns[0]).ok(),
            Some(FieldType::Accounting(AccountingField::RevaluationMode))
        );
        assert_eq!(
            super::super::processing::field_type(&spec, &spec.storage.columns[1]).ok(),
            Some(FieldType::Accounting(AccountingField::RevaluationPolicy))
        );
        let restored: TableDefaults =
            serde_json::from_value(serde_json::to_value(&spec.defaults).unwrap()).unwrap();
        assert_eq!(restored, spec.defaults);
        let renamed = ExposedTable::profile("rules")
            .alias("mode", "7")
            .logical_type("mode", AccountingField::RevaluationMode)
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(
            super::super::processing::field_type(&renamed, &renamed.storage.columns[0]).ok(),
            Some(FieldType::Accounting(AccountingField::RevaluationMode))
        );
    }

    #[test]
    fn logical_types_reject_unknown_duplicate_aliased_and_incompatible_targets() {
        let columns = stored(&[
            ("id", "int8", true),
            ("mode", "text", true),
            ("number", "int4", true),
        ]);
        for declaration in [
            ExposedTable::profile("rules").logical_type("missing", AccountingField::RevaluationMode),
            ExposedTable::profile("rules")
                .alias("mode", "Renamed mode")
                .logical_type("Renamed mode", AccountingField::RevaluationMode),
            ExposedTable::profile("rules")
                .alias("mode", "7")
                .logical_type("7", AccountingField::RevaluationMode),
            ExposedTable::profile("rules")
                .logical_type("mode", AccountingField::RevaluationMode)
                .logical_type("mode", AccountingField::RevaluationPolicy),
            ExposedTable::profile("rules").logical_type("number", AccountingField::RevaluationMode),
            ExposedTable::profile("rules").logical_type("mode", FieldType::BigInt),
            ExposedTable::profile("rules")
                .columns(["number"])
                .logical_type("mode", AccountingField::RevaluationMode),
            ExposedTable::profile("rules")
                .alias("mode", "Label")
                .alias("number", " label ")
                .logical_type("mode", AccountingField::RevaluationMode),
        ] {
            assert!(
                declaration.resolve_columns("billing", &columns).is_err(),
                "{declaration:?}"
            );
        }
        let mut spec = ExposedTable::profile("rules")
            .resolve_columns("billing", &columns)
            .unwrap();
        spec.defaults.columns[1].logical_type = Some(AccountingField::RevaluationMode.into());
        assert!(spec.validate().is_err());
    }

    #[test]
    fn logical_types_cannot_replace_structural_metadata_or_text_encodings() {
        let columns = stored(&[
            ("id", "int8", true),
            ("mode", "text", true),
            ("account", "int8", true),
            ("account_version", "int8", true),
            ("amount", "numeric", false),
            ("document", "jsonb", false),
            ("tags", "_text", false),
            ("key", "uuid", false),
        ]);
        for (column, logical) in [
            ("mode", FieldType::Phone),
            ("mode", FieldType::Iban),
            ("mode", FieldType::Accounting(AccountingField::Accounting)),
            ("account", FieldType::Accounting(AccountingField::Account)),
            ("account", FieldType::Link("accounts".into())),
            ("amount", FieldType::Money),
            ("document", FieldType::Text),
            ("tags", FieldType::Text),
            ("key", FieldType::Text),
        ] {
            assert!(
                ExposedTable::profile("rules")
                    .logical_type(column, logical.clone())
                    .resolve_columns("billing", &columns)
                    .is_err(),
                "{column}: {logical}"
            );
        }
        assert!(
            ExposedTable::profile("rules")
                .link("account", "accounts", "account_version")
                .logical_type("account", FieldType::BigInt)
                .resolve_columns("billing", &columns)
                .is_err()
        );
    }

    #[test]
    fn alias_mapping_uses_physical_identity_and_public_rows_use_the_existing_resolver() {
        let columns = stored(&[
            ("id", "int8", true),
            ("title", "text", true),
            ("number", "int4", true),
        ]);
        let spec = ExposedTable::profile("reports")
            .columns(["title", "number"])
            .alias("title", "Report label")
            .alias("number", "title")
            .display_by("title")
            .resolve_columns("billing", &columns)
            .unwrap();
        assert_eq!(spec.defaults.row_display_columns, ["title"]);
        let mut names = ColumnNames::default();
        for column in &spec.defaults.columns {
            names
                .insert(&column.display_name, &column.physical_name)
                .unwrap();
        }
        let row = PhysicalRow::from_public(
            HashMap::from([("report label".into(), 10), ("title".into(), 20)]),
            &names,
            &[],
        )
        .unwrap();
        assert_eq!(row.get("title"), Some(&10));
        assert_eq!(row.get("number"), Some(&20));
        for unknown in ["number", "missing"] {
            assert!(
                PhysicalRow::from_public(HashMap::from([(unknown.into(), 1)]), &names, &[])
                    .is_err()
            );
        }
        assert!(
            PhysicalRow::from_public(
                HashMap::from([("Report label".into(), 1), ("report label".into(), 2),]),
                &names,
                &[]
            )
            .is_err()
        );
    }

    #[test]
    fn invalid_selections_and_aliases_fail_without_fallbacks() {
        let columns = stored(&[
            ("id", "int8", true),
            ("title", "text", true),
            ("number", "int4", true),
        ]);
        let table = ExposedTable::profile("reports");
        for invalid in [
            table.clone().columns(["missing"]),
            table.clone().columns(["title", "title"]),
            table.clone().columns(["id"]),
            table
                .clone()
                .alias("title", "Label")
                .alias("number", "label"),
            table.clone().alias("title", "id"),
            table
                .clone()
                .alias("title", "Label")
                .alias("title", "Other"),
            table.clone().columns(["title"]).alias("number", "Other"),
            table.clone().alias("title", "Label").columns(["Label"]),
            table.clone().alias("title", "Label").display_by("Label"),
            table.display_by("missing"),
        ] {
            assert!(invalid.resolve_columns("billing", &columns).is_err());
        }
    }

    #[test]
    fn read_only_tables_can_expose_links_without_enabling_writes_or_projections() {
        let columns = stored(&[
            ("id", "int8", true),
            ("schema_id", "int8", true),
            ("metadata_id", "int8", true),
            ("metadata_id_version", "int8", true),
            ("label", "text", false),
        ]);
        let table = ExposedTable::shared("conversions").link(
            "metadata_id",
            "metadata",
            "metadata_id_version",
        );
        let spec = table.resolve_columns("public", &columns).unwrap();
        assert!(!spec.storage.catalog_managed());
        assert_eq!(spec.storage.revision_policy, RevisionPolicy::Constant);
        assert_eq!(
            spec.storage
                .columns
                .iter()
                .map(|column| column.physical_name.as_str())
                .collect::<Vec<_>>(),
            ["metadata_id", "label"]
        );
        assert_eq!(
            super::super::processing::field_type(&spec, &spec.storage.columns[0]).ok(),
            Some(FieldType::Link("metadata".into()))
        );
        assert!(
            table
                .projection("metadata_label", "metadata_id", "label", ColumnType::Text)
                .resolve_columns("public", &columns)
                .is_err()
        );
    }

    #[test]
    fn catalog_writes_require_managed_lifecycle_and_keep_ownership_and_link_versions_internal() {
        let columns = stored(&[
            ("id", "int8", true),
            ("schema_id", "int8", true),
            ("title", "text", true),
            ("reference_id", "int8", false),
            ("reference_version", "int8", false),
        ]);
        let table = ExposedTable::shared("reports")
            .catalog_managed()
            .link("reference_id", "targets", "reference_version")
            .projection("copied", "reference_id", "title", ColumnType::Text);
        let spec = table.resolve_columns("public", &columns).unwrap();
        assert!(spec.storage.catalog_managed());
        assert_eq!(spec.storage.revision_policy, RevisionPolicy::Managed);
        assert_eq!(spec.storage.deletion, DeletionPolicy::ManagedSoftDelete);
        assert_eq!(
            spec.storage
                .columns
                .iter()
                .map(|column| column.physical_name.as_str())
                .collect::<Vec<_>>(),
            ["title", "reference_id", "copied"]
        );
        for invalid in [
            table
                .clone()
                .columns(["schema_id", "title", "reference_id", "copied"]),
            table
                .clone()
                .columns(["title", "reference_id", "reference_version", "copied"]),
            table.clone().revision_policy(RevisionPolicy::Constant),
            table.clone().deletion(DeletionPolicy::None),
            table
                .clone()
                .link("reference_id", "targets", "reference_version"),
            table.clone().projection("title", "reference_id", "title", ColumnType::Text),
            table.clone().projection("other", "missing", "title", ColumnType::Text),
        ] {
            assert!(invalid.resolve_columns("public", &columns).is_err());
        }
    }
}
