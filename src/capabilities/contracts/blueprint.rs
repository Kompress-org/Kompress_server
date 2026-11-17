use std::collections::HashMap;

use common::blueprint::{BlueprintSettings, ColumnDeclaration, TableDeclaration};

use super::TableContract;
use serde::Serialize;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) type BlueprintTableIds = HashMap<(bool, String), i64>;

/// A column of a table the import created or reused, read from the catalog.
#[derive(Clone, Debug)]
pub(crate) struct CreatedColumn {
    pub name: String,
    pub field_type: common::field_type::FieldType,
    pub required: bool,
    pub currency: Option<String>,
}

/// The columns the blueprint's tables have once the import created them.
#[derive(Default)]
pub(crate) struct CreatedTables(HashMap<(bool, String), Vec<CreatedColumn>>);

impl CreatedTables {
    pub(crate) fn insert(&mut self, table: &TableDeclaration, columns: Vec<CreatedColumn>) {
        self.0.insert(
            (table.global, common::alias::canonical_table_name(&table.name)),
            columns,
        );
    }

    /// A column of `table` by display name.
    pub(crate) fn column(&self, table: &TableDeclaration, name: &str) -> Option<&CreatedColumn> {
        let name = common::alias::canonical_alias(name);
        self.0
            .get(&(table.global, common::alias::canonical_table_name(&table.name)))?
            .iter()
            .find(|column| common::alias::canonical_alias(&column.name) == name)
    }
}

#[derive(Default)]
pub(crate) struct BlueprintApplyResult {
    pub table_ids: BlueprintTableIds,
    pub templates_created: i32,
    pub templates_reused: i32,
}

pub(crate) struct BlueprintPlanContext<'a> {
    pub target_schema_id: Option<i64>,
    /// The destination profile's currency, or else the one the blueprint's accounting engine sets.
    pub accounting_currency: Option<&'static rusty_money::iso::Currency>,
    pub target_profile_name: &'a str,
    pub tables: &'a [TableDeclaration],
    pub created_tables: &'a [&'a TableDeclaration],
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlueprintImportPhase {
    BeforeTables,
    TablesCreated,
    AfterTables,
    AfterScripts,
}

pub(crate) struct BlueprintImportContext<'a> {
    pub target_schema_id: i64,
    pub target_profile_name: &'a str,
    pub actor: uuid::Uuid,
    pub tables: &'a [TableDeclaration],
    pub table_ids: &'a BlueprintTableIds,
}

impl BlueprintImportContext<'_> {
    pub(crate) fn table_id(&self, table: &TableDeclaration) -> Result<i64, Status> {
        self.table_ids
            .get(&(
                table.global,
                common::alias::canonical_table_name(&table.name),
            ))
            .copied()
            .ok_or_else(|| {
                crate::error::internal(format!("Missing imported table '{}'", table.name))
            })
    }
}

/// Columns a module generated without recording, on the columns themselves,
/// what generated them, folded back into the declaration that produced them.
pub(crate) struct ColumnFold {
    /// The declared row, when it is not itself a stored column (ACCOUNTING
    /// expands into its columns); `None` when the anchor is that row (ACCOUNT
    /// keeps its own column and adds a companion).
    pub declaration: Option<ColumnDeclaration>,
    /// Physical column whose position the declaration takes.
    pub anchor: String,
    /// Each generated column: the name the server gives it, and its physical
    /// name.
    pub generated: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BlueprintActionKind {
    Create,
    Reuse,
    Add,
    Enable,
    Conflict,
}

impl BlueprintActionKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Reuse => "reuse",
            Self::Add => "add",
            Self::Enable => "enable",
            Self::Conflict => "conflict",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct BlueprintAction {
    pub action: BlueprintActionKind,
    pub resource: String,
    pub detail: String,
    pub differences: Option<common::proto::komp_ac::table_definition::BlueprintTableDifferences>,
}

pub(crate) trait BlueprintOperation: Serialize + Sync {
    fn phase(&self) -> BlueprintImportPhase;
    fn action(&self) -> BlueprintAction;
    fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> impl std::future::Future<Output = Result<BlueprintApplyResult, Status>> + Send;
}

#[derive(Serialize)]
pub(crate) enum BlueprintStep<T> {
    Execute(T),
    Reuse { resource: String, detail: String },
    Conflict { resource: String, detail: String },
}

impl<T: BlueprintOperation> BlueprintStep<T> {
    pub(crate) fn action(&self) -> BlueprintAction {
        match self {
            Self::Execute(operation) => operation.action(),
            Self::Reuse { resource, detail } => BlueprintAction {
                differences: None,
                action: BlueprintActionKind::Reuse,
                resource: resource.clone(),
                detail: detail.clone(),
            },
            Self::Conflict { resource, detail } => BlueprintAction {
                differences: None,
                action: BlueprintActionKind::Conflict,
                resource: resource.clone(),
                detail: detail.clone(),
            },
        }
    }

    pub(crate) async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        match self {
            Self::Execute(operation) if operation.phase() == phase => {
                operation.execute(tx, context).await
            }
            Self::Conflict { .. } => Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-f19009ae151b",
            )),
            _ => Ok(BlueprintApplyResult::default()),
        }
    }
}

#[derive(Serialize)]
pub(crate) enum NoBlueprintOperation {}

impl BlueprintOperation for NoBlueprintOperation {
    fn phase(&self) -> BlueprintImportPhase {
        match *self {}
    }
    fn action(&self) -> BlueprintAction {
        match *self {}
    }
    async fn execute(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        match *self {}
    }
}

/// A module owns the declared fields in the portable profile contract. Only
/// those fields are passed to it. All database work uses the import transaction.
pub(crate) trait ProfileBlueprint {
    type ImportOperation: BlueprintOperation;
    fn fields(&self) -> &'static [&'static str];

    fn template_count(&self, _settings: &BlueprintSettings) -> Result<usize, Status> {
        Ok(0)
    }

    /// Checks the module's settings against the tables the import created.
    fn validate_tables(
        &self,
        _settings: &BlueprintSettings,
        _tables: &[TableDeclaration],
        _created: &CreatedTables,
    ) -> Result<(), Status> {
        Ok(())
    }

    fn table_fields(&self) -> &'static [&'static str] {
        &[]
    }

    fn provisioned_local_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn validate_table(
        &self,
        _table: &TableContract,
        _settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        Ok(())
    }

    /// The display name of the column playing `role` in a declared table.
    fn binding_column(
        &self,
        _table: &TableDeclaration,
        _role: super::ModuleColumnRole,
    ) -> Result<Option<String>, Status> {
        Ok(None)
    }

    /// Columns of a stored table this module generated without provenance on
    /// the column rows, so export can declare what generated them.
    fn fold_columns(&self, _table: &TableContract) -> Result<Vec<ColumnFold>, Status> {
        Ok(Vec::new())
    }

    /// Whether creating `later` needs `earlier` created first for a reason
    /// other than a link, such as a catalogue this module registers.
    fn creates_before(&self, _earlier: &TableDeclaration, _later: &TableDeclaration) -> bool {
        false
    }

    /// The accounting currency the settings set; only an accounting engine reports one.
    fn accounting_currency(
        &self,
        _settings: &BlueprintSettings,
    ) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
        Ok(None)
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status>;

    fn normalize(&self, settings: BlueprintSettings) -> Result<BlueprintSettings, Status> {
        Ok(settings)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status>;

    async fn export_table(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        Ok(BlueprintSettings::new())
    }

    async fn table_dependencies(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _schema_id: i64,
        _table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        Ok(Vec::new())
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<Self::ImportOperation>>, Status>;
}

impl ProfileBlueprint for () {
    type ImportOperation = NoBlueprintOperation;
    fn fields(&self) -> &'static [&'static str] {
        &[]
    }
    fn validate(&self, _settings: &BlueprintSettings) -> Result<(), Status> {
        Ok(())
    }
    async fn export(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _schema_id: i64,
        _table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        Ok(BlueprintSettings::new())
    }
    async fn plan(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _context: &BlueprintPlanContext<'_>,
        _settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<Self::ImportOperation>>, Status> {
        Ok(Vec::new())
    }
}
