//! Only an explicit shared declaration enters this path. An owner creates a
//! complete table. A consumer can append plain fields to a registered owner.
use super::*;
use common::blueprint::SharedTable;
use shared_catalog::{Catalog, Column};

mod references;
pub(super) use references::planning_tables;

#[derive(Serialize)]
pub(super) struct Existing {
    pub(super) id: i64,
    schema_id: Option<i64>,
    catalog: Catalog,
    before: TableDeclaration,
    additions: Vec<ColumnDeclaration>,
    base: Vec<ColumnDeclaration>,
}

fn conflict(detail: impl Into<String>) -> TableImportOperation {
    TableImportOperation::Conflict {
        detail: detail.into(),
        differences: None,
    }
}

fn column_conflict(name: &str, detail: &str) -> TableImportOperation {
    TableImportOperation::Conflict {
        detail: format!("Shared column '{name}' {detail}"),
        differences: Some(BlueprintTableDifferences {
            changed_columns: vec![BlueprintColumnDifference {
                column: name.into(),
                other_settings_differ: true,
                ..Default::default()
            }],
            ..Default::default()
        }),
    }
}

fn column<'a>(catalog: &'a Catalog, name: &str) -> Option<&'a Column> {
    let key = canonical_alias(name);
    catalog
        .columns
        .iter()
        .find(|field| canonical_alias(&field.display_name) == key)
}

fn required_column<'a>(catalog: &'a Catalog, name: &str) -> Result<&'a Column, Status> {
    column(catalog, name)
        .ok_or_else(|| Status::failed_precondition(format!("Missing shared column '{name}'")))
}

fn valid_aliases(catalog: &Catalog) -> Result<(), TableImportOperation> {
    let mut keys = HashSet::new();
    for field in &catalog.columns {
        if !keys.insert(canonical_alias(&field.display_name)) {
            return Err(column_conflict(
                &field.display_name,
                "has an ambiguous alias",
            ));
        }
        if let Some(identity) = &field.identity {
            if field.display_name != identity.portable_name
                || canonical_alias(&field.display_name) != identity.canonical_name
            {
                return Err(column_conflict(
                    &identity.portable_name,
                    "was renamed, review the shared contract",
                ));
            }
        }
    }
    Ok(())
}

fn normalize_order(table: &mut TableDeclaration) {
    table
        .columns
        .sort_by_key(|item| canonical_alias(&item.name));
    table.hidden_from_forms.sort();
}

fn stored_base(
    actual: &TableDeclaration,
    catalog: &Catalog,
) -> Result<TableDeclaration, TableImportOperation> {
    let mut stored = actual.clone();
    for item in &stored.columns {
        let Some(field) = column(catalog, &item.name) else {
            return Err(column_conflict(&item.name, "has no catalog identity"));
        };
        let owned = field
            .identity
            .as_ref()
            .is_some_and(|identity| identity.base);
        if !owned && (!field.eligible || !item.is_shared_extension_column()) {
            return Err(column_conflict(&item.name, "is not a plain optional extra"));
        }
    }
    stored.columns.retain(|item| {
        column(catalog, &item.name)
            .and_then(|field| field.identity.as_ref())
            .is_some_and(|identity| identity.base)
    });
    normalize_order(&mut stored);
    Ok(stored)
}

// Hash the resolved settings read from storage, including generated column
// identities. New optional fields and changes in physical order are immaterial.
fn signature(base: &TableDeclaration, fields: impl Iterator<Item = i64>) -> Result<String, Status> {
    let ids = fields.collect::<BTreeSet<_>>();
    Ok(sha256_hex(
        &serde_json::to_vec(&(base, ids)).map_err(crate::error::internal)?,
    ))
}

fn compare_base(
    table: &TableDeclaration,
    stored: &TableDeclaration,
    tables: &[TableDeclaration],
) -> Result<(), TableImportOperation> {
    let mut expected = with_resolved_currencies(&without_child_presentation(table, tables), stored);
    expected.shared = None;
    expected.create = false;
    normalize_order(&mut expected);
    if expected.ui_helper.canonical_eq(&stored.ui_helper) {
        expected.ui_helper = stored.ui_helper.clone();
    }
    if &expected != stored {
        return Err(TableImportOperation::Conflict {
            detail: declaration_difference(&expected, stored),
            differences: Some(table_differences(&expected, stored)),
        });
    }
    Ok(())
}

fn extension_delta(
    table: &TableDeclaration,
    actual: &TableDeclaration,
    catalog: &Catalog,
    children: &HashSet<String>,
) -> Result<Vec<ColumnDeclaration>, TableImportOperation> {
    let mut additions = Vec::new();
    for item in &table.columns {
        let key = canonical_alias(&item.name);
        if children.contains(&key) {
            return Err(column_conflict(
                &item.name,
                "collides with a child reference",
            ));
        }
        let Some(field) = column(catalog, &item.name) else {
            additions.push(item.clone());
            continue;
        };
        let Some(identity) = &field.identity else {
            return Err(column_conflict(
                &item.name,
                "already exists without a shared field identity",
            ));
        };
        if identity.base || identity.portable_name != item.name {
            return Err(column_conflict(
                &item.name,
                "collides with a different declaration",
            ));
        }
        let stored = actual
            .columns
            .iter()
            .find(|stored| canonical_alias(&stored.name) == key);
        if stored != Some(item) {
            let mut matching = table.clone();
            matching.columns = stored.into_iter().cloned().collect();
            let mut requested = table.clone();
            requested.columns = vec![item.clone()];
            return Err(TableImportOperation::Conflict {
                detail: format!("Shared column '{}' has a different definition", item.name),
                differences: Some(table_differences(&requested, &matching)),
            });
        }
    }
    Ok(additions)
}

// None lets a *new base* go through the ordinary creation and name-reservation checks.
pub(super) async fn plan(
    tx: &mut Transaction<'_, Postgres>,
    table: &TableDeclaration,
    shared: &SharedTable,
    existing: Option<i64>,
    schema_id: Option<i64>,
    tables: &[TableDeclaration],
) -> Result<Option<TableImportOperation>, Status> {
    if table.root_table.is_some() || is_provisioned_profile_system_table(true, &table.name) {
        return Ok(Some(conflict(
            "Shared contracts require an independent dynamic global table",
        )));
    }
    let owner = shared_catalog::owner(tx, shared.contract()).await?;
    if owner.is_some() && owner != existing {
        return Ok(Some(conflict(
            "The shared contract belongs to another table or a deleted definition",
        )));
    }
    let Some(id) = existing else {
        return Ok(shared
            .is_extension()
            .then(|| conflict("Import the shared base into global before this extension")));
    };
    let catalog = match shared_catalog::load(tx, id).await {
        Ok(value) => value,
        Err(error) if error.code() == tonic::Code::FailedPrecondition => {
            return Ok(Some(conflict(error.message())));
        }
        Err(error) => return Err(error),
    };
    if catalog.contract.is_none() {
        return Ok(Some(conflict(
            "Existing global table is not registered for this contract. Explicit owner approval is required",
        )));
    }
    if owner != existing || catalog.contract.as_deref() != Some(shared.contract()) {
        return Ok(Some(conflict(
            "The global table has a different shared contract",
        )));
    }
    if let Err(problem) = valid_aliases(&catalog) {
        return Ok(Some(problem));
    }
    let before = match declare_table(tx, id, false).await {
        Ok(value) => value,
        Err(error) if error.code() == tonic::Code::FailedPrecondition => {
            return Ok(Some(conflict(error.message())));
        }
        Err(error) => return Err(error),
    };
    if before.name != table.name {
        return Ok(Some(conflict(
            "The registered table name differs from the shared declaration",
        )));
    }
    let stored = match stored_base(&before, &catalog) {
        Ok(stored) => stored,
        Err(problem) => return Ok(Some(problem)),
    };
    let base_ids = catalog
        .columns
        .iter()
        .filter(|field| {
            field
                .identity
                .as_ref()
                .is_some_and(|identity| identity.base)
        })
        .map(|field| field.id)
        .collect::<BTreeSet<_>>();
    if !shared.is_extension()
        && let Err(problem) = compare_base(table, &stored, tables)
    {
        return Ok(Some(problem));
    }
    if catalog.base_sha256.as_deref()
        != Some(signature(&stored, base_ids.iter().copied())?.as_str())
    {
        return Ok(Some(TableImportOperation::Conflict {
            detail: "The registered base columns or settings changed. Review the owner contract"
                .into(),
            differences: Some(BlueprintTableDifferences {
                other_parts: vec![BlueprintTablePart::Settings as i32],
                ..Default::default()
            }),
        }));
    }
    let mut base = Vec::new();
    let additions = if shared.is_extension() {
        let children = child_references::canonical_names_on_table(&mut **tx, id).await?;
        let additions = match extension_delta(table, &before, &catalog, &children) {
            Ok(delta) => delta,
            Err(problem) => return Ok(Some(problem)),
        };
        for field in crate::catalog::repo::columns::by_table(&mut **tx, id).await? {
            if base_ids.contains(&field.id) {
                base.push(ColumnDeclaration::new(field.display_name, field.field_type));
            }
        }
        if base.is_empty() {
            return Ok(Some(conflict(
                "Shared table has no registered base columns",
            )));
        }
        additions
    } else {
        Vec::new()
    };
    Ok(Some(TableImportOperation::Shared(Box::new(Existing {
        id,
        schema_id,
        catalog,
        before,
        additions,
        base,
    }))))
}

impl Existing {
    fn membership_complete(&self, table: &TableDeclaration) -> bool {
        self.schema_id
            .and_then(|id| self.catalog.profiles.get(&id))
            .is_some_and(|ids| {
                table.columns.iter().all(|item| {
                    column(&self.catalog, &item.name).is_some_and(|field| ids.contains(&field.id))
                })
            })
    }

    pub(super) fn actions(
        &self,
        target: &str,
        table: &TableDeclaration,
        actions: &mut Vec<ActionRecord>,
    ) {
        if !table.shared.as_ref().is_some_and(SharedTable::is_extension) {
            return;
        }
        for item in &table.columns {
            let resource = format!("global/{}/column/{}", table.name, item.name);
            if self.additions.contains(item) {
                let mut add = action(
                    BlueprintActionKind::Add,
                    resource,
                    format!(
                        "append optional column '{}' ({})",
                        item.name,
                        item.field_type.as_ref().expect("validated scalar")
                    ),
                );
                add.differences = Some(BlueprintTableDifferences {
                    only_in_blueprint: vec![item.name.clone()],
                    ..Default::default()
                });
                actions.push(add);
            } else {
                actions.push(action(
                    BlueprintActionKind::Reuse,
                    resource,
                    "registered shared column matches",
                ));
            }
        }
        let (kind, detail) = if self.membership_complete(table) {
            (
                BlueprintActionKind::Reuse,
                "profile already uses these shared fields",
            )
        } else {
            (
                BlueprintActionKind::Add,
                "record shared table and field membership for this profile",
            )
        };
        actions.push(action(
            kind,
            format!("profile/{target}/shared/{}", table.name),
            detail,
        ));
    }

    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        target: &str,
        schema_id: i64,
        table: &TableDeclaration,
    ) -> Result<(), Status> {
        if !table.shared.as_ref().is_some_and(SharedTable::is_extension)
            || self.membership_complete(table)
        {
            return Ok(());
        }
        let updated;
        let catalog = if self.additions.is_empty() {
            &self.catalog
        } else {
            add_columns(tx, target, table, &self.additions, None).await?;
            updated = shared_catalog::load(tx, self.id).await?;
            for item in &self.additions {
                let field = required_column(&updated, &item.name)?;
                if !field.eligible
                    || self
                        .catalog
                        .columns
                        .iter()
                        .any(|prior| prior.id == field.id)
                {
                    return Err(Status::failed_precondition(
                        "Shared addition must create a new optional column",
                    ));
                }
                shared_catalog::claim(tx, self.id, field.id, &item.name, false).await?;
            }
            &updated
        };
        let ids = table
            .columns
            .iter()
            .map(|item| Ok(required_column(catalog, &item.name)?.id))
            .collect::<Result<Vec<_>, Status>>()?;
        shared_catalog::request(tx, self.id, schema_id, &ids).await
    }

    pub(super) async fn verify(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        id: i64,
        table: &TableDeclaration,
    ) -> Result<(), Status> {
        let failed = || {
            Status::failed_precondition(format!(
                "Unexpected change to shared table '{}'",
                table.name
            ))
        };
        let after = shared_catalog::load(tx, id).await?;
        if self.id != id
            || self.catalog.contract != after.contract
            || self.catalog.base_sha256 != after.base_sha256
            || !after.columns.starts_with(&self.catalog.columns)
            || after.columns.len() != self.catalog.columns.len() + self.additions.len()
            || valid_aliases(&after).is_err()
        {
            return Err(failed());
        }
        for (item, field) in self
            .additions
            .iter()
            .zip(&after.columns[self.catalog.columns.len()..])
        {
            if field.display_name != item.name
                || !field.eligible
                || !field
                    .identity
                    .as_ref()
                    .is_some_and(|identity| !identity.base)
            {
                return Err(failed());
            }
        }
        let mut profiles = self.catalog.profiles.clone();
        if table.shared.as_ref().is_some_and(SharedTable::is_extension) {
            let ids = profiles.entry(schema_id).or_default();
            for item in &table.columns {
                let field = required_column(&after, &item.name)?;
                if !ids.contains(&field.id) {
                    ids.push(field.id);
                }
            }
        }
        if profiles != after.profiles {
            return Err(failed());
        }
        let mut expected = self.before.clone();
        if !self.additions.is_empty() {
            expected.columns.extend_from_slice(&self.additions);
            // recipe::record_added keeps linked values after ordinary inputs.
            expected
                .columns
                .sort_by_key(|column| column.linked_value.is_some());
        }
        let actual = declare_table(tx, id, false).await?;
        if expected != actual {
            return Err(Status::failed_precondition(declaration_difference(
                &expected, &actual,
            )));
        }
        Ok(())
    }
}

pub(super) async fn register(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    owner: &SharedTable,
    table: &TableDeclaration,
) -> Result<(), Status> {
    let catalog = shared_catalog::load(tx, id).await?;
    if owner.is_extension() || catalog.contract.is_some() {
        return Err(Status::failed_precondition(
            "Only a new base can register a shared table",
        ));
    }
    let mut base = declare_table(tx, id, false).await?;
    normalize_order(&mut base);
    let digest = signature(&base, catalog.columns.iter().map(|field| field.id))?;
    shared_catalog::register(tx, id, owner.contract(), &digest).await?;
    // Generated companions of a new base also belong to that contract.
    for field in &catalog.columns {
        shared_catalog::claim(tx, id, field.id, &field.display_name, true).await?;
    }
    for item in &table.columns {
        required_column(&catalog, &item.name)?;
    }
    Ok(())
}

pub(super) async fn verify_registration(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    owner: &SharedTable,
    table: &TableDeclaration,
) -> Result<(), Status> {
    let catalog = shared_catalog::load(tx, id).await?;
    let mut base = table.clone();
    normalize_order(&mut base);
    let digest = signature(&base, catalog.columns.iter().map(|field| field.id))?;
    if catalog.contract.as_deref() != Some(owner.contract())
        || catalog.base_sha256.as_ref() != Some(&digest)
        || valid_aliases(&catalog).is_err()
        || !catalog.profiles.is_empty()
        || catalog.columns.iter().any(|field| {
            !field
                .identity
                .as_ref()
                .is_some_and(|identity| identity.base)
        })
    {
        return Err(Status::failed_precondition(format!(
            "Failed to register shared base '{}'",
            table.name
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Timing {
    MetadataOnly,
    BeforeTables,
    AfterTables,
}

pub(super) fn timing(blueprint: &Blueprint, plan: &Plan) -> Timing {
    if !plan.tables.iter().any(|operation| {
        matches!(operation,
        TableImportOperation::Shared(existing) if !existing.additions.is_empty())
    }) {
        return Timing::MetadataOnly;
    }
    // Module operations and reports can reference columns outside the
    // declaration graph. Keep their ordering conservative.
    if plan.references_additions
        || !plan.modules.is_empty()
        || !plan.module_tables.is_empty()
        || !blueprint.reports.is_empty()
    {
        Timing::BeforeTables
    } else {
        Timing::AfterTables
    }
}

pub(super) async fn apply(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    schema_id: i64,
    blueprint: &Blueprint,
    plan: &Plan,
) -> Result<(), Status> {
    for (table, operation) in blueprint.tables.iter().zip(&plan.tables) {
        if let TableImportOperation::Shared(existing) = operation {
            existing.apply(tx, target, schema_id, table).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
