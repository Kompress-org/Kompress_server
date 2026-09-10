use common::proto::komp_ac::table_definition::CatalogFeature;
use sqlx::PgExecutor;
use tonic::Status;

use crate::catalog::module_tables::table_spec::{DeletionPolicy, HistoryPolicy, StorageSpec};
use crate::table_definition::managed_table::ManagedTableKind;

pub(crate) const ALL: &[CatalogFeature] = &[
    CatalogFeature::WriteRows,
    CatalogFeature::DeleteRows,
    CatalogFeature::ArchiveRows,
    CatalogFeature::ColumnPresentation,
    CatalogFeature::ColumnRequired,
    CatalogFeature::ColumnFormVisibility,
    CatalogFeature::ColumnOptionAliases,
    CatalogFeature::RowDisplayColumns,
    CatalogFeature::Validation,
    CatalogFeature::Scripts,
    CatalogFeature::AddColumns,
    CatalogFeature::ReplaceDefinition,
    CatalogFeature::Indexes,
    CatalogFeature::DeleteTable,
    CatalogFeature::ResetModuleDefaults,
];

pub(crate) struct CatalogFeatures {
    dynamic: bool,
    bound_storage: bool,
    catalog_managed: bool,
    managed_deletion: bool,
    managed_history: bool,
    user_maintained: bool,
    write_error: Option<&'static str>,
    delete_error: Option<&'static str>,
}

impl CatalogFeatures {
    pub(crate) fn new(kind: ManagedTableKind, name: &str, storage: Option<&StorageSpec>) -> Self {
        let policy = crate::capabilities::registry().system_table_policy(name);
        Self {
            dynamic: kind == ManagedTableKind::Dynamic,
            bound_storage: storage.is_some(),
            catalog_managed: storage.is_some_and(StorageSpec::catalog_managed),
            managed_deletion: storage.is_some_and(|storage| storage.deletion == DeletionPolicy::ManagedSoftDelete),
            managed_history: storage.is_none_or(|storage| storage.history == HistoryPolicy::ManagedVersions),
            user_maintained: policy.as_ref().is_some_and(|policy| policy.user_maintained),
            write_error: policy.as_ref().and_then(|policy| policy.write_error),
            delete_error: policy.as_ref().and_then(|policy| policy.delete_error),
        }
    }

    pub(crate) fn catalog_managed(&self) -> bool {
        self.catalog_managed
    }

    pub(crate) fn supports(&self, feature: CatalogFeature) -> bool {
        match feature {
            CatalogFeature::Unspecified => false,
            CatalogFeature::ResetModuleDefaults => self.bound_storage,
            CatalogFeature::WriteRows => self.write_error.is_none() && if self.bound_storage {
                self.catalog_managed
            } else {
                self.dynamic || self.user_maintained
            },
            CatalogFeature::DeleteRows => self.delete_error.is_none() && if self.bound_storage {
                self.managed_deletion
            } else {
                self.dynamic || self.user_maintained
            },
            CatalogFeature::ArchiveRows => if self.bound_storage {
                self.managed_history && self.write_error.is_none()
            } else {
                self.dynamic
            },
            CatalogFeature::ColumnPresentation | CatalogFeature::ColumnOptionAliases => true,
            CatalogFeature::ColumnRequired | CatalogFeature::ColumnFormVisibility
            | CatalogFeature::RowDisplayColumns | CatalogFeature::Validation
            | CatalogFeature::Scripts => self.dynamic || self.catalog_managed,
            CatalogFeature::AddColumns | CatalogFeature::ReplaceDefinition
            | CatalogFeature::Indexes | CatalogFeature::DeleteTable => self.dynamic,
        }
    }

    pub(crate) fn require(&self, feature: CatalogFeature) -> Result<(), Status> {
        if self.supports(feature) {
            return Ok(());
        }
        let message = match feature {
            CatalogFeature::WriteRows | CatalogFeature::ArchiveRows => self.write_error,
            CatalogFeature::DeleteRows => self.delete_error,
            _ => None,
        };
        let fallback = match feature {
            CatalogFeature::ArchiveRows if self.bound_storage && !self.managed_history =>
                "Managed versioning is not enabled for this table",
            CatalogFeature::Validation => "This table does not support catalog validation changes",
            CatalogFeature::ResetModuleDefaults => "Only module tables have resettable defaults",
            CatalogFeature::Unspecified => "A catalog feature must be specified",
            _ => "System tables can only be modified through their dedicated backend APIs",
        };
        Err(Status::failed_precondition(message.unwrap_or(fallback)))
    }

    pub(crate) fn public_features(&self) -> Vec<i32> {
        ALL.iter().copied().filter(|feature| self.supports(*feature)).map(|feature| feature as i32).collect()
    }
}

pub(crate) async fn load(executor: impl PgExecutor<'_>, table_id: i64) -> Result<CatalogFeatures, Status> {
    let (kind, name, storage): (ManagedTableKind, String, Option<serde_json::Value>) = sqlx::query_as(
        "SELECT definition.table_kind, definition.table_name, binding.storage
         FROM table_definitions definition
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1 AND definition.deleted = FALSE",
    ).bind(table_id).fetch_optional(executor).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Table not found"))?;
    let storage = storage.map(serde_json::from_value::<StorageSpec>).transpose().map_err(crate::error::internal)?;
    Ok(CatalogFeatures::new(kind, &name, storage.as_ref()))
}

pub(crate) async fn require(executor: impl PgExecutor<'_>, table_id: i64, feature: CatalogFeature) -> Result<(), Status> {
    load(executor, table_id).await?.require(feature)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn every_public_feature_has_a_policy_and_matches_enforcement() {
        let descriptor = prost_types::FileDescriptorSet::decode(common::proto::komp_ac::FILE_DESCRIPTOR_SET).unwrap();
        let declared = descriptor.file.iter().flat_map(|file| &file.enum_type)
            .find(|item| item.name.as_deref() == Some("CatalogFeature")).unwrap();
        let mut expected: Vec<i32> = declared.value.iter().map(|value| value.number.unwrap()).filter(|value| *value != 0).collect();
        let mut actual: Vec<i32> = ALL.iter().map(|feature| *feature as i32).collect();
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected);
        let dynamic = CatalogFeatures::new(ManagedTableKind::Dynamic, "feature_fixture", None);
        let mut read_only = CatalogFeatures::new(ManagedTableKind::System, "feature_fixture", None);
        read_only.bound_storage = true;
        read_only.managed_history = false;
        assert!(read_only.supports(CatalogFeature::ResetModuleDefaults));
        assert!(!read_only.supports(CatalogFeature::ColumnRequired));
        assert!(!read_only.supports(CatalogFeature::RowDisplayColumns));
        assert!(!read_only.supports(CatalogFeature::WriteRows));
        assert!(!dynamic.supports(CatalogFeature::ResetModuleDefaults));
        let mut managed = CatalogFeatures::new(ManagedTableKind::System, "feature_fixture", None);
        managed.bound_storage = true;
        managed.catalog_managed = true;
        managed.managed_deletion = true;
        for policy in [dynamic, read_only, managed] {
            let reported = policy.public_features();
            for feature in ALL {
                assert_eq!(reported.contains(&(*feature as i32)), policy.require(*feature).is_ok());
            }
            assert!(!reported.contains(&0));
            assert!(policy.require(CatalogFeature::Unspecified).is_err());
        }
    }

    #[test]
    fn module_settings_do_not_grant_structure_changes() {
        let mut policy = CatalogFeatures::new(ManagedTableKind::System, "feature_fixture", None);
        policy.bound_storage = true;
        policy.catalog_managed = true;
        assert!(policy.catalog_managed());
        assert!(policy.supports(CatalogFeature::WriteRows));
        assert!(policy.supports(CatalogFeature::Validation));
        assert!(policy.supports(CatalogFeature::ColumnRequired));
        assert!(policy.supports(CatalogFeature::ResetModuleDefaults));
        assert!(!policy.supports(CatalogFeature::Indexes));
        assert!(!policy.supports(CatalogFeature::AddColumns));
        assert!(!policy.supports(CatalogFeature::DeleteRows));
        policy.managed_deletion = true;
        assert!(policy.supports(CatalogFeature::DeleteRows));
        policy.delete_error = Some("backend restriction");
        assert!(!policy.supports(CatalogFeature::DeleteRows));
    }

    #[test]
    fn feature_field_is_additive_for_existing_clients_and_responses() {
        use common::proto::komp_ac::table_definition::TableDetail;
        #[derive(Clone, PartialEq, prost::Message)]
        struct OldTableDetail {
            #[prost(string, tag = "1")]
            name: String,
            #[prost(bool, tag = "14")]
            catalog_managed: bool,
        }
        let current = TableDetail {
            name: "rows".into(), catalog_managed: true,
            catalog_features: vec![CatalogFeature::WriteRows as i32],
            ..Default::default()
        };
        let old = OldTableDetail::decode(current.encode_to_vec().as_slice()).unwrap();
        assert_eq!(old.name, current.name);
        assert!(old.catalog_managed);
        let decoded = TableDetail::decode(old.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.catalog_managed);
        assert!(decoded.catalog_features.is_empty());
        let mut old_json = serde_json::to_value(&current).unwrap();
        old_json.as_object_mut().unwrap().remove("catalog_features");
        let decoded: TableDetail = serde_json::from_value(old_json).unwrap();
        assert!(decoded.catalog_managed);
        assert!(decoded.catalog_features.is_empty());
    }
}
