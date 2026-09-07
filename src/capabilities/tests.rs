use std::sync::Mutex;

use common::proto::komp_ac::table_definition::PostTableDefinitionRequest;
use tonic::{Code, Status};

use super::{Capability, CapabilityRegistry, Extensions};

#[test]
fn manual_index_policy_preserves_existing_indexes_without_permitting_new_ones() {
    use super::ManualIndexPolicy;
    assert!(ManualIndexPolicy::Allowed.allows(false));
    assert!(ManualIndexPolicy::Allowed.allows(true));
    assert!(!ManualIndexPolicy::ExistingOnly.allows(false));
    assert!(ManualIndexPolicy::ExistingOnly.allows(true));
    assert!(!ManualIndexPolicy::Forbidden.allows(false));
    assert!(!ManualIndexPolicy::Forbidden.allows(true));
    assert!(ManualIndexPolicy::Forbidden > ManualIndexPolicy::ExistingOnly);
    assert!(ManualIndexPolicy::ExistingOnly > ManualIndexPolicy::Allowed);
}

#[test]
fn registered_column_roles_require_unique_names_and_an_owned_column_type() {
    use super::ColumnRole;
    use crate::column_types::registry::ColumnTypeSpec;

    struct Roles {
        id: &'static str,
        types: &'static [ColumnTypeSpec],
        roles: &'static [ColumnRole],
    }
    impl Capability for Roles {
        fn id(&self) -> &'static str { self.id }
        fn column_types(&self) -> &'static [ColumnTypeSpec] { self.types }
        fn column_roles(&self) -> &'static [ColumnRole] { self.roles }
    }
    let first = Roles {
        id: "first", types: &[ColumnTypeSpec::compound("first_type")],
        roles: &[ColumnRole { name: "shared", field_type: "first_type" }],
    };
    let second = Roles {
        id: "second", types: &[ColumnTypeSpec::compound("second_type")],
        roles: &[ColumnRole { name: "shared", field_type: "second_type" }],
    };
    assert_eq!(CapabilityRegistry::new(&[&first]).column_role("shared").unwrap().field_type, "first_type");
    assert!(CapabilityRegistry::new(&[&first, &second]).validate().is_err());
    let unowned = Roles { id: "unowned", types: &[], roles: first.roles };
    assert!(CapabilityRegistry::new(&[&unowned]).validate().is_err());
    assert!(CapabilityRegistry::new(&[&first]).column_role("missing").is_err());
}

struct Module<'a> {
    name: &'static str,
    operations: &'static [&'static str],
    calls: &'a Mutex<Vec<&'static str>>,
    fail: bool,
}

impl Capability for Module<'_> {
    fn id(&self) -> &'static str {
        self.name
    }

    fn operations(&self) -> &'static [&'static str] {
        self.operations
    }

    fn prepare_definition(
        &self,
        request: &mut PostTableDefinitionRequest,
        _global: bool,
        _state: &mut Extensions,
    ) -> Result<(), Status> {
        self.calls.lock().unwrap().push(self.name);
        if self.fail {
            return Err(Status::failed_precondition("Domain rejected definition"));
        }
        request.row_display_columns.push(self.name.to_string());
        Ok(())
    }
}

#[test]
fn registration_is_unambiguous_before_any_module_executes() {
    let calls = Mutex::new(Vec::new());
    let first = Module {
        name: "inventory",
        operations: &["receive"],
        calls: &calls,
        fail: false,
    };
    let duplicate = Module {
        name: "inventory",
        operations: &[],
        calls: &calls,
        fail: false,
    };
    let entries: [&dyn Capability; 2] = [&first, &duplicate];
    let registry = CapabilityRegistry::new(&entries);
    let error = registry
        .prepare_definition(&mut PostTableDefinitionRequest::default(), false)
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(calls.lock().unwrap().is_empty());

    let duplicate_operation = Module {
        name: "inventory",
        operations: &["receive", "receive"],
        calls: &calls,
        fail: false,
    };
    assert!(
        CapabilityRegistry::new(&[&duplicate_operation])
            .validate()
            .is_err()
    );
    let invalid = Module {
        name: "Invalid ID",
        operations: &[],
        calls: &calls,
        fail: false,
    };
    assert!(CapabilityRegistry::new(&[&invalid]).validate().is_err());
}

#[test]
fn a_domain_rejection_stops_later_hooks_and_preserves_the_error() {
    let calls = Mutex::new(Vec::new());
    let first = Module {
        name: "first",
        operations: &[],
        calls: &calls,
        fail: false,
    };
    let reject = Module {
        name: "reject",
        operations: &[],
        calls: &calls,
        fail: true,
    };
    let last = Module {
        name: "last",
        operations: &[],
        calls: &calls,
        fail: false,
    };
    let entries: [&dyn Capability; 3] = [&first, &reject, &last];
    let mut request = PostTableDefinitionRequest::default();
    let error = CapabilityRegistry::new(&entries)
        .prepare_definition(&mut request, false)
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.message(), "Domain rejected definition");
    assert_eq!(*calls.lock().unwrap(), vec!["first", "reject"]);
    assert_eq!(request.row_display_columns, vec!["first"]);
}

#[test]
fn operation_names_are_scoped_to_their_domain() {
    let calls = Mutex::new(Vec::new());
    let stock = Module {
        name: "stock",
        operations: &["close"],
        calls: &calls,
        fail: false,
    };
    let books = Module {
        name: "books",
        operations: &["close"],
        calls: &calls,
        fail: false,
    };
    let entries: [&dyn Capability; 2] = [&stock, &books];
    let registry = CapabilityRegistry::new(&entries);
    assert_eq!(
        registry.operation_owner("stock", "close").unwrap().id(),
        "stock"
    );
    assert_eq!(
        registry.operation_owner("books", "close").unwrap().id(),
        "books"
    );
    assert!(
        matches!(registry.operation_owner("stock", "missing"), Err(error) if error.code() == Code::NotFound)
    );
    assert!(
        matches!(registry.operation_owner("missing", "close"), Err(error) if error.code() == Code::NotFound)
    );
}

#[test]
fn domain_state_is_typed_and_request_local() {
    struct Stock(i64);
    struct Books(i64);
    let mut state = Extensions::default();
    state.insert(Stock(4));
    state.insert(Books(9));
    state.get_mut::<Stock>().unwrap().0 += 1;
    assert_eq!(state.get::<Stock>().unwrap().0, 5);
    assert_eq!(state.get::<Books>().unwrap().0, 9);
    assert!(Extensions::default().get::<Stock>().is_none());
}

#[test]
fn domain_type_registration_cannot_replace_platform_storage_types() {
    use crate::column_types::registry::ColumnTypeSpec;

    struct DomainType;
    impl Capability for DomainType {
        fn id(&self) -> &'static str { "inventory" }
        fn column_types(&self) -> &'static [ColumnTypeSpec] {
            &[ColumnTypeSpec::declarable("text")]
        }
    }
    assert!(matches!(CapabilityRegistry::new(&[&DomainType]).validate(), Err(error) if error.code() == Code::FailedPrecondition));
}

#[test]
fn independently_registered_types_are_discoverable_without_core_catalog_changes() {
    use crate::column_types::registry::ColumnTypeSpec;

    struct StockKeepingUnit;
    impl Capability for StockKeepingUnit {
        fn id(&self) -> &'static str { "inventory" }
        fn column_types(&self) -> &'static [ColumnTypeSpec] {
            &[ColumnTypeSpec::declarable("sku")]
        }
        fn storage_type(&self, field_type: &str) -> Option<&'static str> {
            (field_type == "sku").then_some("TEXT")
        }
    }
    let entries: [&dyn Capability; 1] = [&StockKeepingUnit];
    let registry = CapabilityRegistry::new(&entries);
    registry.validate().unwrap();
    assert_eq!(registry.column_types().map(|spec| spec.name).collect::<Vec<_>>(), ["sku"]);
    assert_eq!(registry.storage_type("sku"), Some("TEXT"));
    assert_eq!(registry.storage_type("unknown"), None);
}

#[test]
fn prepared_index_projections_stop_at_the_first_error() {
    use std::collections::HashMap;
    use std::sync::Arc;
    use crate::catalog::row_data::PhysicalRow;
    use super::{IndexProjection, IndexProjections};

    struct Projection(Arc<Mutex<Vec<i64>>>, bool);
    impl IndexProjection for Projection {
        fn apply(&self, row_id: i64, row: &mut PhysicalRow<serde_json::Value>) -> Result<(), Status> {
            self.0.lock().unwrap().push(row_id);
            assert!(row.contains_key("7"));
            if self.1 {
                return Err(Status::failed_precondition("Invalid domain reference"));
            }
            Ok(())
        }
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    let projections = IndexProjections(vec![
        Box::new(Projection(calls.clone(), false)),
        Box::new(Projection(calls.clone(), true)),
        Box::new(Projection(calls.clone(), false)),
    ]);
    let mut row = PhysicalRow::from_storage(HashMap::from([("7".to_string(), serde_json::json!(42))]));
    let error = projections.apply(19, &mut row).unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.message(), "Invalid domain reference");
    assert_eq!(*calls.lock().unwrap(), [19, 19]);
}

#[test]
fn system_table_registration_has_one_owner() {
    struct Domain(&'static str);
    impl Capability for Domain {
        fn id(&self) -> &'static str { self.0 }
        fn system_tables(&self) -> &'static [super::SystemTablePolicy] {
            &[super::SystemTablePolicy {
                name: "stock_movements",
                user_maintained: false,
                write_error: None,
                delete_error: None,
            }]
        }
    }
    let entries: [&dyn Capability; 2] = [&Domain("inventory"), &Domain("warehouse")];
    assert!(CapabilityRegistry::new(&entries).validate().is_err());
}
