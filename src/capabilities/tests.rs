use std::sync::Mutex;

use common::proto::komp_ac::table_definition::PostTableDefinitionRequest;
use tonic::{Code, Status};

use super::{Capability, CapabilityRegistry, Extensions};

pub(super) struct Empty;
impl Capability for Empty {
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();

    fn id(&self) -> &'static str { "empty_test_module" }
}

#[tokio::test]
async fn concrete_async_dispatch_is_send_ordered_and_stops_on_error() {
    struct First<'a> { calls: &'a Mutex<Vec<u8>>, reject: bool }
    struct Second<'a> { calls: &'a Mutex<Vec<u8>> }
    impl Capability for First<'_> {
        type ValueBinding = ();
        type IndexProjection = ();
        type PublicProjection = ();

        fn id(&self) -> &'static str { "first" }
        async fn authorize_structured_search(
            &self, _pool: &sqlx::PgPool, _role: &str,
            _profile_name: &str, _table_name: &str,
        ) -> Result<bool, Status> {
            std::future::ready(()).await;
            self.calls.lock().unwrap().push(1);
            if self.reject { return Err(Status::permission_denied("first rejected")); }
            Ok(false)
        }
    }
    impl Capability for Second<'_> {
        type ValueBinding = ();
        type IndexProjection = ();
        type PublicProjection = ();

        fn id(&self) -> &'static str { "second" }
        async fn authorize_structured_search(
            &self, _pool: &sqlx::PgPool, _role: &str,
            _profile_name: &str, _table_name: &str,
        ) -> Result<bool, Status> {
            std::future::ready(()).await;
            self.calls.lock().unwrap().push(2);
            Ok(true)
        }
    }
    fn require_send<T: Send>(value: T) -> T { value }

    // Lazy construction supplies the context without opening a database connection.
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/unused").unwrap();
    let calls = Mutex::new(Vec::new());
    let first = First { calls: &calls, reject: false };
    let second = Second { calls: &calls };
    let registry = CapabilityRegistry::new(&first, &second);
    assert!(require_send(registry.authorize_structured_search(&pool, "role", "profile", "table")).await.unwrap());
    assert_eq!(*calls.lock().unwrap(), vec![1, 2]);
    calls.lock().unwrap().clear();

    let reject = First { calls: &calls, reject: true };
    let registry = CapabilityRegistry::new(&reject, &second);
    let error = require_send(registry.authorize_structured_search(&pool, "role", "profile", "table")).await.unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    assert_eq!(error.message(), "first rejected");
    assert_eq!(*calls.lock().unwrap(), vec![1]);
}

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
        type ValueBinding = ();
        type IndexProjection = ();
        type PublicProjection = ();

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
    assert_eq!(CapabilityRegistry::new(&first, &Empty).column_role("shared").unwrap().field_type, "first_type");
    assert!(CapabilityRegistry::new(&first, &second).validate().is_err());
    let unowned = Roles { id: "unowned", types: &[], roles: first.roles };
    assert!(CapabilityRegistry::new(&unowned, &Empty).validate().is_err());
    assert!(CapabilityRegistry::new(&first, &Empty).column_role("missing").is_err());
}

struct Module<'a> {
    name: &'static str,
    operations: &'static [&'static str],
    calls: &'a Mutex<Vec<&'static str>>,
    fail: bool,
}

impl Capability for Module<'_> {
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();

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
    let registry = CapabilityRegistry::new(&first, &duplicate);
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
        CapabilityRegistry::new(&duplicate_operation, &Empty)
            .validate()
            .is_err()
    );
    let invalid = Module {
        name: "Invalid ID",
        operations: &[],
        calls: &calls,
        fail: false,
    };
    assert!(CapabilityRegistry::new(&invalid, &Empty).validate().is_err());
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
    let mut request = PostTableDefinitionRequest::default();
    let error = CapabilityRegistry::new(&first, &reject)
        .prepare_definition(&mut request, false)
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.message(), "Domain rejected definition");
    assert_eq!(*calls.lock().unwrap(), vec!["first", "reject"]);
    assert_eq!(request.row_display_columns, vec!["first"]);
    calls.lock().unwrap().clear();
    let error = CapabilityRegistry::new(&reject, &last)
        .prepare_definition(&mut PostTableDefinitionRequest::default(), false).unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(*calls.lock().unwrap(), vec!["reject"]);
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
    let registry = CapabilityRegistry::new(&stock, &books);
    assert_eq!(
        registry.operation_owner("stock", "close").unwrap(),
        "stock"
    );
    assert_eq!(
        registry.operation_owner("books", "close").unwrap(),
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
        type ValueBinding = ();
        type IndexProjection = ();
        type PublicProjection = ();

        fn id(&self) -> &'static str { "inventory" }
        fn column_types(&self) -> &'static [ColumnTypeSpec] {
            &[ColumnTypeSpec::declarable("text")]
        }
    }
    assert!(matches!(CapabilityRegistry::new(&DomainType, &Empty).validate(), Err(error) if error.code() == Code::FailedPrecondition));
}

#[test]
fn independently_registered_types_are_discoverable_without_core_catalog_changes() {
    use crate::column_types::registry::ColumnTypeSpec;

    struct StockKeepingUnit;
    impl Capability for StockKeepingUnit {
        type ValueBinding = ();
        type IndexProjection = ();
        type PublicProjection = ();

        fn id(&self) -> &'static str { "inventory" }
        fn column_types(&self) -> &'static [ColumnTypeSpec] {
            &[ColumnTypeSpec::declarable("sku")]
        }
        fn storage_type(&self, field_type: &str) -> Option<&'static str> {
            (field_type == "sku").then_some("TEXT")
        }
    }
    let registry = CapabilityRegistry::new(&StockKeepingUnit, &Empty);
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
    struct SecondProjection(Projection);
    impl IndexProjection for SecondProjection {
        fn apply(&self, row_id: i64, row: &mut PhysicalRow<serde_json::Value>) -> Result<(), Status> {
            self.0.apply(row_id, row)
        }
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    let projections = IndexProjections::new(vec![
        Projection(calls.clone(), false),
        Projection(calls.clone(), true),
        Projection(calls.clone(), false),
    ], vec![SecondProjection(Projection(calls.clone(), false))]);
    let mut row = PhysicalRow::from_storage(HashMap::from([("7".to_string(), serde_json::json!(42))]));
    let error = projections.apply(19, &mut row).unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.message(), "Invalid domain reference");
    assert_eq!(*calls.lock().unwrap(), [19, 19]);
    calls.lock().unwrap().clear();

    let projections = IndexProjections::new(
        vec![Projection(calls.clone(), false)],
        vec![
            SecondProjection(Projection(calls.clone(), true)),
            SecondProjection(Projection(calls.clone(), false)),
        ],
    );
    let error = projections.apply(23, &mut row).unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(*calls.lock().unwrap(), [23, 23]);
}

#[tokio::test]
async fn prepared_value_bindings_preserve_order_fallback_and_errors_after_cloning() {
    use std::collections::HashMap;
    use serde_json::{Map, Value, json};
    use sqlx::PgPool;
    use super::{ValueBinding, ValueBindings};

    struct First(bool);
    impl ValueBinding for First {
        fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
            if name == "stored" { "first" } else { name }
        }

        async fn expose_output(&self, _pool: &PgPool, _profile: &str, _id: i64, data: &mut HashMap<String, String>) -> Result<(), Status> {
            data.entry("calls".to_string()).or_default().push_str("first;");
            if self.0 { return Err(Status::failed_precondition("binding rejected")); }
            Ok(())
        }

        async fn expose_search_output(&self, _pool: &PgPool, _profile: &str, data: &mut Map<String, Value>) -> Result<Option<String>, Status> {
            data.insert("first".to_string(), json!(true));
            Ok(Some("first".to_string()))
        }
    }

    struct Second;
    impl ValueBinding for Second {
        fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
            if name == "first" { "second" } else { name }
        }

        async fn expose_output(&self, _pool: &PgPool, _profile: &str, _id: i64, data: &mut HashMap<String, String>) -> Result<(), Status> {
            data.entry("calls".to_string()).or_default().push_str("second;");
            Ok(())
        }

        async fn expose_search_output(&self, _pool: &PgPool, _profile: &str, data: &mut Map<String, Value>) -> Result<Option<String>, Status> {
            assert_eq!(data.get("first"), Some(&json!(true)));
            data.insert("second".to_string(), json!(true));
            Ok(Some("second".to_string()))
        }
    }

    fn require_send<T: Send>(value: T) -> T { value }

    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/unused").unwrap();
    let original = ValueBindings::new(vec![First(false)], vec![Second]);
    let bindings = original.clone();
    drop(original);
    assert_eq!(bindings.expose_name("stored"), "second");
    assert_eq!(bindings.expose_name("unrelated"), "unrelated");
    let mut data = HashMap::new();
    require_send(bindings.expose_output(&pool, "profile", 1, &mut data)).await.unwrap();
    assert_eq!(data["calls"], "first;second;");
    let mut search = Map::new();
    let fallback = require_send(bindings.expose_search_output(&pool, "profile", &mut search)).await.unwrap();
    assert_eq!(fallback.as_deref(), Some("first"));
    assert_eq!(search.get("second"), Some(&json!(true)));

    let rejecting = ValueBindings::new(vec![First(false), First(true), First(false)], vec![Second]);
    data.clear();
    let error = require_send(rejecting.expose_output(&pool, "profile", 1, &mut data)).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(data["calls"], "first;first;");
}

#[test]
fn prepared_public_projections_compose_display_columns_and_stop_on_error() {
    use serde_json::{Value, json};
    use super::{PublicProjection, PublicProjections};

    struct First(bool);
    impl PublicProjection for First {
        fn apply(&self, _row_id: i64, output: &mut Value) -> Result<(), Status> {
            output["first"] = json!(true);
            if self.0 { return Err(Status::failed_precondition("projection rejected")); }
            Ok(())
        }

        fn row_display_columns(&self, _columns: &[String]) -> Option<Vec<String>> {
            Some(vec!["first".to_string()])
        }
    }

    struct Second;
    impl PublicProjection for Second {
        fn apply(&self, _row_id: i64, output: &mut Value) -> Result<(), Status> {
            assert_eq!(output["first"], json!(true));
            output["second"] = json!(true);
            Ok(())
        }

        fn row_display_columns(&self, columns: &[String]) -> Option<Vec<String>> {
            Some(columns.iter().cloned().chain(["second".to_string()]).collect())
        }
    }

    let projections = PublicProjections::new(vec![First(false)], vec![Second]);
    let mut output = json!({});
    projections.apply(1, &mut output).unwrap();
    assert_eq!(output, json!({"first": true, "second": true}));
    assert_eq!(projections.row_display_columns(&["original".to_string()]), ["first", "second"]);

    let rejecting = PublicProjections::new(vec![First(true)], vec![Second]);
    let mut output = json!({});
    assert_eq!(rejecting.apply(1, &mut output).unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(output, json!({"first": true}));
}

#[test]
fn system_table_registration_has_one_owner() {
    struct Domain(&'static str);
    impl Capability for Domain {
        type ValueBinding = ();
        type IndexProjection = ();
        type PublicProjection = ();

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
    assert!(CapabilityRegistry::new(&Domain("inventory"), &Domain("warehouse")).validate().is_err());
}
