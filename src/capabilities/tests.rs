use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest};
use common::field_type::{AccountingField, FieldType};
use tonic::Code;

use super::{CapabilityRegistry, registry};

#[test]
fn selection_preserves_registration_order_and_rejects_unknown_or_duplicate_ids() {
    let installed = registry();
    installed.validate().unwrap();
    let selected = installed
        .selected(&["exchange_rates".into(), "accounting".into()])
        .unwrap();
    assert_eq!(selected.ids(), ["accounting", "exchange_rates"]);
    assert!(installed.selected(&[]).unwrap().ids().is_empty());
    assert_eq!(
        installed
            .selected(&["missing".into()])
            .err()
            .unwrap()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        installed
            .selected(&["accounting".into(), "accounting".into()])
            .err()
            .unwrap()
            .code(),
        Code::InvalidArgument
    );
}

#[test]
fn every_module_titles_its_tables_in_every_language() {
    let mut groups = std::collections::HashMap::new();
    for module in registry().entries {
        let group = module.table_group().to_proto();
        for language in ["sk", "cs", "hu"] {
            assert!(group.translations.contains_key(language), "{} {language}", module.id());
        }
        let known = groups.entry(group.id.clone()).or_insert_with(|| group.clone());
        assert_eq!(*known, group, "{}", module.id());
    }
}

#[test]
fn accounting_engines_are_individually_selectable_and_mutually_exclusive() {
    let installed = registry();
    for engine in ["accounting", "single_entry_accounting"] {
        let selected = installed.selected(&[engine.into()]).unwrap();
        assert_eq!(selected.ids(), [engine]);
        assert_eq!(
            selected.entries[0].exclusive_roles(),
            &[common::proto::kompress::table_definition::ModuleRole::AccountingEngine]
        );
    }
    assert_eq!(
        installed
            .selected(&["accounting".into(), "single_entry_accounting".into()])
            .err()
            .unwrap()
            .code(),
        Code::FailedPrecondition
    );
    let single = installed
        .selected(&["single_entry_accounting".into()])
        .unwrap();
    assert!(
        single.validate_field_types([&FieldType::Accounting(AccountingField::Account)]).is_err()
    );
    assert!(
        single
            .system_table_policy("se_postings")
            .is_some()
    );
    assert!(single.system_table_policy("journal_books").is_none());
    let accounting = installed.selected(&["accounting".into()]).unwrap();
    for name in ["name", "tax_point_date", "account", "debit", "credit"] {
        let role = super::contracts::ModuleColumnRole::new("accounting", name).unwrap();
        assert_eq!(accounting.column_role(role).unwrap().role, role);
        assert_eq!(
            single.column_role(role).err().unwrap().code(),
            Code::InvalidArgument
        );
    }
    let inventory = installed
        .selected(&[
            "single_entry_accounting".into(),
            "inventory_valuation".into(),
        ])
        .unwrap();
    assert!(inventory.inventory_accounting_provider().unwrap().is_none());
}

#[test]
fn inventory_book_access_uses_the_selected_accounting_provider() {
    let installed = registry();
    assert!(
        installed
            .selected(&["inventory_valuation".into()])
            .unwrap()
            .inventory_accounting_provider()
            .unwrap()
            .is_none()
    );
    let selected = installed
        .selected(&["inventory_valuation".into(), "accounting".into()])
        .unwrap();
    assert_eq!(
        selected.inventory_accounting_engine().unwrap().id(),
        "accounting"
    );
    let inventory = installed.selected(&["inventory_valuation".into()]).unwrap();
    assert!(
        !inventory
            .column_types()
            .any(|column| column.kind == FieldType::Accounting(AccountingField::InventoryAccountRef))
    );
    assert!(
        selected
            .column_types()
            .any(|column| column.kind == FieldType::Accounting(AccountingField::InventoryAccountRef))
    );
}

#[test]
fn selected_registry_outlives_source_and_keeps_registration_order() {
    let selected = {
        let installed = registry();
        installed
            .selected(&["exchange_rates".into(), "accounting".into()])
            .unwrap()
    };
    assert_eq!(selected.ids(), ["accounting", "exchange_rates"]);
    selected.validate().unwrap();
    assert_eq!(selected.currency_conversion().unwrap().0, "exchange_rates");
    assert_eq!(
        selected
            .operation_owner("accounting", "close_journal")
            .unwrap(),
        "accounting"
    );
    assert_eq!(
        selected
            .selected(&["documents_text".into()])
            .err()
            .unwrap()
            .code(),
        Code::FailedPrecondition,
    );
}

#[test]
fn owned_blueprints_preserve_module_dispatch_after_registry_is_dropped() {
    let blueprints: Vec<_> = {
        let installed = registry();
        installed.blueprints().collect()
    };
    let fields: Vec<_> = blueprints
        .iter()
        .map(|blueprint| blueprint.fields())
        .collect();
    assert_eq!(
        fields,
        vec![
            &["sales_rules"][..],
            &["pricing"][..],
            &["accounting_currency"][..],
            &["single_entry_accounting"][..],
            &[
                "enabled_rate_sources",
                "foreign_currency_sources",
                "foreign_currency_defaults"
            ][..],
            &["documents_typst"][..],
            &["documents_text"][..],
            &["xml_mappings"][..],
            &["einvoicing"][..],
        ]
    );
}

#[test]
fn duplicate_registration_is_rejected_before_hooks_execute() {
    let installed = registry();
    let duplicate = CapabilityRegistry::new(vec![installed.entries[0], installed.entries[0]]);
    let mut request = TableDefinitionRequest::default();
    assert_eq!(
        duplicate
            .prepare_definition(&mut request, false)
            .err()
            .unwrap()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(request, TableDefinitionRequest::default());
}

#[test]
fn disabled_modules_cannot_supply_definitions_operations_or_roles() {
    let empty = registry().selected(&[]).unwrap();
    let request = TableDefinitionRequest {
        columns: vec![ColumnDeclaration {
            name: "account".into(),
            field_type: FieldType::Accounting(AccountingField::Account),
            ..ColumnDeclaration::new("", FieldType::Text)
        }],
        ..Default::default()
    };
    let required = registry().definition_modules(&request);
    assert_eq!(required, ["accounting"]);
    assert!(empty.require_modules(&required).is_err());
    assert!(empty.validate_declarations(&request.columns).is_err());
    assert!(
        empty.validate_field_types([&FieldType::Accounting(AccountingField::Account)]).is_err()
    );
    empty.validate_field_types([&FieldType::Text, &FieldType::Int]).unwrap();
    assert!(
        empty
            .operation_owner("accounting", "close_journal")
            .is_err()
    );
    assert!(
        empty
            .column_role(super::contracts::ModuleColumnRole::new("accounting", "account").unwrap())
            .is_err()
    );
    let accounting = registry().selected(&["accounting".into()]).unwrap();
    accounting.require_modules(&required).unwrap();
    assert_eq!(
        accounting
            .operation_owner("accounting", "close_journal")
            .unwrap(),
        "accounting"
    );
    assert!(accounting.operation_owner("accounting", "missing").is_err());
}

#[test]
fn field_dependencies_are_enforced_from_module_metadata() {
    let installed = registry();
    let accounting = installed.selected(&["accounting".into()]).unwrap();
    let conversion = installed
        .selected(&["accounting".into(), "exchange_rates".into()])
        .unwrap();
    accounting.validate_field_types([&FieldType::Accounting(AccountingField::Account)]).unwrap();
    for field_type in [
        FieldType::Accounting(AccountingField::AccountCurrency),
        FieldType::Accounting(AccountingField::RevaluationGain),
        FieldType::Accounting(AccountingField::RevaluationMode),
    ] {
        assert_eq!(
            accounting
                .validate_field_types([&field_type])
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        conversion.validate_field_types([&field_type]).unwrap();
        let columns = [ColumnDeclaration {
            name: "value".into(),
            field_type,
            ..ColumnDeclaration::new("", FieldType::Text)
        }];
        assert_eq!(
            accounting
                .validate_declarations(&columns)
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
    }
}

#[test]
fn table_currency_default_does_not_require_the_accounting_module() {
    let request = TableDefinitionRequest {
        accounting_currency: "EUR".into(),
        ..Default::default()
    };
    let required = registry().definition_modules(&request);
    assert!(required.is_empty());
    registry()
        .selected(&[])
        .unwrap()
        .require_modules(&required)
        .unwrap();
    assert!(
        registry()
            .definition_modules(&TableDefinitionRequest::default())
            .is_empty()
    );
}

#[test]
fn selected_catalogue_exposes_only_enabled_module_metadata() {
    let installed = registry();
    let empty = installed.selected(&[]).unwrap();
    assert_eq!(empty.column_types().count(), 0);
    assert!(empty.system_table_policy("ledger_accounts").is_none());
    let accounting = installed.selected(&["accounting".into()]).unwrap();
    assert!(
        accounting
            .column_types()
            .any(|spec| spec.describes(&FieldType::Accounting(AccountingField::Account)))
    );
    assert!(accounting.system_table_policy("ledger_accounts").is_some());
    assert!(accounting.blueprints().count() > 0);
    assert_eq!(empty.blueprints().count(), 0);
}

#[test]
fn column_roles_are_resolved_only_within_their_declared_module() {
    use super::contracts::ModuleColumnRole;
    let installed = registry();
    assert_eq!(
        installed
            .column_role(ModuleColumnRole::new("accounting", "debit").unwrap())
            .unwrap()
            .field_type,
        FieldType::Accounting(AccountingField::Accounting)
    );
    assert!(ModuleColumnRole::new("exchange_rates", "debit").is_err());
    assert!(ModuleColumnRole::new("accounting", "debti").is_err());
    assert!(ModuleColumnRole::new("accounting:other", "debit").is_err());
    assert!(ModuleColumnRole::new("accounting", "").is_err());
}

#[test]
fn builtin_async_dispatch_futures_are_send() {
    fn require_send<T: Send>(value: T) {
        drop(value);
    }
    fn transaction_futures(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) {
        let registry = registry();
        require_send(registry.bootstrap(tx));
        require_send(registry.export_profile_blueprint(tx, 1, &[]));
        require_send(registry.delete_profile(tx, 1));
    }
    fn pool_futures(pool: &sqlx::PgPool) {
        let registry = registry();
        require_send(registry.authorize_structured_search(pool, "role", "profile", "unrelated"));
        let names = std::collections::HashMap::new();
        let context = super::PublicProjectionContext {
            profile_name: "profile",
            table_name: "unrelated",
            physical_to_display: &names,
        };
        require_send(registry.public_projections(pool, &context));
    }
    fn row_futures(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        input: &mut super::RowInput<'_>,
        context: &super::RowContext<'_>,
    ) {
        let registry = registry();
        require_send(registry.row_input(&mut **tx, input));
        require_send(registry.prepare_write(tx, input));
        require_send(registry.row(tx, super::RowPhase::BeforeWrite, context));
        require_send(registry.row(tx, super::RowPhase::AfterWrite, context));
        require_send(registry.held_rows(tx, &context.table, &[1]));
        require_send(registry.posted_columns(tx, 1));
        require_send(registry.live_when_locked_changed(tx, 1));
    }
    let _ = (transaction_futures, pool_futures, row_futures);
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
fn prepared_index_projections_stop_at_the_first_error() {
    use crate::catalog::shared::row_data::PhysicalRow;
    use std::sync::{Arc, Mutex};
    struct Projection(Arc<Mutex<Vec<i64>>>, bool);
    impl super::IndexProjection for Projection {
        fn apply(
            &self,
            row_id: i64,
            _row: &mut PhysicalRow<String>,
        ) -> Result<(), tonic::Status> {
            self.0.lock().unwrap().push(row_id);
            if self.1 {
                return Err(tonic::Status::failed_precondition(
                    "Invalid domain reference",
                ));
            }
            Ok(())
        }
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    let projections = super::IndexProjections::new(vec![
        Projection(calls.clone(), false),
        Projection(calls.clone(), true),
        Projection(calls.clone(), false),
    ]);
    let mut row = PhysicalRow::from_storage(std::collections::HashMap::new());
    assert_eq!(
        projections.apply(19, &mut row).unwrap_err().message(),
        "Invalid domain reference"
    );
    assert_eq!(*calls.lock().unwrap(), [19, 19]);
}

#[test]
fn prepared_public_projections_compose_display_columns_and_stop_on_error() {
    use serde_json::{Value, json};
    struct Projection(&'static str, bool);
    impl super::PublicProjection for Projection {
        fn apply(&self, _row_id: i64, output: &mut Value) -> Result<(), tonic::Status> {
            output[self.0] = json!(true);
            if self.1 {
                return Err(tonic::Status::failed_precondition("projection rejected"));
            }
            Ok(())
        }
        fn row_display_columns(&self, columns: &[String]) -> Option<Vec<String>> {
            Some(columns.iter().cloned().chain([self.0.into()]).collect())
        }
    }
    let projections = super::PublicProjections::new(vec![
        Projection("first", false),
        Projection("second", false),
    ]);
    let mut output = json!({});
    projections.apply(1, &mut output).unwrap();
    assert_eq!(output, json!({"first": true, "second": true}));
    assert_eq!(
        projections.row_display_columns(&["original".into()]),
        ["original", "first", "second"]
    );
    let rejecting =
        super::PublicProjections::new(vec![Projection("first", true), Projection("second", false)]);
    let mut output = json!({});
    assert_eq!(
        rejecting.apply(1, &mut output).unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(output, json!({"first": true}));
}

#[test]
fn hidden_display_columns_remove_their_values_without_shifting_visible_values() {
    let mut visibility = super::ColumnVisibility::default();
    visibility.hide("Foreign currency");
    let mut columns = vec![
        "Account".into(),
        "Foreign currency".into(),
        "Balance".into(),
    ];
    let mut values = vec!["311".into(), "CZK".into(), "100".into()];
    visibility
        .clone()
        .retain_display_values(&mut columns, &mut values);
    assert_eq!(columns, ["Account", "Balance"]);
    assert_eq!(values, ["311", "100"]);
    let mut columns = vec!["Foreign currency".into()];
    let mut values = vec!["CZK".into()];
    visibility.retain_display_values(&mut columns, &mut values);
    assert!(columns.is_empty());
    assert!(values.is_empty());
}

#[test]
fn document_providers_are_independent_alternatives_with_shared_migrations() {
    let registry = registry();
    let typst = registry.selected(&["documents_typst".into()]).unwrap();
    let text = registry.selected(&["documents_text".into()]).unwrap();
    assert_eq!(
        typst.document_format().unwrap(),
        Some(crate::documents::DocumentFormat::Typst)
    );
    assert_eq!(
        text.document_format().unwrap(),
        Some(crate::documents::DocumentFormat::PlainText)
    );
    assert_eq!(typst.migrations().next().unwrap().0, "documents");
    assert_eq!(text.migrations().next().unwrap().0, "documents");
    assert_eq!(
        registry
            .selected(&["documents_typst".into(), "documents_text".into()])
            .err()
            .unwrap()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        registry.selected(&[]).unwrap().document_format().unwrap(),
        None
    );
}

#[test]
fn prepared_definitions_preserve_order_and_route_column_policies() {
    let selected = registry()
        .selected(&["exchange_rates".into(), "accounting".into()])
        .unwrap();
    let mut request = TableDefinitionRequest {
        table_name: "ordinary_entries".into(),
        accounting_currency: "EUR".into(),
        columns: [
            ("rate_date", FieldType::Date),
            ("accounting_currency", FieldType::Text),
            ("accounting_units", FieldType::Numeric),
            ("foreign_currency", FieldType::Text),
            ("foreign_units", FieldType::Numeric),
            ("note", FieldType::Text),
        ]
        .into_iter()
        .map(|(name, field_type)| ColumnDeclaration {
            name: name.into(),
            field_type,
            ..ColumnDeclaration::new("", FieldType::Text)
        })
        .collect(),
        ..Default::default()
    };
    let states = selected.prepare_definition(&mut request, false).unwrap();
    assert_eq!(
        states
            .iter()
            .map(|state| state.module_id())
            .collect::<Vec<_>>(),
        ["accounting", "exchange_rates"]
    );
    let super::ModuleDefinition::Accounting(_, Some(accounting)) = &states[0] else {
        panic!("accounting definition was not prepared");
    };
    assert_eq!(accounting.accounting_currency.as_deref(), Some("EUR"));
    for column in &request.columns {
        assert!(
            !selected
                .column_policy(column, Some(&states))
                .unwrap()
                .required
        );
        assert!(!selected.column_policy(column, None).unwrap().required);
    }
}

#[test]
fn custom_rate_definitions_are_owned_by_migrations() {
    let selected = registry()
        .selected(&["exchange_rates".into(), "accounting".into()])
        .unwrap();
    let mut request = TableDefinitionRequest {
        table_name: "custom_rates".into(),
        ..Default::default()
    };
    assert_eq!(
        selected
            .prepare_definition(&mut request, false)
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
}

#[test]
fn narrowing_row_options_preserves_physical_data_and_mutations() {
    use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
    use crate::catalog::shared::cell::Cell;
    use std::collections::HashMap;

    let mut names = ColumnNames::default();
    names.insert("Renamed amount", "column_7").unwrap();
    let mut data = PhysicalRow::from_public(
        HashMap::from([(
            "Renamed amount".into(),
            Cell::Integer(12),
        )]),
        &names,
        &[],
    )
    .unwrap();
    let mut input: super::RowInput<'_> = super::RowInput {
        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key,
        table: super::TableContext {
            schema_id: 1,
            profile_name: "books",
            table_definition_id: 2,
            table_name: "entries",
            qualified_table: "books.entries",
        },
        mutation: super::RowMutation::Update,
        columns: &[],
        names: &names,
        data: &mut data,
        options: None,
    };
    {
        let narrowed = input.with_options(Some(&()));
        assert_eq!(
            narrowed.names.physical("Renamed amount").unwrap(),
            "column_7"
        );
        assert_eq!(narrowed.table.table_definition_id, 2);
        assert_eq!(narrowed.mutation, super::RowMutation::Update);
        assert!(!narrowed.data.contains_key("Renamed amount"));
        *narrowed.data.get_mut("column_7").unwrap() = Cell::Integer(24);
    }
    assert_eq!(input.data["column_7"], Cell::Integer(24));
}

#[test]
fn manual_carry_owns_its_tables_and_requires_accounting() {
    let installed = registry();
    let accounting = installed.selected(&["accounting".into()]).unwrap();
    assert!(!accounting.contains("carry_manual"));
    assert!(accounting.system_table_policy("carryovers").is_none());
    let carry = installed.selected(&["carry_manual".into()]).unwrap();
    assert_eq!(carry.validate_data_dependencies().unwrap_err().code(), Code::FailedPrecondition);
    let selected = installed.selected(&["accounting".into(), "carry_manual".into()]).unwrap();
    selected.validate_data_dependencies().unwrap();
    for table in ["carryovers", "carryover_lines", "carryover_conditions"] {
        assert!(selected.system_table_policy(table).is_some());
    }
    let carry_type = FieldType::Accounting(AccountingField::CarryForwardTake);
    assert!(accounting.validate_field_types([&carry_type]).is_err());
    selected.validate_field_types([&carry_type]).unwrap();
}
