use super::{model, rules, SalesCapability};
use crate::capabilities::contracts::Capability;
use common::proto::komp_ac::sales::{DocumentKind as Kind, SaleState as State};
use prost_types::{Value, value};

#[test]
fn agreement_states_are_terminal_and_workflows_do_not_mix() {
    assert!(model::transition(Kind::Quote, State::Draft, State::Sent).is_ok());
    assert!(model::transition(Kind::Quote, State::Sent, State::Draft).is_ok());
    assert!(model::transition(Kind::Quote, State::Sent, State::Accepted).is_ok());
    assert!(model::transition(Kind::Order, State::Draft, State::Confirmed).is_ok());
    assert!(model::transition(Kind::Order, State::Confirmed, State::Cancelled).is_ok());
    for to in [State::Draft, State::Sent, State::Confirmed, State::Cancelled] {
        assert!(model::transition(Kind::Quote, State::Accepted, to).is_err());
    }
    for kind in [Kind::Quote, Kind::Order] {
        assert!(model::transition(kind, State::Cancelled, State::Draft).is_err());
        assert!(model::transition(kind, State::Unspecified, State::Draft).is_err());
    }
    assert!(model::transition(Kind::Quote, State::Draft, State::Accepted).is_err());
    assert!(model::transition(Kind::Order, State::Draft, State::Sent).is_err());
}

#[test]
fn display_labels_and_invalid_numeric_values_are_not_domain_states() {
    for input in ["Sent", "Prijaté", "accepted ", "1", ""] { assert!(model::state(input).is_err()); }
    assert_eq!(model::state("accepted").unwrap(), State::Accepted);
    for kind in [0, -1, 3, i32::MAX] { assert!(model::kind(kind).is_err()); }
    for id in ["0", "-1", "1.5", "hello", "9223372036854775808"] { assert!(model::id(id).is_err()); }
}

#[test]
fn line_ids_preserve_integer_precision_and_reject_empty_links() {
    let value = |kind| Value { kind: Some(kind) };
    assert_eq!(rules::parent_id(&value(value::Kind::StringValue("9007199254740993".into()))).unwrap(), 9_007_199_254_740_993);
    for number in [0.0, -1.0, 1.5, f64::NAN, f64::INFINITY, 9_007_199_254_740_992.0] {
        assert!(rules::parent_id(&value(value::Kind::NumberValue(number))).is_err());
    }
    assert!(rules::parent_id(&value(value::Kind::NullValue(0))).is_err());
}

#[test]
fn sales_has_no_business_tables_or_new_column_types() {
    assert!(SalesCapability.tables().is_empty());
    assert!(SalesCapability.column_types().is_empty());
    assert!(SalesCapability.migrations().is_none());
    assert!(SalesCapability.profile_blueprint().is_some());
}

#[sqlx::test(migrations = false)]
async fn ordinary_record_writes_enforce_agreement_and_disabling_preserves_data(pool: sqlx::PgPool) {
    use common::proto::komp_ac::{sales::Binding, table_definition::{ColumnDefinition, PostTableDefinitionRequest, ModuleScope, SetModuleConfigurationRequest, module_scope}, tables_data::{PostTableDataRequest, PutTableDataRequest}};
    use std::collections::HashMap;
    use super::storage;
    crate::db::migrate(&pool).await.unwrap();
    sqlx::query("INSERT INTO schemas (name) VALUES ('sales_rules')").execute(&pool).await.unwrap();
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    let selection = |enabled| SetModuleConfigurationRequest {
        scope: Some(ModuleScope { target: Some(module_scope::Target::ProfileName("sales_rules".into())) }),
        enabled_modules: if enabled { vec!["sales".into()] } else { vec![] }, ..Default::default()
    };
    crate::capabilities::runtime::configuration::set_configuration(&db, selection(true)).await.unwrap();
    for (name, columns) in [
        ("quotes", vec![("Approval", "text"), ("Price agreed", "text")]),
        ("items", vec![("Document", "link(quotes)"), ("Description", "text")]),
    ] {
        crate::table_definition::post_table_definition(&db, PostTableDefinitionRequest {
            profile_name: "sales_rules".into(), table_name: name.into(),
            columns: columns.into_iter().map(|(name, field_type)| ColumnDefinition { name: name.into(), field_type: field_type.into(), ..Default::default() }).collect(),
            ..Default::default()
        }).await.unwrap();
    }
    let columns: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT c.table_definition_id, c.id, c.display_name FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id JOIN schemas s ON s.id = t.schema_id WHERE s.name = 'sales_rules'")
        .fetch_all(&pool).await.unwrap();
    let (document, state, _) = columns.iter().find(|(_, _, name)| name == "Approval").unwrap();
    let (_, parent, _) = columns.iter().find(|(_, _, name)| name == "Document").unwrap();
    let binding = Binding { table_id: document.to_string(), state_column_id: state.to_string(), kind: Kind::Quote as i32, line_link_column_ids: vec![parent.to_string()], revision: "0".into() };
    let mut tx = pool.begin().await.unwrap();
    let schema = storage::scope(&mut tx, "sales_rules").await.unwrap();
    storage::validate_binding(&mut tx, "sales_rules", schema, &binding).await.unwrap();
    storage::save(&mut tx, "sales_rules", &binding).await.unwrap();
    tx.commit().await.unwrap();
    let text = |value: &str| Value { kind: Some(value::Kind::StringValue(value.into())) };
    let (sender, _receiver) = tokio::sync::mpsc::channel(64);
    let inserted = crate::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: "sales_rules".into(), table_name: "quotes".into(), data: HashMap::from([("Price agreed".into(), text("100"))]),
    }, &sender).await.unwrap();
    let line = crate::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: "sales_rules".into(), table_name: "items".into(), data: HashMap::from([("Document".into(), text(&inserted.inserted_id.to_string())), ("Description".into(), text("Agreed item"))]),
    }, &sender).await.unwrap();
    let change = |state: &str, revision| PutTableDataRequest {
        profile_name: "sales_rules".into(), table_name: "quotes".into(), id: inserted.inserted_id,
        expected_revision: revision, data: HashMap::from([("Approval".into(), text(state))]),
    };
    assert!(crate::tables_data::put_table_data_confirmed_for_timezone(&pool, change("accepted", inserted.row_revision), &sender, "UTC", None, vec!["sales_rules".into()]).await.is_err());
    let sent = crate::tables_data::put_table_data_confirmed_for_timezone(&pool, change("sent", inserted.row_revision), &sender, "UTC", None, vec!["sales_rules".into()]).await.unwrap();
    let edit_line = PutTableDataRequest {
        profile_name: "sales_rules".into(), table_name: "items".into(), id: line.inserted_id, expected_revision: line.row_revision,
        data: HashMap::from([("Description".into(), text("Changed"))]),
    };
    assert!(crate::tables_data::put_table_data(&pool, edit_line.clone(), &sender).await.is_err());
    let accepted = crate::tables_data::put_table_data_confirmed_for_timezone(&pool, change("accepted", sent.row_revision), &sender, "UTC", None, vec!["sales_rules".into()]).await.unwrap();
    assert!(crate::tables_data::put_table_data_confirmed_for_timezone(&pool, change("draft", accepted.row_revision), &sender, "UTC", None, vec!["sales_rules".into()]).await.is_err());
    let edit_header = PutTableDataRequest {
        profile_name: "sales_rules".into(), table_name: "quotes".into(), id: inserted.inserted_id, expected_revision: accepted.row_revision,
        data: HashMap::from([("Price agreed".into(), text("200"))]),
    };
    assert!(crate::tables_data::put_table_data_confirmed_for_timezone(&pool, edit_header.clone(), &sender, "UTC", None, vec!["sales_rules".into()]).await.is_err());
    crate::capabilities::runtime::configuration::set_configuration(&db, selection(false)).await.unwrap();
    crate::tables_data::put_table_data_confirmed_for_timezone(&pool, edit_header, &sender, "UTC", None, vec!["sales_rules".into()]).await.unwrap();
    crate::tables_data::put_table_data(&pool, edit_line, &sender).await.unwrap();
    crate::capabilities::runtime::configuration::set_configuration(&db, selection(true)).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(storage::bindings(&mut tx, "sales_rules").await.unwrap().len(), 1);
}
