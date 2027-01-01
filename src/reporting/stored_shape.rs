//! Drafts, published versions and personal views are saved as the JSON of their
//! contract messages. The contract keeps those messages as they are. These
//! samples set every key, so renaming a field fails here, before a saved report
//! loses it. Give the report a storage type of its own first.

use common::proto::kompress::analytics::{ReportDatasetSnapshot, ReportDefinition, ReportPersonalView};
use serde_json::{Value, json};

fn keeps<T: serde::de::DeserializeOwned + serde::Serialize>(stored: Value) {
    let read: T = serde_json::from_value(stored.clone()).unwrap();
    assert_eq!(serde_json::to_value(read).unwrap(), stored);
}

fn parameter() -> Value {
    json!({
        "key": "from", "label": "From", "data_type": 4, "control": 3, "required": true, "multiple": true,
        "default_values": [{"value": {"Date": "2026-01-01"}}], "default_kind": 1,
        "choices": [{"label": "Nothing", "value": {"value": {"NullValue": 0}}}],
        "lookup": {"dataset_id": "sales", "value_field": "id", "label_field": "name"}
    })
}

fn dataset() -> Value {
    json!({
        "title": "Sales", "description": "By month", "sql": "SELECT 1", "parameters": [parameter()],
        "columns": [{
            "key": "total", "label": "Total", "data_type": 3, "number_format": 2, "currency": "EUR",
            "currency_field": "mena", "fraction_digits": 2
        }],
        "max_rows": 100, "view_date": {"table_name": "faktury", "column_name": "Datum"}
    })
}

fn panel(target: Value) -> Value {
    json!({
        "id": "p1", "title": "Total", "description": "Sum", "dataset_id": "sales", "kind": 1, "x_field": "month",
        "y_fields": ["total"], "series_field": "customer", "size_field": "count", "table_fields": ["month"],
        "orientation": 1, "stacked": true, "show_legend": true, "show_labels": true, "width": 6, "height": 4,
        "colors": ["#000000"], "sort_order": 2, "sort_field": "total", "null_policy": 1, "axis_min": 0.5,
        "axis_max": 9.5, "actions": [{"label": "Open", "target": target}]
    })
}

#[test]
fn saved_report_definitions_keep_their_keys() {
    keeps::<ReportDefinition>(json!({"schema_version": 1, "content": {"Dataset": dataset()}}));
    let bindings = json!([{"filter_key": "from", "column_key": "month"}]);
    for (selection, target) in [
        (json!({"DateRange": {"start_filter": "from", "end_filter": "to", "end_boundary": 1}}), json!({"Filter": {"bindings": bindings}})),
        (json!({"AccountingPeriodFilter": "period"}), json!({"Record": {"table_name": "faktury", "id_field": "id"}})),
        (json!({"AsOfFilter": "day"}), json!({"Dashboard": {"dashboard_id": "d1", "bindings": bindings}})),
    ] {
        keeps::<ReportDefinition>(json!({"schema_version": 1, "content": {"Dashboard": {
            "title": "Overview", "description": "Month",
            "filters": [{"parameter": parameter(), "targets": [{"dataset_id": "sales", "parameter_key": "from"}], "primary": true}],
            "panels": [panel(target)], "refresh_seconds": 60, "dataset_versions": [{"dataset_id": "sales", "version": 3}],
            "period": {"date_basis": "Datum", "selection": selection},
            "queries": [{"key": "q1", "definition": dataset()}]
        }}}));
    }
}

#[test]
fn saved_datasets_and_personal_views_keep_their_keys() {
    keeps::<ReportDatasetSnapshot>(json!({"dataset_id": "sales", "version": 3, "definition": dataset()}));
    keeps::<ReportPersonalView>(json!({
        "id": "v1", "title": "Mine", "report_version": 3,
        "filters": [{"key": "from", "values": [
            {"value": {"Text": "a"}}, {"value": {"Integer": "1"}}, {"value": {"Decimal": "1.5"}},
            {"value": {"Timestamp": "2026-01-01T00:00:00Z"}}, {"value": {"Boolean": true}}
        ]}],
        "panels": [{"panel_id": "p1", "width": 6, "height": 4, "hidden": true}], "revision": 2
    }));
}
