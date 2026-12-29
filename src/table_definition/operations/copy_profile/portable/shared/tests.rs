use super::*;
use serde_json::json;
use shared_catalog::Identity;

fn fixture() -> (TableDeclaration, Catalog) {
    let table = serde_json::from_value(json!({
        "name":"contacts","global":true,"create":false,
        "columns":[{"name":"Name","field_type":"text","required":true},
                   {"name":"Code","field_type":"int"},
                   {"name":"KZ","field_type":"text"}],
        "scripts":[{"column":"Code","script":"1"}],
        "row_display_columns":["Name"]
    }))
    .unwrap();
    let columns = ["Name", "Code", "KZ"]
        .into_iter()
        .enumerate()
        .map(|(index, name)| Column {
            id: index as i64 + 1,
            physical_name: (index + 1).to_string(),
            display_name: name.into(),
            eligible: true,
            identity: Some(Identity {
                portable_name: name.into(),
                canonical_name: canonical_alias(name),
                base: index < 2,
            }),
        })
        .collect();
    (
        table,
        Catalog {
            contract: Some("warehouse.contacts.v1".into()),
            base_sha256: None,
            row_revision: 10,
            columns,
            profiles: BTreeMap::new(),
        },
    )
}

#[test]
fn shared_base_ignores_column_order_but_checks_settings_formulas_and_field_ids() {
    let (actual, catalog) = fixture();
    let stored = stored_base(&actual, &catalog).ok().unwrap();
    let mut owner = actual.clone();
    owner.shared = Some(SharedTable::Base {
        contract: "warehouse.contacts.v1".into(),
    });
    owner.create = true;
    owner.columns.pop();
    owner.columns.reverse();
    assert!(compare_base(&owner, &stored, &[]).is_ok());
    owner.row_display_columns.clear();
    assert!(compare_base(&owner, &stored, &[]).is_err());
    owner.row_display_columns = actual.row_display_columns.clone();
    owner.scripts.clear();
    assert!(compare_base(&owner, &stored, &[]).is_err());
    let digest = |ids: [i64; 2]| signature(&stored, ids.into_iter()).unwrap();
    assert_eq!(digest([1, 2]), digest([2, 1]));
    assert_ne!(digest([1, 2]), digest([1, 4]));
}

#[test]
fn shared_base_refuses_unsafe_extras_and_renamed_identities() {
    let (mut actual, mut catalog) = fixture();
    actual.columns[2].required = true;
    assert!(stored_base(&actual, &catalog).is_err());
    catalog.columns[2].display_name = "Region".into();
    assert!(valid_aliases(&catalog).is_err());
    catalog.columns[2].display_name = "NAME".into();
    catalog.columns[2].identity = None;
    assert!(valid_aliases(&catalog).is_err());
}

#[test]
fn shared_delta_appends_only_missing_fields_and_rejects_manual_or_base_collisions() {
    let (actual, mut catalog) = fixture();
    let mut requested = actual.clone();
    requested.columns = vec![
        actual.columns[2].clone(),
        ColumnDeclaration::new("Region", FieldType::Text),
    ];
    let delta = extension_delta(&requested, &actual, &catalog, &HashSet::new())
        .ok()
        .unwrap();
    assert_eq!(delta, requested.columns[1..]);
    let children = HashSet::from([canonical_alias("Region")]);
    assert!(extension_delta(&requested, &actual, &catalog, &children).is_err());
    requested.columns[0].field_type = Some(FieldType::Int);
    assert!(
        matches!(extension_delta(&requested, &actual, &catalog, &HashSet::new()),
        Err(TableImportOperation::Conflict { differences: Some(diff), .. }) if diff.changed_columns[0].stored_type.is_some())
    );
    requested.columns[0] = actual.columns[2].clone();
    catalog.columns[2].identity = None;
    assert!(extension_delta(&requested, &actual, &catalog, &HashSet::new()).is_err());
    requested.columns[0].name = "Name".into();
    assert!(extension_delta(&requested, &actual, &catalog, &HashSet::new()).is_err());
}
