use serde_json::json;

use super::*;

/// What `doc_snapshots.source_records` holds and its index reads.
#[test]
fn sources_keep_the_keys_sql_finds_their_documents_by() {
    let invoice = SourceRecord {
        profile_name: "firma".into(),
        table_name: "faktury".into(),
        table_def_id: 12,
        record_id: 9_007_199_254_740_993,
        member_index: None,
        via: None,
    };
    let buyer = SourceRecord {
        table_name: "partneri".into(),
        table_def_id: 14,
        record_id: 5,
        member_index: Some(1),
        via: Some(SourcePath {
            origin_index: 0,
            links: vec![SourceLink { column_id: 31, column_name: "Odberateľ".into() }],
            source_revision: 3,
            movement_digest: vec![0, 255],
        }),
        ..invoice.clone()
    };
    let stored = json!([
        {
            "profile_name": "firma", "table_name": "faktury", "table_def_id": 12,
            "record_id": 9_007_199_254_740_993_i64, "member_index": null, "via": null
        },
        {
            "profile_name": "firma", "table_name": "partneri", "table_def_id": 14, "record_id": 5, "member_index": 1,
            "via": {
                "origin_index": 0, "links": [{"column_id": 31, "column_name": "Odberateľ"}],
                "source_revision": 3, "movement_digest": [0, 255]
            }
        }
    ]);
    let sources = [invoice, buyer];
    assert_eq!(to_json(&sources).unwrap(), stored);
    assert_eq!(from_json(stored).unwrap(), sources);
}

#[test]
fn a_source_without_its_table_is_no_source() {
    let renamed = json!([{"profile_name": "firma", "table_name": "faktury", "table_id": 12, "record_id": 1}]);
    assert!(from_json(renamed).is_err());
}
