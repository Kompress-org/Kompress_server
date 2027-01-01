//! The literals below are what the released server saved. Changing one means
//! existing records, holds and retries are no longer found.

use common::proto::kompress::common::AcceptLink;

use super::*;

fn saved(cell: &Cell) -> String {
    serde_json::to_string(&StoredCell::from(cell)).unwrap()
}

fn write(operation: Operation) -> CellWrite {
    CellWrite {
        operation: Some(operation),
    }
}

fn accept(id: i64, reviewed_revision: i64) -> CellWrite {
    write(Operation::AcceptLink(AcceptLink {
        id,
        reviewed_revision,
    }))
}

#[test]
fn every_kind_of_value_keeps_its_saved_json() {
    let money = common::iso_money::money_from_strings("EUR", "10.5").unwrap();
    for (cell, json) in [
        (Cell::Empty, r#"{"kind":{"Empty":{}}}"#),
        (Cell::Text("42".into()), r#"{"kind":{"Text":"42"}}"#),
        (Cell::Boolean(true), r#"{"kind":{"Boolean":true}}"#),
        (
            Cell::Integer(9_007_199_254_740_993),
            r#"{"kind":{"Integer":9007199254740993}}"#,
        ),
        (
            Cell::Decimal("12.50".parse().unwrap()),
            r#"{"kind":{"Decimal":"12.50"}}"#,
        ),
        (
            Cell::Money(money),
            r#"{"kind":{"Money":{"amount":"10.50","currency":"EUR"}}}"#,
        ),
        (
            Cell::Temporal("2026-10-25T01:30:00Z".into()),
            r#"{"kind":{"Temporal":"2026-10-25T01:30:00Z"}}"#,
        ),
        (
            Cell::Link {
                id: 7,
                revision: None,
            },
            r#"{"kind":{"Link":{"id":7,"version":null}}}"#,
        ),
        (
            Cell::Link {
                id: 7,
                revision: Some(3),
            },
            r#"{"kind":{"Link":{"id":7,"version":3}}}"#,
        ),
    ] {
        assert_eq!(saved(&cell), json);
        let stored: StoredCell = serde_json::from_str(json).unwrap();
        assert_eq!(stored, StoredCell::from(&cell));
        assert_eq!(stored.read("field").unwrap(), cell);
        assert_eq!(serde_json::to_string(&stored).unwrap(), json);
    }
}

#[test]
fn an_accepted_revision_is_saved_but_never_part_of_the_value_a_client_reads() {
    let stored = StoredCell::from(&Cell::Link {
        id: 7,
        revision: Some(3),
    });
    assert_eq!(
        stored.to_proto(),
        CellValue {
            kind: Some(Kind::Link(LinkValue { id: 7 }))
        }
    );
    assert_eq!(stored.link_id(), Some(7));
}

#[test]
fn a_saved_value_of_another_shape_is_refused_instead_of_losing_a_part() {
    for json in [
        r#"{"kind":{"Link":{"id":7,"revision":3}}}"#,
        r#"{"kind":{"Link":{"id":7,"version":3,"reviewed_revision":3}}}"#,
        r#"{"kind":{"Money":{"amount":"1.00","currency":"EUR","rounding":"HalfUp"}}}"#,
        r#"{"kind":{"Number":"1"}}"#,
        r#"{"kind":{"Text":"a"},"label":"A"}"#,
    ] {
        assert!(serde_json::from_str::<StoredCell>(json).is_err(), "{json}");
    }
    for json in [
        r#"{"kind":null}"#,
        r#"{"kind":{"Link":{"id":0,"version":null}}}"#,
        r#"{"kind":{"Link":{"id":7,"version":0}}}"#,
    ] {
        assert!(
            serde_json::from_str::<StoredCell>(json)
                .unwrap()
                .read("field")
                .is_err(),
            "{json}"
        );
    }
}

#[test]
fn a_write_counts_an_accepted_link_as_the_value_that_carried_its_revision() {
    let value = |kind| CellValue { kind: Some(kind) };
    for (write, overridable, json) in [
        (CellWrite::default(), false, r#"{"operation":null}"#),
        (
            write(Operation::Value(value(Kind::Link(LinkValue { id: 7 })))),
            false,
            r#"{"operation":{"Value":{"kind":{"Link":{"id":7,"version":null}}}}}"#,
        ),
        (accept(7, 3), false, r#"{"operation":{"Value":{"kind":{"Link":{"id":7,"version":3}}}}}"#),
        (accept(7, 3), true, r#"{"operation":{"Manual":{"kind":{"Link":{"id":7,"version":3}}}}}"#),
        (
            write(Operation::Manual(value(Kind::Text("a".into())))),
            true,
            r#"{"operation":{"Manual":{"kind":{"Text":"a"}}}}"#,
        ),
        (write(Operation::Automatic(Empty {})), true, r#"{"operation":{"Automatic":{}}}"#),
    ] {
        assert_eq!(serde_json::to_string(&StoredWrite::new(&write, overridable)).unwrap(), json);
    }
}

#[test]
fn an_insert_counts_the_bytes_it_always_did() {
    let link = |id| write(Operation::Value(CellValue { kind: Some(Kind::Link(LinkValue { id })) }));
    let text = |text: &str| write(Operation::Manual(CellValue { kind: Some(Kind::Text(text.into())) }));
    for (write, overridable, bytes) in [
        (link(7), false, &[0x6a, 4, 0x42, 2, 0x08, 7][..]),
        (accept(7, 3), false, &[0x6a, 6, 0x42, 4, 0x08, 7, 0x10, 3]),
        (accept(7, 3), true, &[0x72, 6, 0x42, 4, 0x08, 7, 0x10, 3]),
        (write(Operation::Automatic(Empty {})), true, &[0x7a, 0]),
        (text("a"), true, &[0x72, 3, 0x12, 1, b'a']),
    ] {
        assert_eq!(insert_hash_bytes(&write, overridable), bytes);
    }
}

#[test]
fn a_captured_override_keeps_its_saved_json() {
    let value = ValueOverride {
        column: "Price".into(),
        expected_value: "10.00".into(),
        actual_value: "10.50".into(),
        overridden_at: "2026-12-31T08:00:00Z".into(),
        source: 2,
        overridden_by: None,
    };
    let json = concat!(
        r#"{"column":"Price","expected_value":"10.00","actual_value":"10.50","#,
        r#""overridden_at":"2026-12-31T08:00:00Z","source":2,"overridden_by":null}"#,
    );
    let stored = StoredOverride::from(value.clone());
    assert_eq!(serde_json::to_string(&stored).unwrap(), json);
    assert_eq!(
        ValueOverride::from(serde_json::from_str::<StoredOverride>(json).unwrap()),
        value
    );
    for (rounding, json) in [
        (MoneyRounding::None, r#""None""#),
        (MoneyRounding::HalfUp, r#""HalfUp""#),
    ] {
        assert_eq!(
            serde_json::to_string(&StoredRounding::from(rounding)).unwrap(),
            json
        );
        assert_eq!(
            MoneyRounding::from(serde_json::from_str::<StoredRounding>(json).unwrap()),
            rounding
        );
    }
}
